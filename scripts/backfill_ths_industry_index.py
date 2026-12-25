#!/usr/bin/env python3
"""回填/增量同步同花顺行业指数日线（881xxx）到 ths_industry_index_daily 表。

数据来源：Tushare ths_index(type='I') 取 881 开头行业指数（90 个，行业名与
ths_industry_map 完全一致）→ ths_daily 拉日线 → UPSERT。

用法:
    python scripts/backfill_ths_industry_index.py --test       # 测试 ~90 天
    python scripts/backfill_ths_industry_index.py               # 全量 2022-01-01 至今
    python scripts/backfill_ths_industry_index.py --incremental # 从表内最新日期续拉
"""

import argparse
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("backfill_ths_industry_index")


def fetch_881_index_list(fetcher) -> list[tuple[str, str]]:
    """拉取同花顺行业指数列表（type='I'），返回 [(ts_code, name)]，仅 881 开头。"""
    fetcher._check_rate_limit()
    df = fetcher._api.ths_index(exchange="A", type="I")
    if df is None or df.empty:
        raise RuntimeError("ths_index 接口无数据")
    sub = df[df["ts_code"].str.startswith("881")]
    return [(r.ts_code, str(r.name).strip()) for r in sub.itertuples()]


def fetch_ths_daily(fetcher, ts_code: str, start_date: str, end_date: str):
    """拉取单个行业指数日线（ts_code, trade_date, open/high/low/close, pct_change, vol, amount）。"""
    fetcher._check_rate_limit()
    df = fetcher._api.ths_daily(
        ts_code=ts_code,
        start_date=start_date.replace("-", ""),
        end_date=end_date.replace("-", ""),
        fields="ts_code,trade_date,open,high,low,close,pct_change,vol,amount",
    )
    if df is None or df.empty:
        return None
    df = df.sort_values("trade_date").reset_index(drop=True)
    return df


def upsert_rows(db, ts_code: str, name: str, df) -> int:
    """UPSERT 到 ths_industry_index_daily。"""
    from src.storage import ThsIndustryIndexDaily

    if df is None or df.empty:
        return 0

    def _v(val):
        if val is None:
            return None
        try:
            f = float(val)
            return None if (f != f or f in (float("inf"), float("-inf"))) else f
        except (TypeError, ValueError):
            return None

    saved = 0
    with db.get_session() as session:
        rows = df.to_dict("records")
        dates = [str(r["trade_date"]) for r in rows]
        existing = {
            e.trade_date: e
            for e in session.query(ThsIndustryIndexDaily)
            .filter(ThsIndustryIndexDaily.ts_code == ts_code,
                    ThsIndustryIndexDaily.trade_date.in_(dates))
            .all()
        }
        for r in rows:
            td = str(r["trade_date"])
            op, hi, lo = _v(r.get("open")), _v(r.get("high")), _v(r.get("low"))
            close, pct = _v(r.get("close")), _v(r.get("pct_change"))
            vol, amt = _v(r.get("vol")), _v(r.get("amount"))
            e = existing.get(td)
            if e is not None:
                e.name = name
                e.open = op
                e.high = hi
                e.low = lo
                e.close = close
                e.pct_change = pct
                e.vol = vol
                e.amount = amt
                e.updated_at = datetime.now()
            else:
                session.add(ThsIndustryIndexDaily(
                    ts_code=ts_code, trade_date=td, name=name,
                    open=op, high=hi, low=lo,
                    close=close, pct_change=pct, vol=vol, amount=amt,
                ))
            saved += 1
        session.commit()
    return saved


def main():
    parser = argparse.ArgumentParser(description="回填同花顺行业指数日线（881xxx）")
    parser.add_argument("--start", default=None, help="起始日期 YYYY-MM-DD（默认 2022-01-01）")
    parser.add_argument("--end", default=None, help="结束日期 YYYY-MM-DD（默认: 今天）")
    parser.add_argument("--test", action="store_true", help="测试模式：仅回填最近 ~90 天")
    parser.add_argument("--incremental", action="store_true", help="增量：从表内各指数最新日期续拉")
    parser.add_argument("--dry-run", action="store_true", help="仅预览不写入")
    args = parser.parse_args()

    from data_provider.tushare_fetcher import TushareFetcher
    from src.storage import DatabaseManager, ThsIndustryIndexDaily

    end_date = args.end or date.today().strftime("%Y-%m-%d")
    fetcher = TushareFetcher.get_instance()
    if fetcher._api is None:
        logger.error("Tushare API 未初始化，请检查 TUSHARE_TOKEN")
        return 1

    codes = fetch_881_index_list(fetcher)
    logger.info("同花顺行业指数（881xxx）共 %d 个", len(codes))

    db = DatabaseManager()
    start_default = (date.today() - timedelta(days=90)).strftime("%Y-%m-%d") if args.test else "2022-01-01"

    # 增量模式：按 (ts_code, name) 查表内最新日期
    last_dates: dict[str, str] = {}
    if args.incremental:
        with db.get_session() as session:
            for ts_code, _ in codes:
                row = (session.query(ThsIndustryIndexDaily.trade_date)
                       .filter(ThsIndustryIndexDaily.ts_code == ts_code)
                       .order_by(ThsIndustryIndexDaily.trade_date.desc())
                       .first())
                if row:
                    last_dates[ts_code] = row[0]
            session.commit()

    total_saved = 0
    empty_cnt = 0
    for i, (ts_code, name) in enumerate(codes):
        if args.incremental and ts_code in last_dates:
            # 从最新日期次日起拉（同日重跑会整段重拉，避免遗漏；UPSERT 幂等）
            d = datetime.strptime(last_dates[ts_code], "%Y%m%d")
            start = (d + timedelta(days=1)).strftime("%Y-%m-%d")
            if start > end_date:
                continue
        else:
            start = args.start or start_default

        try:
            df = fetch_ths_daily(fetcher, ts_code, start, end_date)
        except Exception as exc:
            logger.warning("[%d/%d] %s %s 拉取失败: %s", i + 1, len(codes), ts_code, name, exc)
            empty_cnt += 1
            time.sleep(0.3)
            continue

        if df is None or df.empty:
            empty_cnt += 1
            continue

        if args.dry_run:
            logger.info("dry-run %s %s: %d 行 (%s ~ %s)", ts_code, name, len(df),
                        df["trade_date"].iloc[0], df["trade_date"].iloc[-1])
            total_saved += len(df)
            continue

        saved = upsert_rows(db, ts_code, name, df)
        total_saved += saved
        if (i + 1) % 10 == 0 or i + 1 == len(codes):
            logger.info("[%d/%d] 累计入库 %d 行", i + 1, len(codes), total_saved)
        time.sleep(0.12)

    logger.info("完成：%d 个指数，累计入库 %d 行，无数据 %d 个", len(codes), total_saved, empty_cnt)
    return 0


if __name__ == "__main__":
    sys.exit(main())
