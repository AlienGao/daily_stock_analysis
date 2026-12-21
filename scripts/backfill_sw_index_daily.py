#!/usr/bin/env python3
"""回填/增量同步申万行业指数日线（SW2021 口径）到 sw_index_daily 表。

数据来源：Tushare index_classify(L1/L2) 取申万行业列表与父子层级 → sw_index_basic；
sw_daily 拉日线（close/pct_change/vol/amount/pe/pb/float_mv/total_mv）→ sw_index_daily。

用法:
    python scripts/backfill_sw_index_daily.py --test          # 测试：仅回填最近 ~90 天
    python scripts/backfill_sw_index_daily.py                 # 全量 2022-01-01 至今（默认 L2）
    python scripts/backfill_sw_index_daily.py --incremental   # 增量：从表内各指数最新日期续拉
    python scripts/backfill_sw_index_daily.py --level both    # L1+L2 都拉
"""

import argparse
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("backfill_sw_index_daily")


def fetch_sw_classify(fetcher) -> list[dict]:
    """拉取申万行业分类（L1+L2），返回 [{ts_code, name, level, parent_code, parent_name}]。

    注意：index_classify 的 parent_code 是申万行业代码（如 110000），需经 L1 的
    industry_code 桥接到指数代码（801010.SI）。
    """
    fetcher._check_rate_limit()
    df = fetcher._api.index_classify(level="L1", src="SW2021")
    if df is None or df.empty:
        raise RuntimeError("index_classify L1 无数据")
    # 行业代码 → 指数代码/名称
    ind2idx = {str(r.industry_code): (r.index_code, str(r.industry_name).strip()) for r in df.itertuples()}
    l1_names = {r.index_code: str(r.industry_name).strip() for r in df.itertuples()}

    fetcher._check_rate_limit()
    df2 = fetcher._api.index_classify(level="L2", src="SW2021")
    if df2 is None or df2.empty:
        raise RuntimeError("index_classify L2 无数据")

    out = [{"ts_code": c, "name": n, "level": "L1", "parent_code": None, "parent_name": None}
           for c, n in l1_names.items()]
    for r in df2.itertuples():
        pc_raw = str(getattr(r, "parent_code", None) or "")
        idx_code, parent_name = ind2idx.get(pc_raw, (None, None))
        out.append({
            "ts_code": r.index_code,
            "name": str(r.industry_name).strip(),
            "level": "L2",
            "parent_code": idx_code,
            "parent_name": parent_name,
        })
    return out


def upsert_basic(db, rows: list[dict]) -> int:
    """UPSERT 分类表 sw_index_basic。"""
    from src.storage import DatabaseManager, SwIndexBasic

    with db.get_session() as session:
        existing = {e.ts_code: e for e in session.query(SwIndexBasic).all()}
        saved = 0
        for r in rows:
            e = existing.get(r["ts_code"])
            if e is not None:
                e.name, e.level = r["name"], r["level"]
                e.parent_code, e.parent_name = r["parent_code"], r["parent_name"]
            else:
                session.add(SwIndexBasic(**r))
            saved += 1
        session.commit()
    return saved


def fetch_sw_daily(fetcher, ts_code: str, start_date: str, end_date: str):
    """拉取单个申万行业指数日线（含 pe/pb/float_mv/total_mv）。"""
    fetcher._check_rate_limit()
    df = fetcher._api.sw_daily(
        ts_code=ts_code,
        start_date=start_date.replace("-", ""),
        end_date=end_date.replace("-", ""),
        fields="ts_code,trade_date,name,close,pct_change,vol,amount,pe,pb,float_mv,total_mv",
    )
    if df is None or df.empty:
        return None
    return df.sort_values("trade_date").reset_index(drop=True)


def upsert_rows(db, ts_code: str, name: str, df) -> int:
    """UPSERT 到 sw_index_daily。"""
    from src.storage import DatabaseManager, SwIndexDaily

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

    with db.get_session() as session:
        rows = df.to_dict("records")
        dates = [str(r["trade_date"]) for r in rows]
        existing = {
            e.trade_date: e
            for e in session.query(SwIndexDaily)
            .filter(SwIndexDaily.ts_code == ts_code,
                    SwIndexDaily.trade_date.in_(dates))
            .all()
        }
        saved = 0
        for r in rows:
            td = str(r["trade_date"])
            e = existing.get(td)
            vals = {k: _v(r.get(k)) for k in ("close", "pct_change", "vol", "amount", "pe", "pb", "float_mv", "total_mv")}
            if e is not None:
                e.name = name
                for k, v in vals.items():
                    setattr(e, k, v)
                e.updated_at = datetime.now()
            else:
                session.add(SwIndexDaily(ts_code=ts_code, trade_date=td, name=name, **vals))
            saved += 1
        session.commit()
    return saved


def sync_members(fetcher, db) -> int:
    """同步申万现任成分股（index_member_all，is_new='Y'）到 sw_index_member 表。

    只保留二级（l2_code 有值）映射；按 (l2_code, ts_code) UPSERT。
    """
    from src.storage import SwIndexMember

    fetcher._check_rate_limit()
    df = fetcher._api.index_member_all()
    if df is None or df.empty:
        raise RuntimeError("index_member_all 无数据")
    df = df[(df.get("is_new") == "Y") & df["l2_code"].notna()]
    logger.info("index_member_all 现任成分（含 L2 映射）%d 条", len(df))

    saved = 0
    with db.get_session() as session:
        existing = {
            (m.l2_code, m.ts_code): m
            for m in session.query(SwIndexMember).all()
        }
        for r in df.itertuples():
            l2 = str(r.l2_code)
            code = str(r.ts_code)
            nm = str(getattr(r, "name", "") or "").strip() or None
            in_d = str(getattr(r, "in_date", "") or "") or None
            e = existing.get((l2, code))
            if e is not None:
                if e.name != nm or e.in_date != in_d:
                    e.name, e.in_date = nm, in_d
                    e.updated_at = datetime.now()
            else:
                session.add(SwIndexMember(l2_code=l2, ts_code=code, name=nm, in_date=in_d))
            saved += 1
        session.commit()
    return saved


def main():
    parser = argparse.ArgumentParser(description="回填申万行业指数日线（801xxx.SI）")
    parser.add_argument("--start", default=None, help="起始日期 YYYY-MM-DD（默认 2022-01-01）")
    parser.add_argument("--end", default=None, help="结束日期 YYYY-MM-DD（默认: 今天）")
    parser.add_argument("--test", action="store_true", help="测试模式：仅回填最近 ~90 天")
    parser.add_argument("--incremental", action="store_true", help="增量：从表内各指数最新日期续拉")
    parser.add_argument("--level", choices=["L2", "L1", "both"], default="L2", help="拉取的行业层级（默认 L2）")
    parser.add_argument("--dry-run", action="store_true", help="仅预览不写入")
    parser.add_argument("--members", action="store_true", help="只同步成分股到 sw_index_member 后退出")
    args = parser.parse_args()

    from data_provider.tushare_fetcher import TushareFetcher
    from src.storage import DatabaseManager, SwIndexBasic, SwIndexDaily

    end_date = args.end or date.today().strftime("%Y-%m-%d")
    fetcher = TushareFetcher.get_instance()
    if fetcher._api is None:
        logger.error("Tushare API 未初始化，请检查 TUSHARE_TOKEN")
        return 1

    db = DatabaseManager()

    if args.members:
        n = sync_members(fetcher, db)
        logger.info("sw_index_member 同步完成：%d 条", n)
        return 0

    # 1) 分类表（总是刷新，L1+L2 全存：前端分级下拉需要完整层级）
    cls = fetch_sw_classify(fetcher)
    logger.info("申万行业分类：L1 %d 个 + L2 %d 个",
                sum(1 for r in cls if r["level"] == "L1"), sum(1 for r in cls if r["level"] == "L2"))
    if not args.dry_run:
        n = upsert_basic(db, cls)
        logger.info("sw_index_basic UPSERT %d 条", n)

    # 2) 日线：按 --level 过滤
    if args.level == "both":
        codes = [(r["ts_code"], r["name"]) for r in cls]
    elif args.level == "L1":
        codes = [(r["ts_code"], r["name"]) for r in cls if r["level"] == "L1"]
    else:
        codes = [(r["ts_code"], r["name"]) for r in cls if r["level"] == "L2"]
    logger.info("待拉日线指数 %d 个（level=%s）", len(codes), args.level)

    start_default = (date.today() - timedelta(days=90)).strftime("%Y-%m-%d") if args.test else "2022-01-01"

    # 增量模式：按 ts_code 查表内最新日期
    last_dates: dict[str, str] = {}
    if args.incremental:
        with db.get_session() as session:
            for ts_code, _ in codes:
                row = (session.query(SwIndexDaily.trade_date)
                       .filter(SwIndexDaily.ts_code == ts_code)
                       .order_by(SwIndexDaily.trade_date.desc())
                       .first())
                if row:
                    last_dates[ts_code] = row[0]
            session.commit()

    total_saved = 0
    empty_cnt = 0
    for i, (ts_code, name) in enumerate(codes):
        if args.incremental and ts_code in last_dates:
            d = datetime.strptime(last_dates[ts_code], "%Y%m%d")
            start = (d + timedelta(days=1)).strftime("%Y-%m-%d")
            if start > end_date:
                continue
        else:
            start = args.start or start_default

        try:
            df = fetch_sw_daily(fetcher, ts_code, start, end_date)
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
        if (i + 1) % 20 == 0 or i + 1 == len(codes):
            logger.info("[%d/%d] 累计写入 %d 行", i + 1, len(codes), total_saved)

    logger.info("完成：写入 %d 行，空数据/失败 %d 个", total_saved, empty_cnt)
    return 0


if __name__ == "__main__":
    sys.exit(main())
