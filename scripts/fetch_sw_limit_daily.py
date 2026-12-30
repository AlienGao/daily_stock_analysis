#!/usr/bin/env python3
"""增量同步 Tushare limit_list_d（涨跌停/炸板明细）到 limit_list_daily 表。

短线页「行业阶段 / 涨停梯队」改用申万口径后，涨停名单与明细统一取自本表：
- 与东财涨停池（stock_zt_pool_em / stock_zt_pool_zbgc_em）代码 100% 一致
- 提供首次/最后封板时间、炸板次数、连板数、封单金额、流通市值、换手率等 18 字段
- 单次区间上限 6000 条（约 52 个交易日），脚本按 45 天分段拉取

用法:
    python scripts/fetch_sw_limit_daily.py                 # 增量（从表内最新日期续拉）
    python scripts/fetch_sw_limit_daily.py --days 60       # 回补最近 60 个交易日
    python scripts/fetch_sw_limit_daily.py --start 20250101 --end 20251231
"""

import argparse
import logging
import os
import sqlite3
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("fetch_sw_limit_daily")

DB_PATH = ROOT / "data" / "stock_analysis.db"

DDL = """
CREATE TABLE IF NOT EXISTS limit_list_daily (
    trade_date      TEXT NOT NULL,
    ts_code         TEXT NOT NULL,
    code            TEXT NOT NULL,
    name            TEXT,
    industry        TEXT,
    limit_type      TEXT,
    close           REAL,
    pct_chg         REAL,
    amount          REAL,
    limit_amount    REAL,
    float_mv        REAL,
    total_mv        REAL,
    turnover_ratio  REAL,
    fd_amount       REAL,
    first_time      TEXT,
    last_time       TEXT,
    open_times      INTEGER,
    up_stat         TEXT,
    limit_times     INTEGER,
    PRIMARY KEY (trade_date, ts_code)
);
CREATE INDEX IF NOT EXISTS idx_limit_list_daily_date ON limit_list_daily(trade_date, limit_type);
"""

FIELDS = [
    "trade_date", "ts_code", "name", "industry", "close", "pct_chg", "amount",
    "limit_amount", "float_mv", "total_mv", "turnover_ratio", "fd_amount",
    "first_time", "last_time", "open_times", "up_stat", "limit_times", "limit",
]


def ensure_table(conn: sqlite3.Connection) -> None:
    conn.executescript(DDL)
    conn.commit()


def _fetch_range(pro, start: str, end: str):
    import pandas as pd

    chunks = []
    cur = datetime.strptime(start, "%Y%m%d")
    stop = datetime.strptime(end, "%Y%m%d")
    while cur <= stop:
        seg_end = min(cur + timedelta(days=44), stop)
        df = pro.query(
            "limit_list_d",
            start_date=cur.strftime("%Y%m%d"),
            end_date=seg_end.strftime("%Y%m%d"),
            fields=",".join(FIELDS),
        )
        if df is not None and not df.empty:
            chunks.append(df)
        cur = seg_end + timedelta(days=1)
    if not chunks:
        return pd.DataFrame(columns=FIELDS)
    return pd.concat(chunks, ignore_index=True).drop_duplicates(subset=["trade_date", "ts_code"])


def _clean(v):
    if v is None:
        return None
    try:
        import math
        if isinstance(v, float) and not math.isfinite(v):
            return None
    except Exception:
        pass
    try:
        import pandas as pd
        if pd.isna(v):
            return None
    except Exception:
        pass
    return v


def collect(days: int = 60, start: str | None = None, end: str | None = None,
            db_path: Path = DB_PATH) -> int:
    from data_provider.tushare_fetcher import TushareFetcher

    fetcher = TushareFetcher.get_instance()
    if fetcher._api is None:
        raise RuntimeError("Tushare API 未初始化，请检查 TUSHARE_TOKEN")

    conn = sqlite3.connect(str(db_path), timeout=30)
    try:
        ensure_table(conn)
        end_date = (end or date.today().strftime("%Y%m%d")).replace("-", "")
        if start:
            start_date = start.replace("-", "")
        else:
            row = conn.execute("SELECT MAX(trade_date) FROM limit_list_daily").fetchone()
            if row and row[0]:
                start_date = (datetime.strptime(row[0], "%Y%m%d") + timedelta(days=1)).strftime("%Y%m%d")
                if start_date > end_date:
                    logger.info("limit_list_daily 已是最新（%s），跳过", row[0])
                    return 0
            else:
                # 回补最近 N 个交易日，按自然日宽取 days * 1.6 天
                start_date = (date.today() - timedelta(days=max(days, 60) * 2)).strftime("%Y%m%d")

        df = _fetch_range(fetcher._api, start_date, end_date)
        if df.empty:
            logger.info("limit_list_daily 无新增数据（%s ~ %s）", start_date, end_date)
            return 0

        rows = []
        for r in df.itertuples(index=False):
            d = _clean(getattr(r, "trade_date", None))
            ts = _clean(getattr(r, "ts_code", None))
            if not d or not ts:
                continue
            rows.append((
                str(d), str(ts), str(ts).split(".")[0],
                _clean(getattr(r, "name", None)),
                _clean(getattr(r, "industry", None)),
                _clean(getattr(r, "limit", None)),
                *[_clean(getattr(r, f, None)) for f in (
                    "close", "pct_chg", "amount", "limit_amount", "float_mv", "total_mv",
                    "turnover_ratio", "fd_amount", "first_time", "last_time", "open_times",
                    "up_stat", "limit_times",
                )],
            ))

        conn.executemany(
            """INSERT INTO limit_list_daily (
                trade_date, ts_code, code, name, industry, limit_type, close, pct_chg, amount,
                limit_amount, float_mv, total_mv, turnover_ratio, fd_amount, first_time,
                last_time, open_times, up_stat, limit_times
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(trade_date, ts_code) DO UPDATE SET
                name=excluded.name, industry=excluded.industry, limit_type=excluded.limit_type,
                close=excluded.close, pct_chg=excluded.pct_chg, amount=excluded.amount,
                limit_amount=excluded.limit_amount, float_mv=excluded.float_mv,
                total_mv=excluded.total_mv, turnover_ratio=excluded.turnover_ratio,
                fd_amount=excluded.fd_amount, first_time=excluded.first_time,
                last_time=excluded.last_time, open_times=excluded.open_times,
                up_stat=excluded.up_stat, limit_times=excluded.limit_times""",
            rows,
        )
        conn.commit()
        logger.info("limit_list_daily 写入 %d 条（%s ~ %s）", len(rows), start_date, end_date)
        return len(rows)
    finally:
        conn.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="同步 Tushare limit_list_d 涨跌停明细")
    parser.add_argument("--days", type=int, default=60, help="首次回补的最近交易日数（默认 60）")
    parser.add_argument("--start", default=None, help="起始日期 YYYYMMDD")
    parser.add_argument("--end", default=None, help="结束日期 YYYYMMDD")
    args = parser.parse_args(argv)
    try:
        collect(days=args.days, start=args.start, end=args.end)
    except Exception as e:
        logger.error("limit_list_daily 同步失败: %s", e)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
