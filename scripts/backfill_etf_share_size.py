#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回填 Tushare etf_share_size（沪深 ETF 每日份额规模）到本地表 etf_share_size_daily.

表结构 (ts_code, trade_date) 主键；etf_name/total_share/total_size/exchange。
用法:
    python scripts/backfill_etf_share_size.py            # 默认回填近 30 个交易日
    python scripts/backfill_etf_share_size.py --days 60
    python scripts/backfill_etf_share_size.py --start 20261101 --end 20261222
"""
import argparse
import logging
import sys
import time
from pathlib import Path

import pandas as pd

_project_root = Path(__file__).resolve().parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from sqlalchemy import text  # noqa: E402

from data_provider.tushare_fetcher import TushareFetcher  # noqa: E402
from src.storage import DatabaseManager  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("backfill_etf_share_size")

DDL = """
CREATE TABLE IF NOT EXISTS etf_share_size_daily(
    ts_code TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    etf_name TEXT,
    total_share REAL,
    total_size REAL,
    exchange TEXT,
    PRIMARY KEY (ts_code, trade_date)
)
"""

UPSERT = """
INSERT INTO etf_share_size_daily (ts_code, trade_date, etf_name, total_share, total_size, exchange)
VALUES (:ts_code, :trade_date, :etf_name, :total_share, :total_size, :exchange)
ON CONFLICT(ts_code, trade_date) DO UPDATE SET
    etf_name=excluded.etf_name,
    total_share=excluded.total_share,
    total_size=excluded.total_size,
    exchange=excluded.exchange
"""


def trading_dates(api, start: str, end: str) -> list[str]:
    df = api.index_daily(ts_code="000001.SH", start_date=start, end_date=end, fields="trade_date")
    return sorted(str(d) for d in df["trade_date"].tolist())


def backfill(days: int, start: str | None, end: str | None) -> int:
    api = TushareFetcher.get_instance()._api
    if api is None:
        logger.error("Tushare API 未初始化")
        return 0
    db = DatabaseManager()
    with db.get_session() as s:
        s.execute(text(DDL))
        s.commit()

    if start is None:
        # 取最近 N 个交易日：多取日历日再截断
        cal_start = (pd.Timestamp(end or pd.Timestamp.today()) - pd.Timedelta(days=days * 3)).strftime("%Y%m%d")
    else:
        cal_start = start
    cal_end = end or pd.Timestamp.today().strftime("%Y%m%d")
    dates = trading_dates(api, cal_start, cal_end)
    if start is None:
        dates = dates[-days:]
    logger.info("目标交易日 %d 个: %s ~ %s", len(dates), dates[0], dates[-1])

    total = 0
    for i, d in enumerate(dates, 1):
        try:
            df = api.etf_share_size(trade_date=d)
        except Exception as e:  # noqa: BLE001
            logger.warning("[%d/%d] %s 调用失败: %s", i, len(dates), d, e)
            time.sleep(1)
            continue
        if df is None or df.empty:
            logger.info("[%d/%d] %s 无数据（可能未到更新时间），跳过", i, len(dates), d)
            continue
        rows = []
        for r in df.itertuples():
            rows.append({
                "ts_code": str(r.ts_code),
                "trade_date": str(r.trade_date),
                "etf_name": getattr(r, "etf_name", None) or None,
                "total_share": float(r.total_share) if pd.notna(getattr(r, "total_share", None)) else None,
                "total_size": float(r.total_size) if pd.notna(getattr(r, "total_size", None)) else None,
                "exchange": str(getattr(r, "exchange", "") or ""),
            })
        with db.get_session() as s:
            s.execute(text(UPSERT), rows)
            s.commit()
        total += len(rows)
        logger.info("[%d/%d] %s 写入 %d 行", i, len(dates), d, len(rows))
        time.sleep(0.35)
    logger.info("完成，累计 %d 行", total)
    return total


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=30, help="回填最近 N 个交易日（与 --start 互斥）")
    ap.add_argument("--start", type=str, default=None, help="开始日期 YYYYMMDD")
    ap.add_argument("--end", type=str, default=None, help="结束日期 YYYYMMDD")
    args = ap.parse_args()
    backfill(args.days, args.start, args.end)
