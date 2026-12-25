#!/usr/bin/env python3
"""回补 factor_score_snapshots 历史数据。

从 DB 已有表中读历史数据，调用每个因子的 fetch_data() + score() 获取原始 0-100 分，
写入 factor_score_snapshots 表。所有因子均为 DB 优先策略，无外部 API 调用。

用法:
    python scripts/backfill_factor_snapshots.py                    # 默认 2026-03-24 至今
    python scripts/backfill_factor_snapshots.py --start 20260101   # 指定起始
    python scripts/backfill_factor_snapshots.py --start 20260324 --end 20260515
    python scripts/backfill_factor_snapshots.py --dry-run          # 预览不写入
    python scripts/backfill_factor_snapshots.py --factors chip     # 仅回补 chip 快照
    python scripts/backfill_factor_snapshots.py --start 20261224 --end 20261224 --mode postmarket  # 仅补盘后快照
    # 默认每 50 个交易日 WAL checkpoint(TRUNCATE)，可用 --wal-checkpoint-every 调整
"""

import argparse
import logging
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("backfill_snapshots")


# ---------------------------------------------------------------------------
# Mock fetchers — 所有 API 方法返回 None/空，强制因子走 DB 路径
# ---------------------------------------------------------------------------

class MockTushareFetcher:
    """Mock tushare_fetcher，仅提供交易日历（从 stock_daily），API 方法均返回 None。"""

    def __init__(self, trading_dates: List[str]):
        self._trading_dates = sorted(trading_dates, reverse=True)

    def _get_trade_dates(self, end_date=None, start_date=None) -> List[str]:
        return self._trading_dates

    # 覆盖所有因子可能调用的 API 方法
    def get_bulk_money_flow(self, trade_date=None):
        return None

    def get_limit_list(self, trade_date=None, limit_type=None):
        return None

    def get_bulk_hm_detail(self, trade_date=None):
        return None

    def get_bulk_stk_factor(self, trade_date=None):
        return None

    def get_daily_basic_all(self, trade_date=None):
        return None

    def get_broker_recommend(self, month=None):
        return None

    def get_repurchase(self, start_date=None):
        return None

    def get_bulk_cyq_perf(self, trade_date=None):
        return None

    def get_bulk_margin_detail_range(self, start_date=None, end_date=None):
        return None

    def get_dc_hot(self, trade_date=None):
        return None

    def __getattr__(self, name):
        return lambda *args, **kwargs: None


class MockAkshareFetcher:
    """Mock akshare_fetcher，所有 API 方法返回 None。"""

    def get_insider_buy(self):
        return None

    def get_institution_holds(self):
        return None

    def get_performance_report_quarter(self, period=None):
        return None

    def get_profit_forecast(self):
        return None

    def __getattr__(self, name):
        return lambda *args, **kwargs: None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def get_trading_dates(start: str, end: str) -> List[str]:
    """从 stock_daily 取指定区间内的交易日（去重排序）。"""
    from src.storage import DatabaseManager
    from sqlalchemy import text

    db = DatabaseManager()
    with db.get_session() as s:
        rows = s.execute(
            text(
                "SELECT DISTINCT date FROM stock_daily "
                "WHERE date >= :start AND date <= :end ORDER BY date"
            ),
            {"start": start, "end": end},
        ).fetchall()
    return [r[0] for r in rows]


def load_all_factors():
    """返回所有内置因子实例列表（复用 engine 注册列表，避免因子增删后漂移）。"""
    from src.discovery.engine import _all_factors
    return _all_factors()


# ---------------------------------------------------------------------------
# WAL maintenance
# ---------------------------------------------------------------------------

def _wal_checkpoint_truncate(db_path: Path) -> None:
    """合并 WAL 并截断，避免大批量回补时 -wal 无限膨胀占满磁盘。"""
    import sqlite3

    conn = sqlite3.connect(str(db_path), timeout=120)
    try:
        row = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        logger.info("WAL checkpoint(TRUNCATE): %s", row)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Main backfill
# ---------------------------------------------------------------------------

def backfill(
    start_date: str,
    end_date: str,
    dry_run: bool = False,
    factor_filter: Optional[List[str]] = None,
    wal_checkpoint_every: int = 50,
    modes: Optional[List[str]] = None,
):
    trading_dates = get_trading_dates(start_date, end_date)
    if not trading_dates:
        logger.error("无交易日数据，区间 %s ~ %s", start_date, end_date)
        return

    logger.info("交易日区间: %s ~ %s, 共 %d 个交易日", trading_dates[0], trading_dates[-1], len(trading_dates))

    # chip/margin 等因子通过 _get_trade_dates() 取 5 日回看窗口，
    # Mock 需带区间前足够的历史交易日，否则单日回补会退化为单日信号。
    start_iso = start_date if "-" in start_date else f"{start_date[:4]}-{start_date[4:6]}-{start_date[6:]}"
    lookback_start = (datetime.strptime(start_iso, "%Y-%m-%d") - timedelta(days=60)).strftime("%Y-%m-%d")
    mock_trading_dates = get_trading_dates(lookback_start, end_date)
    tushare_mock = MockTushareFetcher(mock_trading_dates)
    target_modes = modes or ["intraday", "postmarket"]
    akshare_mock = MockAkshareFetcher()
    all_factors = load_all_factors()
    if factor_filter:
        want = set(factor_filter)
        all_factors = [f for f in all_factors if f.name in want]
        if not all_factors:
            logger.error("未找到指定因子: %s", ", ".join(sorted(want)))
            return
        logger.info("仅回补因子: %s", ", ".join(f.name for f in all_factors))

    from src.storage import DatabaseManager
    db = DatabaseManager()
    db_path = Path(db._engine.url.database) if getattr(db, "_engine", None) else None

    total_saved = 0
    for i, trade_date in enumerate(trading_dates):
        td_str = str(trade_date).replace("-", "").strip()
        if len(td_str) != 8:
            td_str = trade_date

        logger.info("[%d/%d] %s", i + 1, len(trading_dates), td_str)

        for mode in target_modes:
            raw_scores: Dict[str, pd.Series] = {}
            available = [f for f in all_factors if f.is_available(mode)]
            if not available:
                continue

            for factor in available:
                try:
                    df = factor.fetch_data(
                        td_str,
                        tushare_fetcher=tushare_mock,
                        akshare_fetcher=akshare_mock,
                    )
                    if df is None or df.empty:
                        continue
                    scores = factor.score(df, trade_date=td_str)
                    if scores is not None and not scores.empty:
                        raw_scores[factor.name] = scores
                except Exception:
                    logger.debug("[%s] %s score 失败", mode, factor.name, exc_info=True)

            if not raw_scores:
                continue

            if dry_run:
                total_rows = sum(len(s) for s in raw_scores.values())
                factor_list = ", ".join(raw_scores.keys())
                logger.info("  [DRY-RUN] %s: %d 因子, ~%d 行 → %s", mode, len(raw_scores), total_rows, factor_list)
            else:
                try:
                    saved = db.save_factor_score_snapshots(raw_scores, td_str, mode)
                    total_saved += saved
                    logger.info("  [%s] 保存 %d 条 (%d 因子)", mode, saved, len(raw_scores))
                except Exception:
                    logger.warning("[%s] 保存失败", mode, exc_info=True)

        if (
            not dry_run
            and db_path
            and db_path.exists()
            and wal_checkpoint_every > 0
            and (i + 1) % wal_checkpoint_every == 0
        ):
            _wal_checkpoint_truncate(db_path)

    if dry_run:
        logger.info("DRY-RUN 完成（未写入）")
    else:
        if db_path and db_path.exists():
            _wal_checkpoint_truncate(db_path)
        logger.info("回补完成，共写入 %d 条", total_saved)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="回补 factor_score_snapshots 历史数据")
    parser.add_argument("--start", default="20260324", help="起始日期 YYYYMMDD (默认 20260324)")
    parser.add_argument("--end", default=None, help="结束日期 YYYYMMDD (默认今天)")
    parser.add_argument("--dry-run", action="store_true", help="预览不写入")
    parser.add_argument(
        "--factors",
        default=None,
        help="逗号分隔因子名，仅回补指定因子（如 chip）",
    )
    parser.add_argument(
        "--wal-checkpoint-every",
        type=int,
        default=50,
        help="每处理 N 个交易日执行 WAL checkpoint(TRUNCATE)，0=仅结束时执行",
    )
    parser.add_argument(
        "--mode",
        choices=("both", "intraday", "postmarket"),
        default="both",
        help="回补模式（默认 both；仅补盘后预测可用 postmarket）",
    )
    args = parser.parse_args()

    factor_filter = None
    if args.factors:
        factor_filter = [x.strip() for x in args.factors.split(",") if x.strip()]

    end_date = args.end or datetime.now().strftime("%Y-%m-%d")
    start_date = f"{args.start[:4]}-{args.start[4:6]}-{args.start[6:]}"
    if args.end and len(args.end) == 8:
        end_date = f"{args.end[:4]}-{args.end[4:6]}-{args.end[6:]}"

    logger.info("回补区间: %s ~ %s, dry_run=%s, mode=%s", start_date, end_date, args.dry_run, args.mode)
    modes = ["intraday", "postmarket"] if args.mode == "both" else [args.mode]
    backfill(
        start_date,
        end_date,
        dry_run=args.dry_run,
        factor_filter=factor_filter,
        wal_checkpoint_every=args.wal_checkpoint_every,
        modes=modes,
    )


if __name__ == "__main__":
    main()
