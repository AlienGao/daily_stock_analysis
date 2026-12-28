#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""个股公告增量抓取独立入口（交易日 12:00 定时任务用）。

已从 main.py --discover-only 盘后流程剥离。职责：
1. 判断今日是否 A 股交易日（优先 Tushare 交易日历，异常时退化为周一~周五判断），
   非交易日直接跳过（退出码 0）；
2. 调用 scripts/fetch_stock_announcements.py 执行全市场公告增量抓取
   （断点续传：progress.end >= 今日 的个股跳过，其余从上次 end+1 补到今日）。

用法：
    .venv/bin/python scripts/sync_stock_announcements.py [--dry-run]
可选参数原样透传给 fetch_stock_announcements.py。
"""
import logging
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("sync_stock_announcements")


def _is_trading_day() -> bool:
    """交易日判断：优先 Tushare 交易日历；不可用时退化为周一~周五。"""
    try:
        from data_provider.tushare_fetcher import TushareFetcher

        fetcher = TushareFetcher.get_instance()
        if fetcher.is_available():
            return fetcher.is_trading_day()
    except Exception as exc:  # noqa: BLE001
        logger.warning("Tushare 交易日历判断失败，退化为周末判断: %s", exc)
    from datetime import date

    return date.today().weekday() < 5


def main() -> int:
    if not _is_trading_day():
        logger.info("今日非 A 股交易日，跳过公告增量抓取")
        return 0

    logger.info("今日为 A 股交易日，开始个股公告增量抓取（cninfo，workers=6 rate=6）…")
    import scripts.fetch_stock_announcements as ann_mod

    old_argv = list(sys.argv)
    sys.argv = ["fetch_stock_announcements.py", "--workers", "6", "--rate", "6"] + old_argv[1:]
    try:
        return ann_mod.main()
    finally:
        sys.argv = old_argv


if __name__ == "__main__":
    raise SystemExit(main())
