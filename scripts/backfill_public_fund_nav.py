#!/usr/bin/env python3
"""回填公募基金净值到 public_fund_nav 表（Tushare fund_nav，按 nav_date 拉取）。

数据来源：Tushare fund_nav API（公募基金净值，按净值日期全市场拉取，单页上限 10500 行）。

口径：
    - 按 (ts_code, nav_date) 唯一，UPSERT 覆盖（基金可能补披露/修正历史净值）
    - 存储 unit_nav（单位净值）/ accum_nav（累计净值）/ adj_nav（复权净值）
    - 区间收益率在查询时用复权净值计算（缺复权值退化用累计/单位净值）

用法:
    python scripts/backfill_public_fund_nav.py                       # 全量回填近 3 年+（约 1100 个自然日）
    python scripts/backfill_public_fund_nav.py --start 20230101      # 指定起始日期
    python scripts/backfill_public_fund_nav.py --recent-days 10      # 每日更新：补最近 10 个自然日
    python scripts/backfill_public_fund_nav.py --force               # 已入库日期也强制重拉
    python scripts/backfill_public_fund_nav.py --dry-run             # 仅拉取预览，不入库
"""

import argparse
import logging
import os
import sys
import time
from datetime import date, timedelta

from sqlalchemy.exc import OperationalError

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("backfill_public_fund_nav")

# fund_nav 单次返回上限（配合 offset 分页取全量）
PAGE_SIZE = 10500
# SQLite 单条 INSERT 参数上限 999，每行 6 列 → 每批最多 166 行，取 100 保险
DB_CHUNK_SIZE = 100
# API 调用间隔（秒），避免触发限频
API_SLEEP = 0.15


def _d(val) -> date | None:
    """YYYYMMDD 或 YYYY-MM-DD 字符串 → date，失败返回 None。"""
    if val is None:
        return None
    s = str(val).strip()
    if not s or s.lower() in ("nan", "nat", "none"):
        return None
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            from datetime import datetime
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def _v(val) -> float | None:
    """Coerce to float or None."""
    if val is None:
        return None
    try:
        f = float(val)
        return None if (f != f or f in (float("inf"), float("-inf"))) else f
    except (TypeError, ValueError):
        return None


def fetch_trade_days(fetcher, start: date, end: date) -> list[str]:
    """获取区间内的交易日（SSE 日历，升序 YYYYMMDD 列表）。"""
    api = fetcher._api
    df = api.trade_cal(
        exchange="SSE",
        start_date=start.strftime("%Y%m%d"),
        end_date=end.strftime("%Y%m%d"),
        is_open="1",
    )
    days = sorted(str(d).strip() for d in df["cal_date"].tolist())
    return days


def fetch_nav_day(fetcher, day: str) -> list[dict]:
    """按 nav_date 分页拉取单日全市场净值。"""
    api = fetcher._api
    all_rows: list[dict] = []
    offset = 0
    while True:
        df = api.fund_nav(
            nav_date=day,
            fields="ts_code,ann_date,nav_date,unit_nav,accum_nav,adj_nav",
            offset=offset,
        )
        if df is None or df.empty:
            break
        rows = df.to_dict("records")
        all_rows.extend(rows)
        if len(rows) < PAGE_SIZE:
            break
        offset += len(rows)
        time.sleep(API_SLEEP)
    return all_rows


def upsert_nav_day(db, rows: list[dict]) -> int:
    """按 (ts_code, nav_date) 批量 UPSERT。Returns: 入库行数"""
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert

    from src.storage import PublicFundNav

    records = []
    for row in rows:
        ts_code = str(row.get("ts_code") or "").strip()
        nav_date = _d(row.get("nav_date"))
        if not ts_code or nav_date is None:
            continue
        records.append({
            "ts_code": ts_code,
            "nav_date": nav_date,
            "ann_date": _d(row.get("ann_date")),
            "unit_nav": _v(row.get("unit_nav")),
            "accum_nav": _v(row.get("accum_nav")),
            "adj_nav": _v(row.get("adj_nav")),
        })

    if not records:
        return 0

    saved = 0
    with db.get_session() as session:
        for i in range(0, len(records), DB_CHUNK_SIZE):
            chunk = records[i:i + DB_CHUNK_SIZE]
            stmt = sqlite_insert(PublicFundNav).values(chunk)
            stmt = stmt.on_conflict_do_update(
                index_elements=["ts_code", "nav_date"],
                set_={
                    "ann_date": stmt.excluded.ann_date,
                    "unit_nav": stmt.excluded.unit_nav,
                    "accum_nav": stmt.excluded.accum_nav,
                    "adj_nav": stmt.excluded.adj_nav,
                },
            )
            for attempt in range(5):
                try:
                    session.execute(stmt)
                    saved += len(chunk)
                    break
                except OperationalError as exc:
                    if "database is locked" not in str(exc) or attempt == 4:
                        raise
                    session.rollback()
                    wait_s = 10 * (attempt + 1)  # 10/20/30/40s，等待其他写库任务释放锁
                    logger.warning("数据库被占用，%ds 后重试（第 %d/5 次）: %s", wait_s, attempt + 1, exc)
                    time.sleep(wait_s)
        session.commit()
    return saved


def main() -> int:
    parser = argparse.ArgumentParser(description="回填公募基金净值（fund_nav，按净值日期）")
    parser.add_argument("--start", default=None, help="起始日期 YYYYMMDD（默认近 1100 个自然日）")
    parser.add_argument("--end", default=None, help="结束日期 YYYYMMDD（默认今天）")
    parser.add_argument("--recent-days", type=int, default=None,
                        help="仅拉取最近 N 个自然日（每日更新用，重复日期 UPSERT 覆盖）")
    parser.add_argument("--force", action="store_true", help="已入库日期也强制重拉")
    parser.add_argument("--dry-run", action="store_true", help="仅拉取预览，不入库")
    args = parser.parse_args()

    from data_provider.tushare_fetcher import TushareFetcher

    fetcher = TushareFetcher.get_instance()
    if fetcher._api is None:
        logger.error("Tushare API 未初始化，请检查 TUSHARE_TOKEN")
        return 1

    end = _d(args.end) or date.today()
    if args.recent_days:
        start = end - timedelta(days=args.recent_days)
    elif args.start:
        start = _d(args.start)
        if start is None:
            logger.error("非法起始日期: %s", args.start)
            return 1
    else:
        start = end - timedelta(days=1100)  # 覆盖近 3 年收益区间（含缓冲）

    days = fetch_trade_days(fetcher, start, end)
    logger.info("目标区间: %s ~ %s，共 %d 个交易日", start, end, len(days))

    from src.storage import DatabaseManager

    db = DatabaseManager()

    total_rows = 0
    done = 0
    skipped_days: list[str] = []
    t0 = time.time()
    for day in days:
        done += 1
        day_str = day.replace("-", "")

        # 断点续传：全量模式下已入库日期跳过（--force / --recent-days 除外）
        if not args.force and not args.recent_days:
            from src.storage import PublicFundNav
            from sqlalchemy import func as sa_func
            with db.get_session() as session:
                cnt = session.query(sa_func.count()).select_from(PublicFundNav).filter(
                    PublicFundNav.nav_date == _d(day_str)
                ).scalar() or 0
            if cnt > 0:
                continue

        rows = None
        for attempt in range(3):
            try:
                rows = fetch_nav_day(fetcher, day_str)
                break
            except Exception as exc:
                wait = 10 * (attempt + 1)
                logger.warning("nav_date=%s 第 %d 次拉取失败: %s，%ds 后重试", day_str, attempt + 1, exc, wait)
                time.sleep(wait)
        if rows is None:
            logger.error("nav_date=%s 重试 3 次仍失败，跳过该日", day_str)
            skipped_days.append(day_str)
            continue
        if not rows:
            logger.warning("nav_date=%s 无数据", day_str)
            continue

        if args.dry_run:
            total_rows += len(rows)
        else:
            saved = upsert_nav_day(db, rows)
            total_rows += saved

        if done % 20 == 0 or done == len(days):
            elapsed = time.time() - t0
            logger.info("进度 %d/%d 日，累计 %d 行（耗时 %.0fs）", done, len(days), total_rows, elapsed)

    logger.info("===== 完成 =====")
    if args.dry_run:
        logger.info("dry-run 共预览 %d 行，未入库", total_rows)
    else:
        logger.info("入库/更新 %d 行（%d 个交易日）", total_rows, len(days))
    if skipped_days:
        logger.warning("以下 %d 个交易日拉取失败被跳过，可重跑本脚本续传: %s", len(skipped_days), skipped_days)
    return 0 if not skipped_days else 2


if __name__ == "__main__":
    sys.exit(main())
