#!/usr/bin/env python3
"""行业两融余额回填：Tushare margin_detail → 按同花顺行业聚合 → industry_margin_daily。

数据口径：
- 逐交易日拉取全市场两融明细（rzye 融资余额，单位元）；
- 个股按 ths_industry_map 映射到同花顺行业（代码去交易所后缀匹配），仅统计已映射个股
  （ETF、未覆盖的北交所个股等不计入）；
- 每行业 sum(rzye) 聚合入库，(trade_date, industry_name) 唯一，UPSERT 可重跑。

用法：
  python scripts/backfill_industry_margin.py                    # 默认回填最近 35 个自然日
  python scripts/backfill_industry_margin.py --recent-days 10   # 每日增量（补最近 10 个自然日）
  python scripts/backfill_industry_margin.py --start 20261101 --end 20261130
  python scripts/backfill_industry_margin.py --dry-run
"""
import argparse
import logging
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from data_provider.tushare_fetcher import TushareFetcher  # noqa: E402
from src.storage import DatabaseManager, IndustryMarginDaily  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

DB_CHUNK_SIZE = 100
API_SLEEP = 0.15
PAGE_SIZE = 5000  # margin_detail 单次返回上限（实测一天约 4500 行）

# 锁占用重试参数（与其他回填脚本并发写库时避免 database is locked）
LOCK_RETRY_DELAYS = [10, 20, 30, 40, 50]


def _d(val) -> date | None:
    """YYYYMMDD 或 YYYY-MM-DD 字符串 → date，失败返回 None。"""
    if val is None:
        return None
    s = str(val).strip()
    if not s or s.lower() in ("nan", "nat", "none"):
        return None
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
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
    return sorted(str(d).strip() for d in df["cal_date"].tolist())


def fetch_margin_day(fetcher, day: str) -> list[dict]:
    """按 trade_date 分页拉取单日全市场两融明细。"""
    api = fetcher._api
    all_rows: list[dict] = []
    offset = 0
    while True:
        df = api.margin_detail(trade_date=day, offset=offset)
        if df is None or df.empty:
            break
        rows = df.to_dict("records")
        all_rows.extend(rows)
        if len(rows) < PAGE_SIZE:
            break
        offset += len(rows)
        time.sleep(API_SLEEP)
    return all_rows


def load_industry_map(db) -> dict[str, str]:
    """股票代码（6 位，无后缀）→ 同花顺行业名称。"""
    from src.storage import ThsIndustryMap

    with db.get_session() as session:
        rows = session.query(ThsIndustryMap.stock_code, ThsIndustryMap.industry_name).all()
    return {str(code).strip(): str(name).strip() for code, name in rows}


def upsert_industry_margin(db, day: date, agg: dict[str, tuple[float, int]]) -> int:
    """按 (trade_date, industry_name) 批量 UPSERT。agg: 行业 → (rzye, stock_count)。"""
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert
    from sqlalchemy.exc import OperationalError

    records = [
        {"trade_date": day, "industry_name": ind, "rzye": rzye, "stock_count": cnt}
        for ind, (rzye, cnt) in agg.items()
    ]
    if not records:
        return 0

    saved = 0
    with db.get_session() as session:
        for i in range(0, len(records), DB_CHUNK_SIZE):
            chunk = records[i:i + DB_CHUNK_SIZE]
            for attempt, delay in enumerate([0] + LOCK_RETRY_DELAYS, 1):
                try:
                    stmt = sqlite_insert(IndustryMarginDaily).values(chunk)
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["trade_date", "industry_name"],
                        set_={
                            "rzye": stmt.excluded.rzye,
                            "stock_count": stmt.excluded.stock_count,
                            "updated_at": datetime.now(),
                        },
                    )
                    session.execute(stmt)
                    saved += len(chunk)
                    break
                except OperationalError as exc:
                    if "database is locked" in str(exc) and attempt <= len(LOCK_RETRY_DELAYS):
                        session.rollback()
                        logger.warning("写库锁占用（第 %d 次重试，等待 %ds）: %s", attempt, delay, exc)
                        time.sleep(delay)
                    else:
                        raise
            else:
                continue
        session.commit()
    return saved


def aggregate_day(rows: list[dict], industry_map: dict[str, str]) -> tuple[date, dict[str, tuple[float, int]]]:
    """单日明细 → 按行业聚合。返回 (trade_date, {行业: (rzye合计, 个股数)})。"""
    day = None
    agg: dict[str, dict] = {}
    unmapped = 0
    for row in rows:
        day = _d(row.get("trade_date")) or day
        ts_code = str(row.get("ts_code") or "").strip()
        rzye = _v(row.get("rzye"))
        if not ts_code or rzye is None:
            continue
        ind = industry_map.get(ts_code.split(".")[0].strip())
        if not ind:
            unmapped += 1
            continue
        bucket = agg.setdefault(ind, {"rzye": 0.0, "cnt": 0})
        bucket["rzye"] += rzye
        bucket["cnt"] += 1
    if unmapped:
        logger.info("  未映射个股 %d 只（ETF/北交所等，不计入行业统计）", unmapped)
    return day, {ind: (round(b["rzye"], 2), b["cnt"]) for ind, b in agg.items()}


def main() -> int:
    parser = argparse.ArgumentParser(description="行业两融余额回填（margin_detail → 按行业聚合）")
    parser.add_argument("--start", help="起始日期 YYYYMMDD 或 YYYY-MM-DD")
    parser.add_argument("--end", help="结束日期")
    parser.add_argument("--recent-days", type=int, default=0, help="增量模式：回填最近 N 个自然日的交易日")
    parser.add_argument("--days", type=int, default=35, help="默认回填最近 N 个自然日（--start/--end 未指定时）")
    parser.add_argument("--dry-run", action="store_true", help="只拉取和聚合，不写库")
    args = parser.parse_args()

    today = date.today()
    if args.start and args.end:
        start, end = _d(args.start), _d(args.end)
    elif args.recent_days > 0:
        start, end = today - timedelta(days=args.recent_days), today
    else:
        start, end = today - timedelta(days=args.days), today
    if start is None or end is None:
        logger.error("非法日期参数")
        return 1

    fetcher = TushareFetcher.get_instance()
    db = DatabaseManager()
    industry_map = load_industry_map(db)
    logger.info("行业映射: %d 只个股已映射", len(industry_map))

    days = fetch_trade_days(fetcher, start, end)
    logger.info("区间 %s ~ %s，共 %d 个交易日", start, end, len(days))

    total_rows = 0
    skipped: list[str] = []
    for day_str in days:
        # 逐日拉取 + 重试（限频/网络抖动跳过该日继续，结束时提示续跑）
        rows = None
        for attempt, delay in enumerate([0, 10, 20, 30], 1):
            if delay:
                time.sleep(delay)
            try:
                rows = fetch_margin_day(fetcher, day_str)
                break
            except Exception as exc:
                logger.warning("trade_date=%s 第 %d 次拉取失败: %s", day_str, attempt, exc)
                rows = None
        if rows is None:
            logger.error("trade_date=%s 三次重试后仍失败，跳过（重跑脚本可续传）", day_str)
            skipped.append(day_str)
            continue
        if not rows:
            # 两融数据 T+1 盘前公布，当日尚无数据属正常
            logger.info("trade_date=%s 无数据（可能尚未公布，T+1 更新）", day_str)
            continue

        day, agg = aggregate_day(rows, industry_map)
        if day is None or not agg:
            logger.warning("trade_date=%s 聚合结果为空", day_str)
            continue

        if args.dry_run:
            top = sorted(agg.items(), key=lambda kv: kv[1][0], reverse=True)[:5]
            logger.info("[dry-run] %s 共 %d 个行业，Top5: %s", day, len(agg),
                        [(k, f"{v[0]/1e8:.1f}亿") for k, v in top])
            total_rows += len(agg)
            continue

        saved = upsert_industry_margin(db, day, agg)
        total_rows += saved
        top = sorted(agg.items(), key=lambda kv: kv[1][0], reverse=True)[:3]
        logger.info("trade_date=%s 入库 %d 行，Top3: %s", day, saved,
                    [(k, f"{v[0]/1e8:.1f}亿") for k, v in top])
        time.sleep(API_SLEEP)

    logger.info("===== 完成 =====")
    if skipped:
        logger.warning("跳过的交易日（重跑脚本可续传）: %s", ", ".join(skipped))
    if args.dry_run:
        logger.info("dry-run 共预览 %d 个行业日，未入库", total_rows)
    else:
        logger.info("入库/更新 %d 行（%d 个交易日）", total_rows, len(days) - len(skipped))
    return 0


if __name__ == "__main__":
    sys.exit(main())
