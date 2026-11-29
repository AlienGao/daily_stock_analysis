#!/usr/bin/env python3
"""回填公募基金持仓数据到 public_fund_portfolio 表。

数据来源：Tushare fund_portfolio API（按报告期 period 分页拉取全量）。
覆盖：一/三季报前十大重仓股，中报/年报全部持仓。ts_code 为份额级基金代码。
按 (fund_ts_code, symbol, report_date) UPSERT，可重复执行。

用法:
    python scripts/backfill_public_fund_portfolio.py                  # 拉取最近一个已披露报告期
    python scripts/backfill_public_fund_portfolio.py --quarters 4     # 拉取最近 4 个报告期
    python scripts/backfill_public_fund_portfolio.py --period 20260930  # 指定报告期
    python scripts/backfill_public_fund_portfolio.py --if-missing     # 仅拉取表中没有的报告期（供每日链路调用）
    python scripts/backfill_public_fund_portfolio.py --dry-run        # 仅拉取预览，不入库
"""

import argparse
import logging
import os
import sys
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("backfill_public_fund_portfolio")

# 最近一次运行实际新入库的报告期列表（供每日链路判断是否需要联动刷新）
LAST_NEW_PERIODS: list[str] = []

# fund_portfolio 单次返回上限（配合 offset 分页取全量）
PAGE_SIZE = 5000

# SQLite 默认最多 999 个绑定变量，单批行数 = 999 // 9 列 ≈ 100
DB_CHUNK_SIZE = 100

# 季报披露截止：季度结束后约 15 个工作日，留 31 天缓冲
DISCLOSURE_BUFFER_DAYS = 31


def _v(val) -> float | None:
    """Coerce to float or None."""
    if val is None:
        return None
    try:
        f = float(val)
        return None if (f != f or f in (float("inf"), float("-inf"))) else f
    except (TypeError, ValueError):
        return None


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


def available_periods(today: date | None = None, quarters: int = 1) -> list[str]:
    """返回最近 quarters 个已披露的报告期（YYYYMMDD）。

    报告期 = 每季度末日（0331/0630/0930/1231），
    视为已披露：today >= 季度末日 + DISCLOSURE_BUFFER_DAYS。
    """
    today = today or date.today()
    cutoff = today - timedelta(days=DISCLOSURE_BUFFER_DAYS)

    periods: list[str] = []
    year = cutoff.year
    while len(periods) < quarters:
        for md in ("1231", "0930", "0630", "0331"):  # 从大到小
            q_end = datetime.strptime(f"{year}{md}", "%Y%m%d").date()
            if q_end <= cutoff:
                periods.append(q_end.strftime("%Y%m%d"))
                if len(periods) >= quarters:
                    break
        year -= 1
    return periods


def fetch_period(fetcher, period: str) -> list[dict]:
    """按报告期分页拉取全量持仓记录。"""
    all_rows: list[dict] = []
    offset = 0
    while True:
        fetcher._check_rate_limit()
        df = fetcher._api.fund_portfolio(period=period, offset=offset)
        if df is None or df.empty:
            break

        rows = df.to_dict("records")
        all_rows.extend(rows)
        logger.info("period=%s offset=%d → %d 行（累计 %d）", period, offset, len(rows), len(all_rows))

        if len(rows) < PAGE_SIZE:
            break
        offset += len(rows)

    return all_rows


def upsert_period(db, period: str, rows: list[dict]) -> int:
    """按 (fund_ts_code, symbol, report_date) 批量 UPSERT。Returns: 处理行数"""
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert

    from src.storage import PublicFundPortfolio

    report_date = _d(period)
    if report_date is None:
        raise ValueError(f"非法报告期: {period}")

    records = []
    for row in rows:
        fund_ts_code = str(row.get("ts_code") or "").strip()
        symbol = str(row.get("symbol") or "").strip()
        if not fund_ts_code or not symbol:
            continue
        records.append({
            "fund_ts_code": fund_ts_code,
            "symbol": symbol,
            "report_date": _d(row.get("end_date")) or report_date,
            "ann_date": _d(row.get("ann_date")),
            "amount": _v(row.get("amount")),
            "mkv": _v(row.get("mkv")),
            "stk_mkv_ratio": _v(row.get("stk_mkv_ratio")),
            "stk_float_ratio": _v(row.get("stk_float_ratio")),
        })

    if not records:
        return 0

    saved = 0
    with db.get_session() as session:
        for i in range(0, len(records), DB_CHUNK_SIZE):
            chunk = records[i:i + DB_CHUNK_SIZE]
            stmt = sqlite_insert(PublicFundPortfolio).values(chunk)
            stmt = stmt.on_conflict_do_update(
                index_elements=["fund_ts_code", "symbol", "report_date"],
                set_={
                    "ann_date": stmt.excluded.ann_date,
                    "amount": stmt.excluded.amount,
                    "mkv": stmt.excluded.mkv,
                    "stk_mkv_ratio": stmt.excluded.stk_mkv_ratio,
                    "stk_float_ratio": stmt.excluded.stk_float_ratio,
                },
            )
            session.execute(stmt)
            saved += len(chunk)
        session.commit()

    return saved


def period_row_count(db, period: str) -> int:
    """查询某报告期在表中的行数。"""
    from sqlalchemy import func, text

    from src.storage import PublicFundPortfolio

    report_date = _d(period)
    with db.get_session() as session:
        return int(
            session.query(func.count())
            .select_from(PublicFundPortfolio)
            .filter(PublicFundPortfolio.report_date == report_date)
            .scalar() or 0
        )


def main() -> int:
    global LAST_NEW_PERIODS
    parser = argparse.ArgumentParser(description="回填公募基金持仓（fund_portfolio，按报告期）")
    parser.add_argument("--period", default=None, help="指定报告期 YYYYMMDD（如 20260930）")
    parser.add_argument("--quarters", type=int, default=1, help="回填最近 N 个报告期（默认 1）")
    parser.add_argument("--if-missing", action="store_true",
                        help="仅拉取表中没有任何数据的报告期（供每日链路调用）")
    parser.add_argument("--dry-run", action="store_true", help="仅拉取预览，不入库")
    args = parser.parse_args()

    from data_provider.tushare_fetcher import TushareFetcher

    fetcher = TushareFetcher.get_instance()
    if fetcher._api is None:
        logger.error("Tushare API 未初始化，请检查 TUSHARE_TOKEN")
        return 1

    # ── 确定报告期列表 ──
    if args.period:
        periods = [args.period]
    else:
        periods = available_periods(quarters=args.quarters)
    logger.info("目标报告期: %s", periods)

    from src.storage import DatabaseManager

    db = DatabaseManager()

    # ── 跳过已入库的报告期 ──
    if args.if_missing:
        todo = []
        for p in periods:
            cnt = period_row_count(db, p)
            if cnt > 0:
                logger.info("period=%s 已有 %d 行，跳过", p, cnt)
            else:
                todo.append(p)
        if not todo:
            logger.info("所有目标报告期均已入库，无事可做")
            return 0
        periods = todo

    total_rows = 0
    total_funds = set()
    new_periods: list[str] = []
    for period in periods:
        logger.info("拉取 period=%s …", period)
        rows = fetch_period(fetcher, period)
        if not rows:
            logger.warning("period=%s 无数据", period)
            continue

        funds = {str(r.get("ts_code") or "").strip() for r in rows} - {""}
        symbols = {str(r.get("symbol") or "").strip() for r in rows} - {""}
        logger.info("period=%s: %d 行, %d 只基金, %d 只个股", period, len(rows), len(funds), len(symbols))

        if args.dry_run:
            total_rows += len(rows)
            continue

        saved = upsert_period(db, period, rows)
        logger.info("period=%s → 入库 %d 行", period, saved)
        total_rows += saved
        total_funds |= funds
        if saved > 0:
            new_periods.append(period)

    logger.info("===== 完成 =====")
    if args.dry_run:
        logger.info("dry-run 共预览 %d 行，未入库", total_rows)
    else:
        logger.info("入库/更新 %d 行，覆盖 %d 只基金", total_rows, len(total_funds))

    LAST_NEW_PERIODS = list(new_periods)
    return 0


if __name__ == "__main__":
    sys.exit(main())
