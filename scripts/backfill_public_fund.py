#!/usr/bin/env python3
"""回填公募基金基础信息到 public_fund 表（按基金合并份额，仅存续）。

数据来源：Tushare fund_basic API（公募基金列表，含场内/场外）。

口径：
    - 仅保留存续基金（status=L 或缺失），剔除退市份额（status=D）
    - 同一基金的多个份额（A/C/E/H…）按名称合并为一条记录
    - ts_code 取代表份额：优先 A 份额，否则取最早成立的份额
    - p_value（资产净值）、amount（份额）为全部存续份额加总
    - share_codes 记录全部份额代码（JSON），share_count 为份额数量

用法:
    python scripts/backfill_public_fund.py                 # 全量（场内+场外）
    python scripts/backfill_public_fund.py --market E      # 仅场内
    python scripts/backfill_public_fund.py --market D      # 仅场外
    python scripts/backfill_public_fund.py --dry-run       # 仅拉取预览，不入库
"""

import argparse
import json
import logging
import os
import re
import sys
from datetime import date, datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("backfill_public_fund")

# fund_basic 单次返回上限（配合 offset 分页取全量）
PAGE_SIZE = 10000

DATE_FIELDS = ("found_date", "due_date", "list_date", "issue_date", "delist_date")
FLOAT_FIELDS = (
    "issue_amount", "amount", "p_value", "m_fee", "c_fee",
    "duration_year", "min_amount", "exp_return",
)
STR_FIELDS = (
    "pre_name", "name", "management", "fund_owner", "custodian", "trustee",
    "fund_type", "investment_type", "type", "market", "status", "benchmark",
)

# 份额后缀模式：-A / A类 / (A) / （A类）/ -A1 等
SHARE_SUFFIX_PATTERNS = [
    re.compile(r"[-/／]\s*[A-Z]{1,2}[0-9]{0,2}\s*$"),
    re.compile(r"[（(]\s*[A-Z]{1,2}[0-9]{0,2}\s*[类份额]*\s*[）)]\s*$"),
    re.compile(r"[A-Z]{1,2}[0-9]{0,2}\s*类\s*$"),
]

# 代表份额优先级：A > 其他字母 > 无后缀
REP_PRIORITY = {"A": 0, "C": 1}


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


def _s(val) -> str | None:
    """安全转字符串。"""
    if val is None:
        return None
    s = str(val).strip()
    return s if s and s.lower() not in ("nan", "none", "nat") else None


def base_name(name: str | None) -> str | None:
    """去掉份额后缀，得到基金基础名（合并键）。"""
    n = _s(name)
    if not n:
        return None
    for pat in SHARE_SUFFIX_PATTERNS:
        stripped = pat.sub("", n).strip()
        if stripped:
            n = stripped
    return n


def share_letter(name: str | None) -> str:
    """提取份额字母（如 A/C），无则返回空串。"""
    base = base_name(name)
    n = _s(name) or ""
    if base and len(n) > len(base):
        tail = n[len(base):].upper()
        m = re.search(r"[A-Z]{1,2}", tail)
        if m:
            return m.group(0)
    return ""


def fetch_all_fund_basic(fetcher, market: str = "") -> list[dict]:
    """通过 Tushare fund_basic 分页拉取全量公募基金列表。"""
    fields = ",".join(["ts_code", *STR_FIELDS, *DATE_FIELDS, *FLOAT_FIELDS])

    all_rows: list[dict] = []
    offset = 0
    while True:
        fetcher._check_rate_limit()
        df = fetcher._api.fund_basic(market=market or "", fields=fields, offset=offset)
        if df is None or df.empty:
            break

        rows = df.to_dict("records")
        all_rows.extend(rows)
        logger.info("fund_basic offset=%d → %d 行（累计 %d）", offset, len(rows), len(all_rows))

        # 返回不足一页说明已取完
        if len(rows) < PAGE_SIZE:
            break
        offset += len(rows)

    return all_rows


def merge_share_classes(rows: list[dict]) -> list[dict]:
    """过滤存续 + 按基础名合并份额。

    每个合并组产出一条记录：
    - ts_code/name 等取代表份额（优先 A，其次最早成立，再次代码排序）
    - p_value / amount 为组内加总，min_amount 取最小值
    - share_codes 收集全部份额代码，share_count 为数量
    """
    groups: dict[str, list[dict]] = {}
    for row in rows:
        status = _s(row.get("status"))
        if status == "D":  # 剔除退市
            continue
        key = base_name(row.get("name"))
        if not key:
            continue
        groups.setdefault(key, []).append(row)

    merged: list[dict] = []
    for key, members in groups.items():
        def rep_sort(r: dict):
            letter = share_letter(r.get("name"))
            return (
                REP_PRIORITY.get(letter, 9),
                _d(r.get("found_date")) or date.max,
                str(r.get("ts_code") or ""),
            )

        rep = min(members, key=rep_sort)

        record = dict(rep)
        record["name"] = key  # 基础名（去掉份额后缀）
        record["status"] = "L"
        record["share_codes"] = json.dumps(
            sorted(_s(m.get("ts_code")) or "" for m in members if _s(m.get("ts_code"))),
            ensure_ascii=False,
        )
        record["share_count"] = len(members)
        record["p_value"] = sum((_v(m.get("p_value")) or 0) for m in members)
        record["amount"] = sum((_v(m.get("amount")) or 0) for m in members)
        record["min_amount"] = min(
            (_v(m.get("min_amount")) for m in members if _v(m.get("min_amount")) is not None),
            default=None,
        )
        merged.append(record)

    return merged


def rebuild_public_fund_table(db, merged: list[dict]) -> int:
    """清空并重建 public_fund 表内容。Returns: 入库行数"""
    from sqlalchemy import text

    from src.storage import Base, PublicFund

    with db.get_session() as session:
        session.execute(text("DROP TABLE IF EXISTS public_fund"))
        session.commit()

    Base.metadata.create_all(db._engine, tables=[PublicFund.__table__])

    saved = 0
    with db.get_session() as session:
        for row in merged:
            ts_code = _s(row.get("ts_code"))
            if not ts_code:
                continue

            session.add(PublicFund(
                ts_code=ts_code,
                pre_name=_s(row.get("pre_name")),
                name=_s(row.get("name")),
                management=_s(row.get("management")),
                fund_owner=_s(row.get("fund_owner")),
                custodian=_s(row.get("custodian")),
                trustee=_s(row.get("trustee")),
                fund_type=_s(row.get("fund_type")),
                investment_type=_s(row.get("investment_type")),
                issue_type=_s(row.get("type")),
                market=_s(row.get("market")),
                status=_s(row.get("status")),
                issue_amount=_v(row.get("issue_amount")),
                amount=_v(row.get("amount")),
                p_value=_v(row.get("p_value")),
                m_fee=_v(row.get("m_fee")),
                c_fee=_v(row.get("c_fee")),
                duration_year=_v(row.get("duration_year")),
                min_amount=_v(row.get("min_amount")),
                exp_return=_v(row.get("exp_return")),
                benchmark=_s(row.get("benchmark")),
                share_codes=row.get("share_codes"),
                share_count=row.get("share_count"),
                **{f: _d(row.get(f)) for f in DATE_FIELDS},
            ))
            saved += 1

        session.commit()

    return saved


def main() -> int:
    parser = argparse.ArgumentParser(description="回填公募基金基础信息（fund_basic，份额合并口径）")
    parser.add_argument("--market", default="", choices=["", "E", "D"],
                        help="E场内 / D场外 / 空=全部")
    parser.add_argument("--dry-run", action="store_true", help="仅拉取预览，不入库")
    args = parser.parse_args()

    from data_provider.tushare_fetcher import TushareFetcher

    fetcher = TushareFetcher.get_instance()
    if fetcher._api is None:
        logger.error("Tushare API 未初始化，请检查 TUSHARE_TOKEN")
        return 1

    logger.info("拉取 fund_basic（market=%s）…", args.market or "全部")
    rows = fetch_all_fund_basic(fetcher, market=args.market)
    if not rows:
        logger.error("fund_basic 未返回任何数据")
        return 1

    logger.info("fund_basic 原始记录 %d 条", len(rows))

    merged = merge_share_classes(rows)
    logger.info("存续基金（份额合并后）%d 只", len(merged))

    type_cnt: dict[str, int] = {}
    multi = 0
    for rec in merged:
        type_cnt[str(rec.get("fund_type") or "?")] = type_cnt.get(str(rec.get("fund_type") or "?"), 0) + 1
        if (rec.get("share_count") or 1) > 1:
            multi += 1
    logger.info("按投资类型: %s", type_cnt)
    logger.info("多份额基金 %d 只（平均 %.2f 份额/只）",
                multi, sum(r.get("share_count") or 1 for r in merged) / max(len(merged), 1))

    if args.dry_run:
        sample = next((r for r in merged if (r.get("share_count") or 1) > 1), merged[0])
        logger.info("样例: ts_code=%s, name=%s, share_count=%s, share_codes=%s",
                    sample.get("ts_code"), sample.get("name"),
                    sample.get("share_count"), sample.get("share_codes"))
        logger.info("dry-run 模式，未入库")
        return 0

    from src.storage import DatabaseManager

    db = DatabaseManager()
    saved = rebuild_public_fund_table(db, merged)
    logger.info("===== 完成 =====")
    logger.info("public_fund 表已重建，入库 %d 只存续基金（份额合并后）", saved)

    return 0


if __name__ == "__main__":
    sys.exit(main())
