# -*- coding: utf-8 -*-
"""A股个股风险标签计算：扫 stock_announcement 标题 → 分级打分 → 落库 stock_risk_tag。

用法：
  全量重算:   .venv/bin/python scripts/compute_risk_tags.py
  增量(当日): .venv/bin/python scripts/compute_risk_tags.py --since 2026-12-25
  指定个股:   .venv/bin/python scripts/compute_risk_tags.py --codes 600519,002428

增量逻辑：--since 找出 ann_date >= since 的公告涉及个股，按个股全量重算（单股
公告数百条，毫秒级）；每日管线在公告回填后调用 --since 当日即可。
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.risk_tags import RiskEvent, compute_risk, match_events  # noqa: E402
from src.storage import DatabaseManager, StockRiskTag  # noqa: E402


def compute_codes(db: DatabaseManager, codes: set[str] | None = None) -> int:
    """重算指定个股（None=全量粗筛后涉及的全部个股），返回写入行数。"""
    from sqlalchemy import text

    with db.get_session() as s:
        if codes is None:
            # 粗筛：标题含任一关键词的公告（负向语境在 match_events 里过滤）
            like = ' OR '.join([f"title LIKE '%{k}%'" for r in _all_keywords() for k in r])
            rows = s.execute(text(
                f"SELECT code, MAX(name), title, ann_date FROM stock_announcement "
                f"WHERE {like} GROUP BY code, title, ann_date"
            )).fetchall()
        else:
            ph = ','.join([f"'{c}'" for c in codes])
            rows = s.execute(text(
                f"SELECT code, MAX(name), title, ann_date FROM stock_announcement "
                f"WHERE code IN ({ph}) GROUP BY code, title, ann_date"
            )).fetchall()

    # code → 事件列表
    events_by_code: dict[str, list[RiskEvent]] = {}
    names: dict[str, str] = {}
    for code, name, title, ann_date in rows:
        d = str(ann_date)[:10]
        tags = match_events(str(title or ''), d)
        if not tags:
            continue
        names.setdefault(str(code), str(name) if name else '')
        for t in tags:
            events_by_code.setdefault(str(code), []).append(RiskEvent(tag=t, ann_date=d, title=str(title or '')))

    all_codes = set(events_by_code) | (names.keys())
    if not all_codes:
        return 0

    def _in_clause(codes_: set[str]) -> str:
        return ','.join(f"'{c}'" for c in codes_)

    with db.get_session() as s:
        existing = {r[0] for r in s.execute(text(
            f"SELECT code FROM stock_risk_tag WHERE code IN ({_in_clause(all_codes)})")).fetchall()}
        written = 0
        for code in sorted(all_codes):
            res = compute_risk(code, events_by_code.get(code, []), names.get(code, ''))
            if not res.tags and code not in existing:
                continue  # 无有效标签且库里没有旧记录 → 跳过
            if not res.tags and code in existing:
                s.query(StockRiskTag).filter(StockRiskTag.code == code).delete()
                written += 1
                continue
            obj = s.get(StockRiskTag, code)
            if obj is None:
                obj = StockRiskTag(code=code)
                s.add(obj)
            obj.name = res.name
            obj.level = res.level
            obj.score = res.score
            obj.tags_json = ','.join(res.tags)
            obj.event_cnt = res.event_cnt
            obj.last_event_date = res.last_event_date
            obj.last_event_title = res.last_event_title
            written += 1
        s.commit()
    return written


def _all_keywords() -> list[list[str]]:
    from src.risk_tags import RISK_TAG_RULES
    return [list(r.keywords) for r in RISK_TAG_RULES]


def main() -> None:
    parser = argparse.ArgumentParser(description='A股个股风险标签计算')
    parser.add_argument('--since', help='增量：重算 ann_date >= 该日期的公告涉及个股 (YYYY-MM-DD)')
    parser.add_argument('--codes', help='增量：指定个股代码，逗号分隔')
    args = parser.parse_args()

    db = DatabaseManager()

    if args.codes:
        codes = {c.strip() for c in args.codes.split(',') if c.strip()}
        n = compute_codes(db, codes)
        print(f'指定个股重算完成：{len(codes)} 只，写入 {n} 行')
        return

    if args.since:
        from sqlalchemy import text
        with db.get_session() as s:
            rows = s.execute(text(
                "SELECT DISTINCT code FROM stock_announcement WHERE ann_date >= :d"),
                {'d': args.since}).fetchall()
        codes = {str(r[0]) for r in rows}
        print(f'增量模式：ann_date >= {args.since} 涉及 {len(codes)} 只个股')
        n = compute_codes(db, codes)
        print(f'增量重算完成：写入 {n} 行')
        return

    n = compute_codes(db, None)
    print(f'全量重算完成：写入 {n} 行')

    # 分布统计
    from sqlalchemy import text
    with db.get_session() as s:
        for lvl in ('high', 'mid', 'low'):
            cnt = s.execute(text("SELECT COUNT(*) FROM stock_risk_tag WHERE level = :l"), {'l': lvl}).fetchone()[0]
            print(f'  {lvl}: {cnt} 只')
        top = s.execute(text(
            "SELECT code, name, level, score, tags_json, last_event_date FROM stock_risk_tag "
            "ORDER BY score DESC LIMIT 15")).fetchall()
        print('\n风险分 Top 15:')
        for code, name, lvl, score, tags, last in top:
            print(f'  {code} {name} [{lvl}] {score:.1f} {tags} 最近: {last}')


if __name__ == '__main__':
    main()
