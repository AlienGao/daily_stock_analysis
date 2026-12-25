# -*- coding: utf-8 -*-
"""A股个股风险标签计算：扫 stock_announcement 标题 → 分级打分 → 落库 stock_risk_tag。

用法：
  全量重算:   .venv/bin/python scripts/compute_risk_tags.py
  预览不写:   .venv/bin/python scripts/compute_risk_tags.py --dry-run
  增量(当日): .venv/bin/python scripts/compute_risk_tags.py --since 2026-12-25
  指定个股:   .venv/bin/python scripts/compute_risk_tags.py --codes 600519,002428

增量逻辑：--since 找出 ann_date >= since 的公告涉及个股，按个股全量重算（单股
公告数百条，毫秒级）；每日管线在公告回填后调用 --since 当日即可。

计算口径除标题关键词与时间衰减外，还会：
  - 已撤销退市风险警示的，撤销日及之前的退市风险事件作废；
  - 重大资产置换完成并更名的换壳公司，按置换完成日截断旧公司历史事件；
  - 股票名称取最新一条公告的简称，避免改名后仍显示旧简称。
"""
from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from sqlalchemy import bindparam, text

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.risk_tags import (  # noqa: E402
    RiskEvent,
    compute_risk,
    detect_reorg_reset_date,
    is_delisting_revocation,
    match_events,
)
from src.storage import DatabaseManager, StockRiskTag  # noqa: E402

_BATCH_SIZE = 200  # 每次查询的股票代码数，避免一次性载入全市场公告


def _load_existing(db: DatabaseManager) -> dict[str, dict]:
    """读取现有风险标签行（用于对比/删除旧记录）。"""
    with db.get_session() as s:
        return {
            obj.code: {
                'name': obj.name or '',
                'level': obj.level or '',
                'score': float(obj.score or 0.0),
                'tags_json': obj.tags_json or '',
                'event_cnt': int(obj.event_cnt or 0),
                'last_event_date': obj.last_event_date,
                'last_event_title': obj.last_event_title or '',
            }
            for obj in s.query(StockRiskTag).all()
        }


def _all_announcement_codes(db: DatabaseManager) -> set[str]:
    with db.get_session() as s:
        return {
            str(r[0])
            for r in s.execute(text("SELECT DISTINCT code FROM stock_announcement")).fetchall()
        }


def _compute_one(
    code: str,
    rows: list[tuple],
    old: dict | None,
) -> tuple[object, dict]:
    """单只个股全量公告 → 风险结果与辅助信息。"""
    # 按 (标题, 日期) 排序，使同日多条事件的 last_event_title 选择稳定（与旧 GROUP BY 顺序一致）
    rows = sorted(rows, key=lambda r: (str(r[1] or ''), str(r[2] or '')[:10]))
    seen: set[tuple[str, str]] = set()
    events: list[RiskEvent] = []
    revocations: list[str] = []
    reorg_candidates: list[tuple[str, str]] = []
    name = ''
    name_date = ''

    for nm, title, ann_date in rows:
        d = str(ann_date or '')[:10]
        t = str(title or '')
        if nm:
            nm_s = str(nm)
            if d >= name_date:
                name_date = d
                name = nm_s
        key = (d, t)
        if key in seen:
            continue
        seen.add(key)
        if is_delisting_revocation(t):
            revocations.append(d)
        if '重大资产置换' in t or '证券简称' in t:
            reorg_candidates.append((d, t))
        for tag in match_events(t, d):
            events.append(RiskEvent(tag=tag, ann_date=d, title=t))

    if not name and old:
        name = old.get('name', '')
    reset_date = detect_reorg_reset_date(reorg_candidates) if reorg_candidates else None
    res = compute_risk(
        code,
        events,
        name,
        delisting_revocations=revocations,
        since_date=reset_date,
    )
    meta = {'reset_date': reset_date, 'revocations': revocations}
    return res, meta


def _compute_results(
    db: DatabaseManager,
    codes: list[str],
    existing: dict[str, dict],
) -> tuple[dict[str, object], dict]:
    results: dict[str, object] = {}
    stats: dict = {
        'codes': len(codes),
        'revoked_codes': 0,
        'reorg_resets': [],
    }
    if not codes:
        return results, stats

    stmt = text(
        "SELECT code, name, title, ann_date FROM stock_announcement "
        "WHERE code IN :codes"
    ).bindparams(bindparam('codes', expanding=True))

    with db.get_session() as s:
        for start in range(0, len(codes), _BATCH_SIZE):
            batch = codes[start:start + _BATCH_SIZE]
            grouped: dict[str, list[tuple]] = defaultdict(list)
            for row in s.execute(stmt, {'codes': batch}):
                grouped[str(row[0])].append((row[1], row[2], row[3]))
            for code in batch:
                res, meta = _compute_one(code, grouped.get(code, []), existing.get(code))
                results[code] = res
                if meta['revocations']:
                    stats['revoked_codes'] += 1
                if meta['reset_date']:
                    stats['reorg_resets'].append((code, meta['reset_date'], res.name))
    return results, stats


def _write_results(
    db: DatabaseManager,
    results: dict[str, object],
    existing: dict[str, dict],
    dry_run: bool,
) -> tuple[dict, list[tuple]]:
    stats = {'inserted': 0, 'updated': 0, 'unchanged': 0, 'deleted': 0}
    examples: list[tuple] = []

    if dry_run:
        for code in sorted(results):
            res = results[code]
            old = existing.get(code)
            new_tags = ','.join(res.tags)
            if not res.tags:
                if old is None:
                    stats['unchanged'] += 1
                    continue
                stats['deleted'] += 1
                examples.append((code, old['name'], f"{old['level']}/{old['score']:.2f}/{old['tags_json']}", '删除(无有效标签)', res.name))
                continue
            if old is None:
                stats['inserted'] += 1
                examples.append((code, res.name, '新增', f"{res.level}/{res.score:.2f}/{new_tags}", res.name))
                continue
            same = (
                old['name'] == res.name
                and old['level'] == res.level
                and abs(old['score'] - res.score) < 1e-9
                and old['tags_json'] == new_tags
                and old['event_cnt'] == res.event_cnt
                and old['last_event_date'] == res.last_event_date
                and old['last_event_title'] == (res.last_event_title or '')
            )
            if same:
                stats['unchanged'] += 1
                continue
            stats['updated'] += 1
            examples.append((code, old['name'] or res.name, f"{old['level']}/{old['score']:.2f}/{old['tags_json']}", f"{res.level}/{res.score:.2f}/{new_tags}", res.name))
        return stats, examples

    with db.get_session() as s:
        objs = {obj.code: obj for obj in s.query(StockRiskTag).all()}
        now = datetime.now()
        for code in sorted(results):
            res = results[code]
            old = existing.get(code)
            new_tags = ','.join(res.tags)
            if not res.tags:
                if old is None:
                    stats['unchanged'] += 1
                    continue
                stats['deleted'] += 1
                obj = objs.get(code)
                if obj is not None:
                    s.delete(obj)
                continue
            obj = objs.get(code)
            if old is None:
                stats['inserted'] += 1
            else:
                same = (
                    old['name'] == res.name
                    and old['level'] == res.level
                    and abs(old['score'] - res.score) < 1e-9
                    and old['tags_json'] == new_tags
                    and old['event_cnt'] == res.event_cnt
                    and old['last_event_date'] == res.last_event_date
                    and old['last_event_title'] == (res.last_event_title or '')
                )
                if same:
                    stats['unchanged'] += 1
                    continue
                stats['updated'] += 1
            if obj is None:
                obj = StockRiskTag(code=code)
                s.add(obj)
            obj.name = res.name
            obj.level = res.level
            obj.score = res.score
            obj.tags_json = new_tags
            obj.event_cnt = res.event_cnt
            obj.last_event_date = res.last_event_date
            obj.last_event_title = res.last_event_title
            obj.computed_at = now
        s.commit()
    return stats, examples


def compute_codes(
    db: DatabaseManager,
    codes: set[str] | None = None,
    dry_run: bool = False,
) -> dict:
    """重算指定个股（None=全量公告涉及个股 + 现有风险行），返回统计信息。"""
    existing = _load_existing(db)
    if codes is None:
        target_codes = sorted(_all_announcement_codes(db) | set(existing))
    else:
        target_codes = sorted({str(c) for c in codes})

    results, compute_stats = _compute_results(db, target_codes, existing)
    write_stats, examples = _write_results(db, results, existing, dry_run=dry_run)
    return {
        **compute_stats,
        **write_stats,
        'examples': examples,
        'total_written': write_stats['inserted'] + write_stats['updated'] + write_stats['deleted'],
    }


def _print_report(stats: dict, dry_run: bool) -> None:
    if dry_run:
        print(
            f"预览(未写入)：扫描 {stats['codes']} 只个股，"
            f"更新 {stats['updated']}、新增 {stats['inserted']}、删除 {stats['deleted']}、无变化 {stats['unchanged']}"
        )
    else:
        print(
            f"重算完成：扫描 {stats['codes']} 只个股，"
            f"写入 {stats['total_written']} 行（更新 {stats['updated']}、新增 {stats['inserted']}、删除 {stats['deleted']}）、无变化 {stats['unchanged']}"
        )
    resets = stats.get('reorg_resets') or []
    if resets:
        print(f"识别换壳/重大资产置换重置 {len(resets)} 只：")
        for code, reset_date, name in resets[:30]:
            print(f"  {code} {name} 截断日={reset_date}")
        if len(resets) > 30:
            print(f"  ... 其余 {len(resets) - 30} 只略")
    if stats.get('revoked_codes'):
        print(f"识别退市风险警示撤销 {stats['revoked_codes']} 只")

    if dry_run and stats.get('examples'):
        print('\n变化示例（最多 30 条）：')
        for ex in stats['examples'][:30]:
            if len(ex) == 5:
                code, old_name, old_desc, new_desc, new_name = ex
                name = new_name if new_name != old_name else old_name
                print(f"  {code} {name}: {old_desc} -> {new_desc}")
            else:
                code, old_name, old_desc, new_desc = ex
                print(f"  {code} {old_name}: {old_desc} -> {new_desc}")


def main() -> None:
    parser = argparse.ArgumentParser(description='A股个股风险标签计算')
    parser.add_argument('--since', help='增量：重算 ann_date >= 该日期的公告涉及个股 (YYYY-MM-DD)')
    parser.add_argument('--codes', help='增量：指定个股代码，逗号分隔')
    parser.add_argument('--dry-run', action='store_true', help='预览变化，不写入数据库')
    args = parser.parse_args()

    db = DatabaseManager()

    if args.codes:
        codes = {c.strip() for c in args.codes.split(',') if c.strip()}
        stats = compute_codes(db, codes, dry_run=args.dry_run)
        print(f'指定个股重算（{len(codes)} 只）：')
        _print_report(stats, args.dry_run)
        return

    if args.since:
        with db.get_session() as s:
            rows = s.execute(text(
                "SELECT DISTINCT code FROM stock_announcement WHERE ann_date >= :d"),
                {'d': args.since}).fetchall()
        codes = {str(r[0]) for r in rows}
        print(f'增量模式：ann_date >= {args.since} 涉及 {len(codes)} 只个股')
        stats = compute_codes(db, codes, dry_run=args.dry_run)
        _print_report(stats, args.dry_run)
        return

    stats = compute_codes(db, None, dry_run=args.dry_run)
    _print_report(stats, args.dry_run)

    if not args.dry_run:
        # 分布统计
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
