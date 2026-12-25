# -*- coding: utf-8 -*-
"""A股个股风险标签：公告标题关键词分级打分规则与计算逻辑。

规则表由 scripts/compute_risk_tags.py 与 API 共用；打分口径：
  score = Σ 事件权重 × 0.5^(距今天数 / 半衰期)
  - 立案/处罚、退市风险类不衰减（half_life_days=None，永久保留）
  - 中危/提示类按半衰期衰减，贡献 <5% 时标签失效
负向语境标题（撤销/不存在/解除等）整条跳过，不产生事件；
另：已撤销退市风险警示的，撤销日前的退市风险事件失效；重大资产置换
完成后更名的换壳公司，按置换完成日截断历史事件（见 detect_reorg_reset_date）。
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Optional


@dataclass(frozen=True)
class RiskTagRule:
    tag: str                 # 标签名（英文，落库/前端用）
    label: str               # 中文标签（展示用）
    level: str               # high / mid / low
    weight: float            # 单次事件基础分
    half_life_days: Optional[float]  # None = 不衰减（永久保留）
    keywords: tuple[str, ...]


# ── 标签规则（级别从高到低） ──
RISK_TAG_RULES: tuple[RiskTagRule, ...] = (
    RiskTagRule(
        tag='investigation', label='立案/处罚', level='high', weight=10.0,
        half_life_days=None,  # 不设有效期，永久保留
        keywords=(
            '立案', '行政处罚', '事先告知书', '市场禁入', '移送司法', '移送公安',
            '刑事拘留', '逮捕', '留置', '内幕交易', '操纵市场', '信息披露违法违规',
            '拒不改正', '虚假记载',
        ),
    ),
    RiskTagRule(
        tag='delisting', label='退市风险', level='high', weight=10.0,
        half_life_days=None,  # 持续到风险警示撤销
        keywords=(
            '退市风险警示', '终止上市', '强制退市', '暂停上市',
            '无法表示意见', '否定意见', '持续经营存在重大不确定性',
            '叠加实施其他风险警示',
        ),
    ),
    RiskTagRule(
        tag='regulatory', label='监管措施', level='mid', weight=3.0,
        half_life_days=365,
        keywords=(
            '问询函', '关注函', '警示函', '监管函', '公开谴责', '通报批评',
            '纪律处分', '监管谈话', '责令改正', '出具警示',
        ),
    ),
    RiskTagRule(
        tag='financial', label='财务/债务', level='mid', weight=3.0,
        half_life_days=365,
        keywords=(
            '计提减值', '商誉减值', '债务逾期', '逾期未清偿', '无法按期兑付',
            '兑付存在不确定性', '债券违约', '破产', '重整', '预重整', '清算',
            '解散', '业绩预告修正', '业绩快报修正', '业绩预告大幅下修', '持续经营',
        ),
    ),
    RiskTagRule(
        tag='governance', label='治理/股东', level='low', weight=1.0,
        half_life_days=180,
        keywords=(
            '冻结', '司法拍卖', '被执行人', '失信', '违规担保', '资金占用',
            '被动减持', '平仓', '强制平仓', '重大诉讼',
        ),
    ),
)

# ── 负向语境：标题命中任一短语则整条公告跳过（不产生事件） ──
NEGATIVE_PHRASES: tuple[str, ...] = (
    '撤销', '撤回', '解除', '不存在', '取消', '终止调查', '终止核查',
    '无需', '未发生', '不会', '豁免', '免于', '不予', '已消除',
    # 例行合规披露（每家公司每年一条，非风险事件）
    '专项说明', '专项报告', '专项审计', '往来情况', '情况的说明', '自查报告',
)

# 预编译：把所有关键词拼成一个大正则做粗筛（性能），命中后逐规则精确匹配
_KW_PATTERNS = {r.tag: [re.compile(re.escape(k)) for k in r.keywords] for r in RISK_TAG_RULES}
_NEG_PATTERN = re.compile('|'.join(re.escape(p) for p in NEGATIVE_PHRASES))
# 粗筛正则：任一关键词命中即候选（用于 SQL 之外的全量扫描提速）
_ANY_KW_PATTERN = re.compile('|'.join(sorted({re.escape(k) for r in RISK_TAG_RULES for k in r.keywords}, key=len, reverse=True)))

_TAG_RULE_MAP = {r.tag: r for r in RISK_TAG_RULES}

LEVEL_ORDER = {'high': 3, 'mid': 2, 'low': 1}

# 已完成撤销退市风险警示的标题特征：排除申请/进展/继续被实施退市风险警示等未生效情形
_REVOKE_EXCLUDE = ('申请', '争取', '拟撤销', '暂不', '进展', '已取消', '取消', '可能')
# 撤销后仍继续/仍处于退市风险警示（含财务类、规范类等部分撤销），或撤销其他风险警示同时实施退市风险警示
_REVOKE_ONGOING_RE = re.compile(r'(?:继续|仍)[^，。；]{0,12}退市风险警示')
_REVOKE_REIMPOSE_RE = re.compile(
    r'(?:其他风险警示|相关风险警示)[^，。；]{0,20}(?:实施|实行|被实施)退市风险警示'
)

# 重大资产置换完成公告（排除进展、中介核查/法律意见、摘要、评估等文档）
_REORG_COMPLETION_RE = re.compile(r'重大资产置换.*(?:实施情况|实施完成|实施完毕|过户完成|完成过户)')
_REORG_EXCLUDE = (
    '进展', '核查意见', '法律意见', '独立财务顾问', '财务顾问', '持续督导',
    '摘要', '评估', '减值', '业绩承诺', '问询', '保荐', '审计', '备考', '说明',
)
_REORG_RENAME_WINDOW_DAYS = 730


def _parse_iso_date(value: object) -> Optional[date]:
    try:
        return datetime.strptime(str(value)[:10], '%Y-%m-%d').date()
    except (TypeError, ValueError):
        return None


def is_delisting_revocation(title: str) -> bool:
    """标题是否为已完成撤销退市风险警示的公告（非申请、进展或仍继续被实施退市风险警示）。"""
    t = title or ''
    if '撤销' not in t or '退市风险警示' not in t:
        return False
    if any(p in t for p in _REVOKE_EXCLUDE):
        return False
    if _REVOKE_ONGOING_RE.search(t) or _REVOKE_REIMPOSE_RE.search(t):
        return False
    return True


def _is_reorg_completion(title: str) -> bool:
    t = title or ''
    if not _REORG_COMPLETION_RE.search(t):
        return False
    return not any(p in t for p in _REORG_EXCLUDE)


def _is_rename_announcement(title: str) -> bool:
    t = title or ''
    return '证券简称' in t and ('变更' in t or '更名' in t) and '进展' not in t


def detect_reorg_reset_date(announcements) -> Optional[str]:
    """检测重大资产置换完成并随后更名的换壳公司，返回风险历史截断日（置换完成日）。

    announcements: 可迭代的 (ann_date, title)。仅当重大资产置换实施完成/过户完成公告
    之后 2 年内出现证券简称变更公告才认定为换壳，避免普通更名/一般重组误伤。
    """
    comp_dates: list[date] = []
    rename_dates: list[date] = []
    for ann_date, title in announcements:
        dt = _parse_iso_date(ann_date)
        if dt is None:
            continue
        if _is_reorg_completion(str(title or '')):
            comp_dates.append(dt)
        if _is_rename_announcement(str(title or '')):
            rename_dates.append(dt)
    if not comp_dates or not rename_dates:
        return None
    comp_dates = sorted(set(comp_dates))
    for rdt in sorted(set(rename_dates), reverse=True):
        matched = [
            cdt for cdt in comp_dates
            if 0 <= (rdt - cdt).days <= _REORG_RENAME_WINDOW_DAYS
        ]
        if matched:
            return min(matched).isoformat()
    return None


@dataclass
class RiskEvent:
    tag: str
    ann_date: str   # YYYY-MM-DD
    title: str


@dataclass
class RiskTagResult:
    code: str
    name: str = ''
    level: str = 'low'
    score: float = 0.0
    tags: list[str] = field(default_factory=list)
    event_cnt: int = 0
    last_event_date: Optional[str] = None
    last_event_title: Optional[str] = None


def match_events(title: str, ann_date: str) -> list[str]:
    """单条公告标题 → 命中的标签列表（负向语境返回空）。"""
    if not title:
        return []
    if _NEG_PATTERN.search(title):
        return []
    if not _ANY_KW_PATTERN.search(title):
        return []
    tags: list[str] = []
    for rule in RISK_TAG_RULES:
        if any(p.search(title) for p in _KW_PATTERNS[rule.tag]):
            tags.append(rule.tag)
    return tags


def compute_risk(
    code: str,
    events: list[RiskEvent],
    name: str = '',
    *,
    delisting_revocations=None,
    since_date: Optional[str] = None,
) -> RiskTagResult:
    """按事件列表计算个股风险分与标签。

    事件 = (标签, 公告日期, 标题)。重复公告（如同一事件的多条进展）按规则累加。
    delisting_revocations: 已完成撤销退市风险警示的日期列表，撤销日及之前的退市风险事件作废。
    since_date: 风险历史截断日（换壳/重大资产置换完成日），之前的事件不参与计算。
    """
    today = date.today()
    res = RiskTagResult(code=code, name=name)
    active_scores: dict[str, float] = {}
    level_rank = 0
    last_dt: Optional[date] = None

    revoke_dt: Optional[date] = None
    for raw_dt in (delisting_revocations or ()):
        parsed = _parse_iso_date(raw_dt)
        if parsed is not None and (revoke_dt is None or parsed > revoke_dt):
            revoke_dt = parsed
    reset_dt = _parse_iso_date(since_date) if since_date else None

    for ev in events:
        rule = _TAG_RULE_MAP.get(ev.tag)
        if rule is None:
            continue
        ev_dt = _parse_iso_date(ev.ann_date)
        if ev_dt is None:
            continue
        if reset_dt is not None and ev_dt < reset_dt:
            continue
        if ev.tag == 'delisting' and revoke_dt is not None and ev_dt <= revoke_dt:
            continue
        days = (today - ev_dt).days
        if days < 0:
            days = 0
        factor = 1.0 if rule.half_life_days is None else 0.5 ** (days / rule.half_life_days)
        res.score += rule.weight * factor
        # 标签有效性：永久类永远有效；衰减类贡献 <5% 视为过期
        if rule.half_life_days is None or factor >= 0.05:
            active_scores[ev.tag] = max(active_scores.get(ev.tag, 0.0), rule.weight * factor)
            level_rank = max(level_rank, LEVEL_ORDER[rule.level])
        res.event_cnt += 1
        if last_dt is None or ev_dt > last_dt:
            last_dt = ev_dt
            res.last_event_date = ev.ann_date
            res.last_event_title = (ev.title or '')[:120]

    res.tags = [r.tag for r in RISK_TAG_RULES if r.tag in active_scores]
    if not res.tags:
        res.level = 'low'
        res.score = round(res.score, 2)
        return res
    res.level = {3: 'high', 2: 'mid', 1: 'low'}[level_rank]
    res.score = round(res.score, 2)
    return res


def title_matches_any_keyword(title: str) -> bool:
    """粗筛：标题是否含任一关键词（不含负向判断）。"""
    return bool(title) and bool(_ANY_KW_PATTERN.search(title))
