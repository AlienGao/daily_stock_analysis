# -*- coding: utf-8 -*-
"""个股风险标签规则回归测试：*ST 前缀、撤销退市风险警示、换壳截断。"""
from datetime import date, timedelta

from src.risk_tags import (
    RiskEvent,
    compute_risk,
    detect_reorg_reset_date,
    is_delisting_revocation,
    match_events,
)
from scripts.compute_risk_tags import _compute_one


def _d(days_ago: int) -> str:
    return (date.today() - timedelta(days=days_ago)).isoformat()


def test_st_prefix_alone_is_not_delisting():
    assert match_events('*ST美丽:关于召开2025年年度股东大会的通知', '2025-05-01') == []
    assert match_events('*ST美丽:关于公司股票可能被终止上市的风险提示性公告', '2025-05-01') == ['delisting']


def test_negative_phrases_skip_false_positives():
    assert match_events('关于公司股票交易免于被实施退市风险警示的公告', '2025-04-30') == []
    assert match_events('关于法院裁定不予受理债权人对全资子公司重整申请的公告', '2025-05-01') == []


def test_is_delisting_revocation():
    assert is_delisting_revocation('*ST全新:关于公司股票交易撤销退市风险警示暨停牌的公告')
    assert is_delisting_revocation(
        '*ST沈机:沈阳机床股份有限公司关于撤销公司股票退市风险警示并实施其他风险警示暨停复牌的公告'
    )
    assert not is_delisting_revocation('*ST美丽:关于申请撤销退市风险警示的公告')
    assert not is_delisting_revocation('南华生物关于申请撤销退市风险警示的进展公告')
    assert not is_delisting_revocation(
        'ST沈机:沈阳机床股份有限公司关于撤销其他风险警示并实施退市风险警示的公告'
    )
    assert not is_delisting_revocation(
        '关于撤销公司股票交易规范类退市风险警示暨继续被实施财务类退市风险警示及其他风险警示的公告'
    )
    assert not is_delisting_revocation(
        '关于撤销相关风险警示情形暨继续被实施退市风险警示和其他风险警示的公告'
    )


def test_compute_risk_delisting_revocation_clears_prior_events():
    events = [
        RiskEvent('delisting', _d(500), '关于公司股票被实施退市风险警示的公告'),
        RiskEvent('regulatory', _d(30), '关于收到问询函的公告'),
    ]
    res = compute_risk(
        '000007',
        events,
        '全新好',
        delisting_revocations=[_d(400)],
    )
    assert 'delisting' not in res.tags
    assert 'regulatory' in res.tags
    assert res.event_cnt == 1

    # 撤销之后再次被实施退市风险警示，仍应保留退市风险标签
    events_after = events + [RiskEvent('delisting', _d(200), '关于公司股票被实施退市风险警示的公告')]
    res_after = compute_risk(
        '000007',
        events_after,
        '全新好',
        delisting_revocations=[_d(400)],
    )
    assert 'delisting' in res_after.tags
    assert res_after.event_cnt == 2


def test_compute_risk_reorg_since_date_cuts_old_events():
    events = [
        RiskEvent('investigation', _d(1000), '旧公司关于收到立案告知书的公告'),
        RiskEvent('financial', _d(30), '新公司关于债务逾期的公告'),
    ]
    res = compute_risk(
        '600397',
        events,
        '江钨装备',
        since_date=_d(500),
    )
    assert 'investigation' not in res.tags
    assert 'financial' in res.tags
    assert res.event_cnt == 1


def test_detect_reorg_reset_date():
    announcements = [
        ('2025-08-13', '安源煤业关于重大资产置换暨关联交易之标的资产过户进展情况的公告'),
        ('2025-08-16', '中信证券股份有限公司关于安源煤业重大资产置换暨关联交易实施情况之独立财务顾问核查意见'),
        ('2025-08-16', '安源煤业重大资产置换暨关联交易实施情况报告书'),
        ('2025-08-22', '安源煤业关于拟变更公司名称及证券简称的公告'),
        ('2025-09-23', '江西江钨稀贵装备股份有限公司公司证券简称变更实施公告'),
    ]
    assert detect_reorg_reset_date(announcements) == '2025-08-16'
    assert detect_reorg_reset_date([
        ('2025-08-16', '安源煤业重大资产置换暨关联交易实施情况报告书'),
    ]) is None
    assert detect_reorg_reset_date([
        ('2025-08-22', '安源煤业关于拟变更公司名称及证券简称的公告'),
    ]) is None


def test_compute_one_latest_name_and_reorg_cutoff():
    rows = [
        ('安源煤业', '安源煤业关于重大资产置换暨关联交易实施情况报告书', '2025-08-16'),
        ('安源煤业', '安源煤业关于收到上海证券交易所问询函的公告', '2025-07-26'),
        ('安源煤业', '安源煤业关于拟变更公司名称及证券简称的公告', '2025-08-22'),
        ('江钨装备', '江钨装备2026年第一季度报告', '2026-04-20'),
    ]
    res, meta = _compute_one('600397', rows, None)
    assert meta['reset_date'] == '2025-08-16'
    assert res.name == '江钨装备'
    assert res.tags == []


def test_compute_one_revocation_and_latest_name():
    rows = [
        ('*ST全新', '*ST全新:关于公司股票交易撤销退市风险警示暨停牌的公告', '2024-07-01'),
        ('*ST全新', '全新好:关于公司股票被实施退市风险警示的公告', '2023-04-29'),
        ('全新好', '全新好2025年年度报告', '2026-04-01'),
    ]
    res, meta = _compute_one('000007', rows, None)
    assert meta['revocations']
    assert res.name == '全新好'
    assert 'delisting' not in res.tags
    assert res.event_cnt == 0
