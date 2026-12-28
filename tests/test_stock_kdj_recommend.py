# -*- coding: utf-8 -*-
"""个股推荐规则 v2 回归：机会/趋势/过热分项与风险机会环比。"""
from __future__ import annotations

import api.v1.endpoints.market as market_endpoint


def _passes(**overrides) -> bool:
    inputs = {"trend_score": 62, "overheat_score": 49}
    params = {
        "score": 60,
        "base_score": 50,
        "inputs": inputs,
        "risk_t": 51.0,
        "risk_p": 50.0,
        "opp_t": 49.0,
        "opp_p": 50.0,
    }
    params.update(overrides)
    return market_endpoint._recommend_rule_passes(**params)


def test_recommend_rule_passes_at_every_threshold_boundary():
    assert _passes() is True
    assert _passes(score=59) is False
    assert _passes(base_score=49) is False
    assert _passes(inputs={"trend_score": 61, "overheat_score": 0}) is False
    assert _passes(inputs={"trend_score": 62, "overheat_score": 50}) is False
    assert _passes(inputs=None) is False


def test_recommend_rule_requires_risk_up_and_opportunity_down():
    assert _passes(risk_t=50.0, risk_p=50.0) is False
    assert _passes(opp_t=50.0, opp_p=50.0) is False
    assert _passes(opp_t=51.0, opp_p=50.0) is False
