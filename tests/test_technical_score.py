# -*- coding: utf-8 -*-
"""技术评分 v2（机会/趋势/过热三分项）回归测试。"""
from __future__ import annotations

import numpy as np
import pandas as pd

from src.etf_flow_indicators import compute_etf_flow_indicator_signals
from src.technical_score import (
    SCORE_INDICATOR_KEYS,
    SCORE_OVERHEAT_WEIGHT,
    SCORE_TREND_WEIGHTS,
    SCORE_VERSION,
    SCORE_WEIGHTS,
    compute_indicator_flags,
    compute_technical_metrics,
    latest_indicator_flags_batch,
    latest_technical_score_inputs_batch,
    trend_confirmation_score,
    weighted_technical_score,
)


def _frame(n: int, seed: int = 7, volume: bool = True) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    close = 100 + np.cumsum(rng.normal(0, 1, n))
    data = {
        "date": pd.date_range("2025-01-01", periods=n).strftime("%Y-%m-%d"),
        "close": close,
    }
    if volume:
        data["volume"] = rng.integers(1000, 5000, n).astype(float)
    return pd.DataFrame(data)


def test_flags_match_page_indicator_signal_definition():
    for n in (19, 20, 25, 26, 60, 120):
        df = _frame(n)
        flags = compute_indicator_flags(df).iloc[-1]
        signals = compute_etf_flow_indicator_signals(df)
        for key in SCORE_INDICATOR_KEYS:
            expected = bool(signals[key]["passed"]) if signals[key]["passed"] is not None else False
            assert bool(flags[key]) is expected, (n, key, flags[key], signals[key])


def test_missing_volume_disables_only_obv_bonus():
    df = _frame(60, volume=False)
    flags = compute_indicator_flags(df).iloc[-1]
    assert bool(flags["obv"]) is False
    assert compute_indicator_flags(df).columns.tolist() == ["date", "macd", "obv", "rsi", "ma"]


def test_weighted_technical_score_uses_v2_weights():
    assert SCORE_VERSION == 2
    assert abs(sum(SCORE_WEIGHTS.values()) - 1.0) < 1e-9
    assert SCORE_WEIGHTS == {"opportunity": 0.80, "trend": 0.20}
    assert SCORE_OVERHEAT_WEIGHT == 0.10
    assert abs(sum(SCORE_TREND_WEIGHTS.values()) - 1.0) < 1e-9
    assert trend_confirmation_score({"macd": True, "rsi": True, "obv": False, "ma": False}) == 62
    # 机会 50×80% + 趋势(MACD+OBV=50)×20% = 50
    assert weighted_technical_score(50, {"macd": True, "obv": True}, overheat_score=0) == 50
    # 机会 50×80% + 趋势(MACD+MA=50)×20% - 过热 30×10% = 47
    assert weighted_technical_score(50, {
        "macd": {"passed": True},
        "obv": {"passed": None},
        "rsi": {"passed": False},
        "ma": {"passed": True},
    }, overheat_score=30) == 47
    # 机会 80×80% + 趋势 100×20% - 过热 100×10% = 74
    assert weighted_technical_score(
        80,
        {"macd": True, "obv": True, "rsi": True, "ma": True},
        overheat_score=100,
    ) == 74
    # 直接传入评分输入结构时自动读取 overheat_score
    assert weighted_technical_score(80, {
        "flags": {"macd": True, "obv": True, "rsi": True, "ma": True},
        "trend_score": 100,
        "overheat_score": 20,
    }) == 82
    # 缺失指标/过热分按 0 计：机会 50×80% = 40
    assert weighted_technical_score(50, None) == 40


def test_latest_flags_batch_matches_exact_and_isolates_codes():
    a = _frame(180, seed=1)
    b = _frame(180, seed=2)
    a["code"] = "000001"
    b["code"] = "600000"
    merged = pd.concat([a, b], ignore_index=True)
    batch = latest_indicator_flags_batch(merged.sort_values(["code", "date"]))
    for code, sub in merged.groupby("code"):
        exact = compute_indicator_flags(sub).iloc[-1]
        expected = {key: bool(exact[key]) for key in SCORE_INDICATOR_KEYS}
        assert batch[str(code)] == expected


def test_technical_metrics_trend_and_overheat_scores():
    n = 80
    dates = pd.bdate_range("2025-01-01", periods=n).strftime("%Y-%m-%d")
    rising = pd.DataFrame({
        "date": dates,
        "close": 100.0 + np.arange(n),
        "volume": 1000.0,
    })
    metrics = compute_technical_metrics(rising)
    last = metrics.iloc[-1]
    assert bool(last["macd"]) and bool(last["obv"]) and bool(last["rsi"]) and bool(last["ma"])
    assert int(last["trend_score"]) == 100
    assert int(last["overheat_score"]) == 100

    declining = rising.assign(close=200.0 - np.arange(n))
    last_decline = compute_technical_metrics(declining).iloc[-1]
    assert int(last_decline["trend_score"]) == 0
    assert int(last_decline["overheat_score"]) == 0


def test_latest_score_inputs_batch_matches_single_metrics():
    n = 160
    dates = pd.bdate_range("2025-01-01", periods=n).strftime("%Y-%m-%d")
    frames = []
    for code, drift in (("000001", 0.8), ("600000", -0.4)):
        close = 100.0 + np.cumsum(np.linspace(drift, drift, n))
        frames.append(pd.DataFrame({
            "code": code,
            "date": dates,
            "close": close,
            "volume": 1000.0,
        }))
    merged = pd.concat(frames, ignore_index=True)
    batch = latest_technical_score_inputs_batch(merged)
    for code, sub in merged.groupby("code"):
        exact = compute_technical_metrics(sub).iloc[-1]
        expected = {key: bool(exact[key]) for key in SCORE_INDICATOR_KEYS}
        assert batch[code]["flags"] == expected
        assert batch[code]["trend_score"] == int(exact["trend_score"])
        assert batch[code]["overheat_score"] == int(exact["overheat_score"])
