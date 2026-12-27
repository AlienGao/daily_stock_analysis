# -*- coding: utf-8 -*-
"""技术评分（KDJ/MACD/RSI/OBV/MA 加权）回归测试。"""
from __future__ import annotations

import numpy as np
import pandas as pd

from src.etf_flow_indicators import compute_etf_flow_indicator_signals
from src.technical_score import (
    SCORE_INDICATOR_KEYS,
    SCORE_WEIGHTS,
    compute_indicator_flags,
    latest_indicator_flags_batch,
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


def test_weighted_technical_score_uses_configured_weights():
    assert abs(sum(SCORE_WEIGHTS.values()) - 1.0) < 1e-9
    assert SCORE_WEIGHTS == {
        "macd": 0.25, "rsi": 0.25, "kdj": 0.20, "obv": 0.15, "ma": 0.15,
    }
    # KDJ 40×20% + MACD 100×25% + OBV 100×15% = 48
    assert weighted_technical_score(40, {"macd": True, "obv": True}) == 48
    # KDJ 50×20% + MACD 25% + MA 15% = 50
    assert weighted_technical_score(50, {
        "macd": {"passed": True},
        "obv": {"passed": None},
        "rsi": {"passed": False},
        "ma": {"passed": True},
    }) == 50
    # KDJ 95×20% + 四项全部满足 80 = 99
    assert weighted_technical_score(95, {"macd": True, "obv": True, "rsi": True, "ma": True}) == 99
    assert weighted_technical_score(100, {"macd": True, "obv": True, "rsi": True, "ma": True}) == 100
    # 指标不可得时四项按 0 分计：50×20% = 10
    assert weighted_technical_score(50, None) == 10
    assert weighted_technical_score(73, {"macd": True}) == 40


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
