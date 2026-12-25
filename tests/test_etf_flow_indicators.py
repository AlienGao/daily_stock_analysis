# -*- coding: utf-8 -*-
"""资金看板宽基技术指标信号（MACD / OBV / KDJ / RSI / MA）回归测试。"""
from __future__ import annotations

import numpy as np
import pandas as pd

from src.etf_flow_indicators import (
    ETF_FLOW_INDICATOR_DEFS,
    build_etf_flow_indicator_rows,
    build_indicator_signal_items,
    compute_etf_flow_indicator_signals,
    resolve_indicator_target_date,
)
from src.market_kdj import build_industry_index_frame


def _trend_frame(n: int = 80, rising: bool = True) -> pd.DataFrame:
    close = np.arange(100, 100 + n, dtype=float) if rising else np.arange(100 + n, 100, -1, dtype=float)
    dates = pd.date_range("2025-01-01", periods=n, freq="B").strftime("%Y%m%d")
    return pd.DataFrame({
        "date": dates,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": np.full(n, 1000.0),
    })


def test_signals_all_pass_in_uptrend():
    sig = compute_etf_flow_indicator_signals(_trend_frame(rising=True))
    for key, _, _ in ETF_FLOW_INDICATOR_DEFS:
        assert sig[key]["passed"] is True, key
        assert sig[key]["detail"]
    assert "DIF" in sig["macd"]["detail"] and "DEA" in sig["macd"]["detail"]
    assert "OBV" in sig["obv"]["detail"] and "MA20" in sig["obv"]["detail"]
    assert sig["kdj"]["detail"].startswith("K ")
    assert sig["rsi"]["detail"].startswith("RSI(14)")
    assert sig["ma"]["detail"].startswith("MA5 ")


def test_signals_all_fail_in_downtrend():
    sig = compute_etf_flow_indicator_signals(_trend_frame(rising=False))
    for key, _, _ in ETF_FLOW_INDICATOR_DEFS:
        assert sig[key]["passed"] is False, key


def test_signals_insufficient_bars_return_none():
    sig = compute_etf_flow_indicator_signals(_trend_frame(n=19))
    for key, _, _ in ETF_FLOW_INDICATOR_DEFS:
        assert sig[key] == {"passed": None, "detail": None}


def test_obv_is_none_without_valid_volume():
    frame = _trend_frame().drop(columns=["volume"])
    sig = compute_etf_flow_indicator_signals(frame)
    assert sig["obv"] == {"passed": None, "detail": None}
    # 其余指标仅依赖收盘价，仍应正常计算
    assert sig["macd"]["passed"] is True
    assert sig["kdj"]["passed"] is True
    assert sig["rsi"]["passed"] is True
    assert sig["ma"]["passed"] is True


def test_signals_sorted_by_date_and_invalid_close_rows_dropped():
    frame = _trend_frame()
    shuffled = frame.sample(frac=1.0, random_state=7).reset_index(drop=True)
    sig_shuffled = compute_etf_flow_indicator_signals(shuffled)
    sig_sorted = compute_etf_flow_indicator_signals(frame)
    assert sig_shuffled == sig_sorted


def test_build_rows_follows_columns_and_shape():
    frames = {
        "沪深300": _trend_frame(rising=True),
        "中证500": _trend_frame(rising=False),
    }
    rows = build_etf_flow_indicator_rows(frames, ["沪深300", "中证500", "无数据宽基"])
    assert [r["key"] for r in rows] == [k for k, _, _ in ETF_FLOW_INDICATOR_DEFS]
    assert [r["label"] for r in rows] == ["MACD", "OBV", "KDJ", "RSI", "MA"]
    for r in rows:
        assert list(r["values"].keys()) == ["沪深300", "中证500", "无数据宽基"]
        assert r["values"]["沪深300"] is True
        assert r["values"]["中证500"] is False
        assert r["values"]["无数据宽基"] is None
        assert r["details"]["无数据宽基"] is None


def test_build_indicator_signal_items_for_single_stock():
    sig = compute_etf_flow_indicator_signals(_trend_frame(rising=True))
    items = build_indicator_signal_items(sig)
    assert [it["key"] for it in items] == [k for k, _, _ in ETF_FLOW_INDICATOR_DEFS]
    assert all(it["passed"] is True for it in items)
    assert all(it["detail"] for it in items)
    assert all(it["condition"] for it in items)
    # 无数据时仍返回 5 项，passed/detail 为 None
    empty = build_indicator_signal_items(None)
    assert len(empty) == len(ETF_FLOW_INDICATOR_DEFS)
    assert all(it["passed"] is None and it["detail"] is None for it in empty)


def test_build_industry_index_frame_uses_ohlc_and_close_fallback():
    dates = pd.date_range("2025-01-01", periods=3, freq="B").strftime("%Y-%m-%d")
    idx_ind = {
        dates[0]: (10.0, 1.0, 9.5, 10.5, 9.4, 1000.0),
        dates[1]: (11.0, 2.0, None, None, None, 1100.0),
        dates[2]: (12.0, 3.0, 11.5, 12.5, 11.0, 1200.0),
    }
    frame = build_industry_index_frame(dict(reversed(list(idx_ind.items()))))
    assert frame["date"].tolist() == dates.tolist()
    assert frame["open"].tolist() == [9.5, 11.0, 11.5]
    assert frame["high"].tolist() == [10.5, 11.0, 12.5]
    assert frame["low"].tolist() == [9.4, 11.0, 11.0]
    assert frame["volume"].tolist() == [1000.0, 1100.0, 1200.0]


def test_industry_index_frame_feeds_same_five_signals():
    dates = pd.date_range("2025-01-01", periods=80, freq="B").strftime("%Y-%m-%d")
    rising = {
        d: (100.0 + i, 1.0, 100.0 + i - 0.5, 100.0 + i + 1.0, 100.0 + i - 1.0, 1000.0 + i)
        for i, d in enumerate(dates)
    }
    sig = compute_etf_flow_indicator_signals(build_industry_index_frame(rising))
    for key, _, _ in ETF_FLOW_INDICATOR_DEFS:
        assert sig[key]["passed"] is True, key
    assert build_industry_index_frame({}).empty


def test_resolve_indicator_target_date_defaults_latest_after_warmup():
    dates = [f"2025-01-{d:02d}" for d in range(1, 31)]  # 30 个交易日
    effective, available = resolve_indicator_target_date(dates)
    assert effective == "2025-01-30"
    assert available[0] == "2025-01-26"  # 跳过前 25 根预热
    assert len(available) == 5
    assert available[-1] == effective


def test_resolve_indicator_target_date_snaps_and_clamps():
    dates = ["2025-01-02", "2025-01-03", "2025-01-06", "2025-01-07"]
    effective, available = resolve_indicator_target_date(dates, "2025-01-05", warmup_bars=1)
    assert available == dates
    assert effective == "2025-01-03"  # 非交易日落到此前最近交易日
    assert resolve_indicator_target_date(dates, "2025-01-01", warmup_bars=1)[0] == "2025-01-02"
    assert resolve_indicator_target_date(dates, "2025-02-01", warmup_bars=1)[0] == "2025-01-07"


def test_resolve_indicator_target_date_empty_and_short():
    assert resolve_indicator_target_date([], None) == (None, [])
    assert resolve_indicator_target_date([], "2025-01-02") == ("2025-01-02", [])
    dates = ["2025-01-03", "2025-01-02", "2025-01-02"]
    effective, available = resolve_indicator_target_date(dates, warmup_bars=5)
    assert available == ["2025-01-02", "2025-01-03"]
    assert effective == "2025-01-03"
