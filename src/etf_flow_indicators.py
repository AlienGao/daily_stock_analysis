# -*- coding: utf-8 -*-
"""资金看板宽基技术指标：MACD / OBV / KDJ / RSI / MA 二元信号。

指标口径与项目内其他模块保持一致：
- MACD(12, 26, 9)：DIF = EMA12 - EMA26，DEA = EMA(DIF, 9)
- OBV：收盘上涨加成交量、下跌减成交量，累计后与 20 日均线比较
- KDJ(9, 3, 3)：RSV 平滑得到 K/D/J
- RSI：与选股/告警共用 src.utils.rsi.wilder_rsi（默认 RSI(14)）
- MA：收盘价 MA5 / MA20
"""
from __future__ import annotations

from typing import Any, Optional

import numpy as np
import pandas as pd

from src.quant_factors import compute_quant_factors
from src.utils.rsi import wilder_rsi

# (key, 纵轴标签, 中文条件说明)
ETF_FLOW_INDICATOR_DEFS: tuple[tuple[str, str, str], ...] = (
    ("macd", "MACD", "DIF、DEA > 0"),
    ("obv", "OBV", "OBV > MA20"),
    ("kdj", "KDJ", "K > 50"),
    ("rsi", "RSI", "RSI(14) > 50"),
    ("ma", "MA", "MA5 > MA20"),
)

_MIN_BARS = 20
_MACD_WARMUP_BARS = 26


def resolve_indicator_target_date(
    all_dates: list[str],
    requested: Optional[str] = None,
    warmup_bars: int = _MACD_WARMUP_BARS,
) -> tuple[Optional[str], list[str]]:
    """从可用交易日列表中解析指标展示日与可选交易日范围。

    默认选择最新交易日；指定 ``requested`` 时取不晚于该日的最近交易日，早于可用
    区间时落到最早可用日，晚于最新时落到最新日。返回 ``(effective_date, available_dates)``。
    """
    dates = sorted({str(d).strip() for d in all_dates if str(d).strip()})
    if not dates:
        return requested, []
    if warmup_bars > 1 and len(dates) >= warmup_bars:
        available = dates[warmup_bars - 1:]
    else:
        available = dates
    if requested:
        eligible = [d for d in available if d <= requested]
        effective = eligible[-1] if eligible else available[0]
    else:
        effective = available[-1]
    return effective, available


def _empty_signals() -> dict[str, dict[str, Any]]:
    return {key: {"passed": None, "detail": None} for key, _, _ in ETF_FLOW_INDICATOR_DEFS}


def _compact_num(value: float) -> str:
    """Compact large volume-like numbers for tooltip display."""
    if value is None or not np.isfinite(value):
        return "--"
    av = abs(value)
    if av >= 1e8:
        return f"{value / 1e8:.2f}亿"
    if av >= 1e4:
        return f"{value / 1e4:.1f}万"
    return f"{value:.2f}" if av < 100 else f"{value:.0f}"


def compute_etf_flow_indicator_signals(df: Optional[pd.DataFrame]) -> dict[str, dict[str, Any]]:
    """计算单个宽基指数日线的 5 个二元信号。

    输入需按日期升序（或含 date 列），列为 open/high/low/close/volume（volume 可由 vol 映射）。
    返回 ``{key: {"passed": bool | None, "detail": str | None}}``；数据不足时为 None。
    """
    out = _empty_signals()
    if df is None or df.empty or "close" not in df.columns:
        return out

    work = df.copy()
    if "date" in work.columns:
        work = work.sort_values("date").reset_index(drop=True)

    close = pd.to_numeric(work["close"], errors="coerce")
    work = work.assign(close=close)
    work = work[close.notna() & np.isfinite(close) & (close > 0)].reset_index(drop=True)
    n = len(work)
    if n < _MIN_BARS:
        return out

    close_series = pd.Series(work["close"].to_numpy(dtype=float))

    # 1) MACD：DIF、DEA 均在零轴上方（严格大于 0）
    if n >= _MACD_WARMUP_BARS:
        ema_fast = close_series.ewm(span=12, adjust=False).mean()
        ema_slow = close_series.ewm(span=26, adjust=False).mean()
        dif_series = ema_fast - ema_slow
        dea_series = dif_series.ewm(span=9, adjust=False).mean()
        dif = float(dif_series.iloc[-1])
        dea = float(dea_series.iloc[-1])
        if np.isfinite(dif) and np.isfinite(dea):
            out["macd"] = {
                "passed": bool(dif > 0 and dea > 0),
                "detail": f"DIF {dif:.2f} · DEA {dea:.2f}",
            }

    # 2) OBV 与 20 日均线
    has_volume = False
    if "volume" in work.columns:
        vol = pd.to_numeric(work["volume"], errors="coerce").fillna(0.0)
        has_volume = bool(np.nansum(vol.to_numpy(dtype=float)) > 0)
    qf = compute_quant_factors(work, "broad_index")
    if (
        qf.sufficient_data
        and has_volume
        and qf.obv is not None
        and qf.obv_ma20 is not None
        and np.isfinite(qf.obv)
        and np.isfinite(qf.obv_ma20)
    ):
        out["obv"] = {
            "passed": bool(qf.obv > qf.obv_ma20),
            "detail": f"OBV {_compact_num(qf.obv)} · MA20 {_compact_num(qf.obv_ma20)}",
        }

    # 3) KDJ：K > 50
    k, d, j = float(qf.kdj_k), float(qf.kdj_d), float(qf.kdj_j)
    if np.isfinite(k) and np.isfinite(d) and np.isfinite(j):
        out["kdj"] = {
            "passed": bool(k > 50.0),
            "detail": f"K {k:.1f} · D {d:.1f} · J {j:.1f}",
        }

    # 4) RSI(14) > 50（Wilder 口径，与选股/告警一致）
    rsi_series = wilder_rsi(close_series, 14)
    rsi = float(rsi_series.iloc[-1])
    if np.isfinite(rsi):
        out["rsi"] = {
            "passed": bool(rsi > 50.0),
            "detail": f"RSI(14) {rsi:.1f}",
        }

    # 5) MA5 > MA20
    ma5 = float(close_series.tail(5).mean())
    ma20 = float(close_series.tail(20).mean())
    if np.isfinite(ma5) and np.isfinite(ma20):
        out["ma"] = {
            "passed": bool(ma5 > ma20),
            "detail": f"MA5 {ma5:.2f} · MA20 {ma20:.2f}",
        }

    return out


def build_indicator_signal_items(
    signals: Optional[dict[str, dict[str, Any]]] = None,
) -> list[dict[str, Any]]:
    """把单标的 5 信号字典展开为列表（个股展开行复用同一组口径与顺序）。"""
    source = signals or {}
    items: list[dict[str, Any]] = []
    for key, label, condition in ETF_FLOW_INDICATOR_DEFS:
        item = source.get(key) or {}
        items.append({
            "key": key,
            "label": label,
            "condition": condition,
            "passed": item.get("passed"),
            "detail": item.get("detail"),
        })
    return items


def build_etf_flow_indicator_rows(
    category_frames: dict[str, Optional[pd.DataFrame]],
    cols: list[str],
) -> list[dict[str, Any]]:
    """按列顺序构造前端指标表行：每行一个指标，values 以宽基分类为键。"""
    signals = {
        cat: compute_etf_flow_indicator_signals(category_frames.get(cat))
        for cat in cols
    }
    rows: list[dict[str, Any]] = []
    for key, label, condition in ETF_FLOW_INDICATOR_DEFS:
        values: dict[str, Optional[bool]] = {}
        details: dict[str, Optional[str]] = {}
        for cat in cols:
            item = signals.get(cat, {}).get(key) or {}
            values[cat] = item.get("passed")
            details[cat] = item.get("detail")
        rows.append({
            "key": key,
            "label": label,
            "condition": condition,
            "values": values,
            "details": details,
        })
    return rows
