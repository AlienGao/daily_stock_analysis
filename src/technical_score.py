# -*- coding: utf-8 -*-
"""技术评分：机会、趋势确认与过热三分项合成（v2）。

指标口径复用资金看板指标信号（MACD 12/26/9、OBV 与 20 日均线、RSI(14)、MA5/MA20）：
- MACD：DIF、DEA 均 > 0
- OBV：OBV > OBV 的 20 日均线
- RSI：RSI(14) > 50
- MA：MA5 > MA20

评分结构：
- opportunity_score：KDJ 多信号机会分（0-100），保持原 KDJ 基础分口径；
- trend_score：MACD/RSI/OBV/MA 四项趋势条件按 25/25/15/15 归一化为 0-100；
- overheat_score：RSI 高位、20 日涨幅、MA20 乖离三个过热信号的最大值映射为 0-100；
- 技术评分 = 80% × opportunity_score + 20% × trend_score - 10% × overheat_score。

历史样本显示趋势条件对未来 20 日收益贡献偏负、KDJ 机会分为正，因此 v2 将
KDJ 机会分作为主项，趋势仅作少量确认，过热作为扣分项。结果四舍五入并限制在 0-100。
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import numpy as np
import pandas as pd

from src.utils.rsi import wilder_rsi

SCORE_INDICATOR_KEYS: tuple[str, ...] = ("macd", "obv", "rsi", "ma")
# v2 评分权重：KDJ 机会分 80% + 趋势确认 20%，过热单独扣分最多 10 分。
SCORE_WEIGHTS: dict[str, float] = {
    "opportunity": 0.80,
    "trend": 0.20,
}
SCORE_OVERHEAT_WEIGHT = 0.10
# 四项趋势条件内部相对权重（归一化到 1，原比例为 25/25/15/15）。
SCORE_TREND_WEIGHTS: dict[str, float] = {
    "macd": 0.3125,
    "rsi": 0.3125,
    "obv": 0.1875,
    "ma": 0.1875,
}
SCORE_VERSION = 2
SCORE_MIN_BARS = 20
_SCORE_MACD_BARS = 26
# 过热映射阈值：达到 START 开始计分，达到 FULL 计满分。
_OVERHEAT_RSI_START, _OVERHEAT_RSI_FULL = 65.0, 85.0
_OVERHEAT_RET20_START, _OVERHEAT_RET20_FULL = 10.0, 35.0
_OVERHEAT_MA20_START, _OVERHEAT_MA20_FULL = 8.0, 25.0


def _empty_metrics(has_date: bool) -> pd.DataFrame:
    data: dict[str, Any] = {}
    if has_date:
        data["date"] = []
    for key in SCORE_INDICATOR_KEYS:
        data[key] = []
    data["trend_score"] = []
    data["overheat_score"] = []
    return pd.DataFrame(data)


def _indicator_metrics(df: pd.DataFrame | None) -> pd.DataFrame:
    """计算单只标的逐日技术确认信号、趋势确认分与过热分。"""
    has_date = bool(df is not None and "date" in getattr(df, "columns", []))
    if df is None or df.empty or "close" not in df.columns:
        return _empty_metrics(has_date)

    work = df.copy()
    if "date" in work.columns:
        work = work.sort_values("date").reset_index(drop=True)
    close = pd.to_numeric(work["close"], errors="coerce")
    close_arr = close.to_numpy(dtype=float)
    valid = np.isfinite(close_arr) & (close_arr > 0)
    work = work.loc[valid].reset_index(drop=True)
    if work.empty:
        return _empty_metrics(has_date)
    n = len(work)
    if has_date:
        dates = work["date"]
    if n < SCORE_MIN_BARS:
        out = pd.DataFrame({key: np.zeros(n, dtype=bool) for key in SCORE_INDICATOR_KEYS})
        if has_date:
            out.insert(0, "date", dates.to_numpy())
        out["trend_score"] = np.zeros(n, dtype=int)
        out["overheat_score"] = np.zeros(n, dtype=int)
        return out

    close_s = pd.Series(pd.to_numeric(work["close"], errors="coerce").to_numpy(dtype=float))
    bars = np.arange(1, n + 1)

    # MACD(12, 26, 9)：DIF/DEA 均在零轴上方（至少 26 根 K 线）
    ema12 = close_s.ewm(span=12, adjust=False).mean()
    ema26 = close_s.ewm(span=26, adjust=False).mean()
    dif = ema12 - ema26
    dea = dif.ewm(span=9, adjust=False).mean()
    macd_ok = ((dif > 0) & (dea > 0)).to_numpy(dtype=bool) & (bars >= _SCORE_MACD_BARS)

    # OBV：同花顺/项目口径为收盘涨跌方向累计成交量，与 20 日均线比较
    if "volume" in work.columns:
        vol = pd.to_numeric(work["volume"], errors="coerce").to_numpy(dtype=float)
        vol = np.where(np.isfinite(vol) & (vol > 0), vol, 0.0)
    else:
        vol = np.zeros(n, dtype=float)
    delta = close_s.diff().fillna(0.0).to_numpy(dtype=float)
    signed_vol = np.where(delta > 0, vol, np.where(delta < 0, -vol, 0.0))
    signed_vol[0] = 0.0
    obv = pd.Series(signed_vol).cumsum()
    obv_ma20 = obv.rolling(20, min_periods=1).mean()
    obv_ok = (
        (obv > obv_ma20).to_numpy(dtype=bool) & (bars >= SCORE_MIN_BARS)
        if bool(vol.sum() > 0)
        else np.zeros(n, dtype=bool)
    )

    # RSI(14) > 50（Wilder，与页面显示的 RSI 信号严格同源）
    rsi = wilder_rsi(close_s, 14)
    rsi_ok = (rsi > 50.0).to_numpy(dtype=bool)

    ma5 = close_s.rolling(5, min_periods=5).mean()
    ma20 = close_s.rolling(20, min_periods=20).mean()
    ma_ok = ((ma5 > ma20).to_numpy(dtype=bool)) & (bars >= SCORE_MIN_BARS)

    trend_arr = (
        macd_ok.astype(float) * SCORE_TREND_WEIGHTS["macd"]
        + rsi_ok.astype(float) * SCORE_TREND_WEIGHTS["rsi"]
        + obv_ok.astype(float) * SCORE_TREND_WEIGHTS["obv"]
        + ma_ok.astype(float) * SCORE_TREND_WEIGHTS["ma"]
    )
    trend = np.rint(np.clip(trend_arr, 0.0, 1.0) * 100.0).astype(int)

    # 过热：RSI 高位、20 日涨幅、MA20 乖离的最大值映射，数据不足按 0。
    ret20_pct = (close_s / close_s.shift(20) - 1.0) * 100.0
    ma20_ext_pct = (close_s / ma20 - 1.0) * 100.0
    heat_rsi = np.clip(
        (rsi.to_numpy(dtype=float) - _OVERHEAT_RSI_START)
        / (_OVERHEAT_RSI_FULL - _OVERHEAT_RSI_START),
        0.0, 1.0,
    )
    heat_ret20 = np.clip(
        (ret20_pct.to_numpy(dtype=float) - _OVERHEAT_RET20_START)
        / (_OVERHEAT_RET20_FULL - _OVERHEAT_RET20_START),
        0.0, 1.0,
    )
    heat_ma20 = np.clip(
        (ma20_ext_pct.to_numpy(dtype=float) - _OVERHEAT_MA20_START)
        / (_OVERHEAT_MA20_FULL - _OVERHEAT_MA20_START),
        0.0, 1.0,
    )
    heat = np.maximum.reduce([
        np.nan_to_num(heat_rsi, nan=0.0),
        np.nan_to_num(heat_ret20, nan=0.0),
        np.nan_to_num(heat_ma20, nan=0.0),
    ])
    heat = np.where(bars >= SCORE_MIN_BARS, heat, 0.0)
    overheat = np.rint(np.clip(heat, 0.0, 1.0) * 100.0).astype(int)

    out = pd.DataFrame({
        "macd": macd_ok,
        "obv": obv_ok,
        "rsi": rsi_ok,
        "ma": ma_ok,
        "trend_score": trend,
        "overheat_score": overheat,
    })
    if has_date:
        out.insert(0, "date", dates.to_numpy())
    return out


def compute_indicator_flags(df: pd.DataFrame | None) -> pd.DataFrame:
    """计算单只标的逐日技术确认布尔信号。

    仅需 close（必需）与 volume（OBV 用），存在 date 列时按日期升序并原样返回。
    返回列为 date（如有）+ macd/obv/rsi/ma，值均为 bool；数据不足时对应项为 False。
    与 ``compute_etf_flow_indicator_signals`` 使用同一指标口径。
    """
    metrics = _indicator_metrics(df)
    cols = (["date"] if "date" in metrics.columns else []) + list(SCORE_INDICATOR_KEYS)
    return metrics[cols]


def compute_technical_metrics(df: pd.DataFrame | None) -> pd.DataFrame:
    """逐日指标、趋势确认分与过热分（供评分/分项展示使用）。"""
    return _indicator_metrics(df)


def latest_indicator_flags(df: pd.DataFrame | None) -> dict[str, bool]:
    """返回单只标的最新一行的技术确认布尔信号。"""
    flags = compute_indicator_flags(df)
    if flags.empty:
        return {key: False for key in SCORE_INDICATOR_KEYS}
    last = flags.iloc[-1]
    return {key: bool(last[key]) for key in SCORE_INDICATOR_KEYS}


def _latest_technical_inputs_batch(
    df: pd.DataFrame | None,
    *,
    code_col: str = "code",
    rsi_exact_margin: float = 0.01,
) -> dict[str, dict[str, Any]]:
    """批量计算每只标的最新一行信号与趋势/过热分（向量化，供全市场评分使用）。

    EMA/OBV/均线按代码分组向量化计算；RSI 使用同口径的 Wilder 平滑近似，并对
    距 50 阈值 ``rsi_exact_margin`` 以内的标的用精确算法复核，避免阈值边界漂移。
    """
    if (
        df is None
        or df.empty
        or code_col not in df.columns
        or "close" not in df.columns
    ):
        return {}
    work = df.copy()
    if "date" in work.columns:
        work = work.sort_values([code_col, "date"]).reset_index(drop=True)
    else:
        work = work.reset_index(drop=True)
    close = pd.to_numeric(work["close"], errors="coerce")
    close_arr = close.to_numpy(dtype=float)
    valid = np.isfinite(close_arr) & (close_arr > 0)
    work = work.loc[valid].reset_index(drop=True)
    if work.empty:
        return {}
    close_s = close.loc[valid].reset_index(drop=True)
    codes = work[code_col]
    bars = work.groupby(code_col, sort=False).cumcount().to_numpy() + 1

    def _grp_ewm(series: pd.Series, span: int | None = None, alpha: float | None = None) -> pd.Series:
        kwargs = {"adjust": False}
        if span is not None:
            kwargs["span"] = span
        if alpha is not None:
            kwargs["alpha"] = alpha
        return (
            series.groupby(codes, sort=False)
            .ewm(**kwargs)
            .mean()
            .reset_index(level=0, drop=True)
            .sort_index()
        )

    def _grp_rolling(series: pd.Series, window: int, min_periods: int) -> pd.Series:
        return (
            series.groupby(codes, sort=False)
            .rolling(window, min_periods=min_periods)
            .mean()
            .reset_index(level=0, drop=True)
            .sort_index()
        )

    ema12 = _grp_ewm(close_s, span=12)
    ema26 = _grp_ewm(close_s, span=26)
    dif = ema12 - ema26
    dea = _grp_ewm(dif, span=9)
    macd_ok = ((dif > 0) & (dea > 0)).to_numpy(dtype=bool) & (bars >= _SCORE_MACD_BARS)

    if "volume" in work.columns:
        vol_arr = pd.to_numeric(work["volume"], errors="coerce").to_numpy(dtype=float)
        vol_arr = np.where(np.isfinite(vol_arr) & (vol_arr > 0), vol_arr, 0.0)
    else:
        vol_arr = np.zeros(len(work), dtype=float)
    vol_s = pd.Series(vol_arr)
    delta = close_s.groupby(codes, sort=False).diff().fillna(0.0)
    delta_arr = delta.to_numpy(dtype=float)
    signed_vol = np.where(delta_arr > 0, vol_arr, np.where(delta_arr < 0, -vol_arr, 0.0))
    obv = pd.Series(signed_vol).groupby(codes, sort=False).cumsum()
    obv_ma20 = _grp_rolling(obv, 20, 1)
    vol_sum = vol_s.groupby(codes, sort=False).transform("sum")
    obv_ok = (
        (obv > obv_ma20).to_numpy(dtype=bool)
        & (bars >= SCORE_MIN_BARS)
        & (vol_sum.to_numpy(dtype=float) > 0)
    )

    gains = delta.clip(lower=0.0)
    losses = (-delta).clip(lower=0.0)
    avg_gain = _grp_ewm(gains, alpha=1.0 / 14.0)
    avg_loss = _grp_ewm(losses, alpha=1.0 / 14.0)
    rsi = 100.0 - 100.0 / (1.0 + avg_gain / avg_loss.replace(0.0, np.nan))
    rsi = rsi.where(avg_loss > 0, np.where(avg_gain > 0, 100.0, 50.0))
    no_move = delta.abs().groupby(codes, sort=False).cumsum().eq(0)
    rsi = rsi.mask(no_move, 50.0).clip(0.0, 100.0)
    rsi_ok = (rsi > 50.0).to_numpy(dtype=bool) & (bars >= SCORE_MIN_BARS)

    ma5 = _grp_rolling(close_s, 5, 5)
    ma20 = _grp_rolling(close_s, 20, 20)
    ma_ok = ((ma5 > ma20).to_numpy(dtype=bool)) & (bars >= SCORE_MIN_BARS)

    prev20 = close_s.groupby(codes, sort=False).shift(20)
    ret20_pct = (close_s / prev20 - 1.0) * 100.0
    ma20_ext_pct = (close_s / ma20 - 1.0) * 100.0
    heat_rsi = ((rsi - _OVERHEAT_RSI_START) / (_OVERHEAT_RSI_FULL - _OVERHEAT_RSI_START)).clip(0.0, 1.0)
    heat_ret20 = ((ret20_pct - _OVERHEAT_RET20_START) / (_OVERHEAT_RET20_FULL - _OVERHEAT_RET20_START)).clip(0.0, 1.0)
    heat_ma20 = ((ma20_ext_pct - _OVERHEAT_MA20_START) / (_OVERHEAT_MA20_FULL - _OVERHEAT_MA20_START)).clip(0.0, 1.0)
    heat = np.maximum.reduce([
        heat_rsi.fillna(0.0).to_numpy(dtype=float),
        heat_ret20.fillna(0.0).to_numpy(dtype=float),
        heat_ma20.fillna(0.0).to_numpy(dtype=float),
    ])
    heat = np.where(bars >= SCORE_MIN_BARS, heat, 0.0)
    overheat = np.rint(np.clip(heat, 0.0, 1.0) * 100.0).astype(int)

    flags = pd.DataFrame({
        code_col: work[code_col].to_numpy(),
        "macd": macd_ok,
        "obv": obv_ok,
        "rsi": rsi_ok,
        "ma": ma_ok,
    })
    flags["_pos"] = np.arange(len(flags))
    latest = flags.groupby(code_col, sort=False).tail(1).copy()

    # 阈值附近的 RSI 用与页面信号严格一致的精确实现复核
    if rsi_exact_margin > 0:
        approx_rsi = rsi.loc[latest.index].to_numpy(dtype=float)
        near = latest.index[np.abs(approx_rsi - 50.0) <= rsi_exact_margin]
        for idx in near:
            code = flags.at[idx, code_col]
            sub = work[work[code_col] == code]
            exact = compute_indicator_flags(sub)
            if exact.empty:
                continue
            last = exact.iloc[-1]
            pos = int(flags.at[idx, "_pos"])
            for key in SCORE_INDICATOR_KEYS:
                flags.at[pos, key] = bool(last[key])

    latest = flags.groupby(code_col, sort=False).tail(1)
    result: dict[str, dict[str, Any]] = {}
    for _, row in latest.iterrows():
        row_flags = {key: bool(row[key]) for key in SCORE_INDICATOR_KEYS}
        trend = round(
            sum(
                SCORE_TREND_WEIGHTS[key]
                for key, passed in row_flags.items()
                if passed
            ) * 100.0
        )
        result[str(row[code_col])] = {
            "flags": row_flags,
            "trend_score": int(trend),
            "overheat_score": int(overheat[int(row["_pos"])]),
        }
    return result


def latest_technical_score_inputs_batch(
    df: pd.DataFrame | None,
    *,
    code_col: str = "code",
    rsi_exact_margin: float = 0.01,
) -> dict[str, dict[str, Any]]:
    """批量返回 code → {flags, trend_score, overheat_score}，供加权评分使用。"""
    return _latest_technical_inputs_batch(
        df, code_col=code_col, rsi_exact_margin=rsi_exact_margin,
    )


def latest_indicator_flags_batch(
    df: pd.DataFrame | None,
    *,
    code_col: str = "code",
    rsi_exact_margin: float = 0.01,
) -> dict[str, dict[str, bool]]:
    """批量计算每只标的最新一行技术确认布尔信号。"""
    return {
        code: row["flags"]
        for code, row in _latest_technical_inputs_batch(
            df, code_col=code_col, rsi_exact_margin=rsi_exact_margin,
        ).items()
    }


def _passed(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, Mapping):
        value = value.get("passed")
    elif hasattr(value, "get") and not isinstance(value, (str, bytes)):
        try:
            value = value.get("passed", value)
        except Exception:  # noqa: BLE001 - defensive for non-mapping row objects
            pass
    if value is None:
        return False
    try:
        if isinstance(value, float) and not np.isfinite(value):
            return False
        return bool(value)
    except Exception:  # noqa: BLE001 - pd.NA etc.
        return False


def _signal_value(signals: Any, key: str) -> Any:
    if signals is None:
        return None
    try:
        return signals.get(key) if hasattr(signals, "get") else getattr(signals, key, None)
    except Exception:  # noqa: BLE001
        return None


def trend_confirmation_score(
    signals: Mapping[str, Any] | pd.Series | Any | None,
) -> int:
    """四项趋势条件按归一化权重合成 0-100 趋势确认分。"""
    if isinstance(signals, Mapping) and isinstance(signals.get("flags"), Mapping):
        signals = signals["flags"]
    total = 0.0
    for key, weight in SCORE_TREND_WEIGHTS.items():
        if _passed(_signal_value(signals, key)):
            total += weight
    return max(0, min(100, int(round(total * 100.0))))


def weighted_technical_score(
    base_score: Any,
    signals: Mapping[str, Any] | pd.Series | Any | None,
    *,
    overheat_score: Any = None,
) -> int:
    """合成 v2 技术评分，返回 0-100 整数。

    公式：``0.8 × 机会分 + 0.2 × 趋势确认分 - 0.1 × 过热分``。
    ``signals`` 可为四项布尔/原始信号映射，也可直接传
    ``latest_technical_score_inputs_batch`` 返回的 ``{flags, trend_score, overheat_score}``；
    后者会自动读取过热分。缺省或非法的过热分按 0 处理。
    """
    if isinstance(signals, Mapping) and isinstance(signals.get("flags"), Mapping):
        if overheat_score is None:
            overheat_score = signals.get("overheat_score")
        signals = signals["flags"]
    try:
        opportunity = max(0.0, min(100.0, float(base_score)))
    except (TypeError, ValueError):
        opportunity = 0.0
    trend = trend_confirmation_score(signals)
    try:
        heat = max(0.0, min(100.0, float(overheat_score)))
    except (TypeError, ValueError):
        heat = 0.0
    total = (
        opportunity * SCORE_WEIGHTS["opportunity"]
        + trend * SCORE_WEIGHTS["trend"]
        - heat * SCORE_OVERHEAT_WEIGHT
    )
    return max(0, min(100, int(round(total))))
