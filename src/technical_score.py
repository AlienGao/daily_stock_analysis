# -*- coding: utf-8 -*-
"""技术评分：KDJ 多信号评分与四项趋势确认按权重合成。

指标口径复用资金看板指标信号（MACD 12/26/9、OBV 与 20 日均线、RSI(14)、MA5/MA20）：
- MACD：DIF、DEA 均 > 0
- OBV：OBV > OBV 的 20 日均线
- RSI：RSI(14) > 50
- MA：MA5 > MA20

权重：MACD 25%、RSI(14) 25%、KDJ 20%、OBV 15%、MA 15%。
MACD/RSI/OBV/MA 满足记 100 分、不满足或数据不足记 0 分，KDJ 取其 0-100 分，
加权结果四舍五入并限制在 0-100。
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import numpy as np
import pandas as pd

from src.utils.rsi import wilder_rsi

SCORE_INDICATOR_KEYS: tuple[str, ...] = ("macd", "obv", "rsi", "ma")
# 技术评分权重：MACD 25% + RSI 25% + KDJ 20% + OBV 15% + MA 15%
# 通过的条件按 100 分计入，未通过或数据不足按 0 分计入。
SCORE_WEIGHTS: dict[str, float] = {
    "macd": 0.25,
    "rsi": 0.25,
    "kdj": 0.20,
    "obv": 0.15,
    "ma": 0.15,
}
SCORE_MIN_BARS = 20
_SCORE_MACD_BARS = 26


def _empty_flags(has_date: bool) -> pd.DataFrame:
    data: dict[str, Any] = {}
    if has_date:
        data["date"] = []
    for key in SCORE_INDICATOR_KEYS:
        data[key] = []
    return pd.DataFrame(data)


def compute_indicator_flags(df: pd.DataFrame | None) -> pd.DataFrame:
    """计算单只标的逐日技术确认布尔信号。

    仅需 close（必需）与 volume（OBV 用），存在 date 列时按日期升序并原样返回。
    返回列为 date（如有）+ macd/obv/rsi/ma，值均为 bool；数据不足时对应项为 False。
    与 ``compute_etf_flow_indicator_signals`` 使用同一指标口径。
    """
    has_date = bool(df is not None and "date" in getattr(df, "columns", []))
    if df is None or df.empty or "close" not in df.columns:
        return _empty_flags(has_date)

    work = df.copy()
    if "date" in work.columns:
        work = work.sort_values("date").reset_index(drop=True)
    close = pd.to_numeric(work["close"], errors="coerce")
    close_arr = close.to_numpy(dtype=float)
    valid = np.isfinite(close_arr) & (close_arr > 0)
    work = work.loc[valid].reset_index(drop=True)
    if work.empty:
        return _empty_flags(has_date)
    n = len(work)
    if has_date:
        dates = work["date"]
    if n < SCORE_MIN_BARS:
        out = pd.DataFrame({key: np.zeros(n, dtype=bool) for key in SCORE_INDICATOR_KEYS})
        if has_date:
            out.insert(0, "date", dates.to_numpy())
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

    out = pd.DataFrame({
        "macd": macd_ok,
        "obv": obv_ok,
        "rsi": rsi_ok,
        "ma": ma_ok,
    })
    if has_date:
        out.insert(0, "date", dates.to_numpy())
    return out


def latest_indicator_flags(df: pd.DataFrame | None) -> dict[str, bool]:
    """返回单只标的最新一行的技术确认布尔信号。"""
    flags = compute_indicator_flags(df)
    if flags.empty:
        return {key: False for key in SCORE_INDICATOR_KEYS}
    last = flags.iloc[-1]
    return {key: bool(last[key]) for key in SCORE_INDICATOR_KEYS}


def latest_indicator_flags_batch(
    df: pd.DataFrame | None,
    *,
    code_col: str = "code",
    rsi_exact_margin: float = 0.01,
) -> dict[str, dict[str, bool]]:
    """批量计算每只标的最新一行技术确认信号（向量化，供全市场评分使用）。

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
    return {
        str(row[code_col]): {key: bool(row[key]) for key in SCORE_INDICATOR_KEYS}
        for _, row in latest.iterrows()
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


def weighted_technical_score(
    base_score: Any,
    signals: Mapping[str, Any] | pd.Series | Any | None,
) -> int:
    """按权重合成 KDJ 基础分与四项技术条件，返回 0-100 的整数评分。

    ``signals`` 可为：
    - ``{"macd": {"passed": True}}`` 形式的原始信号字典
    - ``{"macd": True}`` 形式的最新布尔信号
    - pandas Series / namedtuple 行
    - None（四项条件均按 0 分计，仅保留 KDJ 的 20% 权重）
    """
    try:
        kdj = max(0.0, min(100.0, float(base_score)))
    except (TypeError, ValueError):
        kdj = 0.0
    total = kdj * SCORE_WEIGHTS["kdj"]
    for key in SCORE_INDICATOR_KEYS:
        value = None
        if signals is not None:
            try:
                value = signals.get(key) if hasattr(signals, "get") else getattr(signals, key, None)
            except Exception:  # noqa: BLE001
                value = None
        if _passed(value):
            total += SCORE_WEIGHTS[key] * 100.0
    return max(0, min(100, int(round(total))))
