"""原型验证：市场风险评分 RiskScore + 市场宽度 Breadth 能否复刻「风险数据走势」曲线。

红线 RiskScore = 0.4 × TrendHeat + 0.35 × Volatility + 0.25 × DrawdownPressure
  方案 A/B：逐股指标 → 市场聚合（截面均值 / 市场级时序百分位）
  方案 C（示例代码口径）：直接在指数自身上计算
    TrendHeat        = 收盘价相对 60 日均线偏离度（%）的 252 日滚动百分位
    Volatility       = TR 的 14 日均值 / Close（%）的 252 日滚动百分位
    DrawdownPressure = 距 120 日高点回撤幅度的 252 日滚动百分位（方向一致：越接近高点风险越高）
黄线（对方确认口径）= 20 日累计收益跑赢上证指数的个股家数 / 有效家数 × 100
  ——「贝塔与阿尔法」实为相对大盘强弱占比，无平滑（三锚点 err=7.9，win=20 尖锐最优）

用法：
    .venv/bin/python scripts/proto_risk_score.py [--start 2026-01-01]
输出：/tmp/risk_score_proto.json（dates/risk/breadth/sh_close 全序列 + 截取序列）
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np
import pandas as pd
from sqlalchemy import text

from src.storage import DatabaseManager

ROLL_WINDOW = 250   # 滚动百分位窗口（方案A/B 逐股用）
MIN_PERIODS = 120   # 最少样本数（新股/窗口不足时不出值）
DD_M = 60           # 回撤锚点：M 日高点（方案A/B）
LOAD_START = "2024-06-01"  # 预热加载起点（滚动窗口 + MA/ATR 预热）

# ── 方案C（示例代码口径 + 三锚点 11-16/12-10/12-18 全网格优化）：指数自身计算参数 ──
TREND_WIN = 30      # 趋势均线窗口（972 组网格最优）
TH_ROLL = 60        # 趋势项滚动百分位窗口
DD_WIN = 40         # 回撤参考窗口
DD_ROLL = 20        # 回撤项滚动百分位窗口
ATR_WIN = 60        # 波动度量 ATR 周期
VOL_ROLL = 300      # 波动项滚动百分位窗口
MINP_C = 15         # 最少样本
OUTPERFORM_WIN = 20 # 黄线：跑赢指数的收益窗口（20 日尖锐最优，无平滑）


def load_data(db: DatabaseManager) -> pd.DataFrame:
    with db.get_session() as s:
        conn = s.connection()
        df = pd.read_sql(
            text("SELECT code, date, high, low, close FROM stock_daily WHERE date >= :d ORDER BY code, date"),
            conn,
            params={"d": LOAD_START},
        )
        # 复权因子（缺回落 1.0）：前复权口径计算均线/ATR，规避除权跳变
        try:
            adj = pd.read_sql(
                text("SELECT code, trade_date, adj_factor FROM stock_adj_factor WHERE trade_date >= :d"),
                conn,
                params={"d": LOAD_START},
            )
        except Exception:
            adj = pd.DataFrame(columns=["code", "trade_date", "adj_factor"])
        s.commit()
    if not adj.empty:
        adj = adj.rename(columns={"trade_date": "date"})
        df = df.merge(adj, on=["code", "date"], how="left")
    else:
        df["adj_factor"] = np.nan
    df["adj_factor"] = df["adj_factor"].fillna(1.0)
    for c in ("high", "low", "close"):
        df[c] = df[c] * df["adj_factor"]
    return df


def compute(df: pd.DataFrame) -> pd.DataFrame:
    g = df.groupby("code", sort=False)

    # 均线偏离 / ATR / 回撤（逐股）
    df["ma20"] = g["close"].transform(lambda s: s.rolling(20, min_periods=15).mean())
    df["bias20"] = df["close"] / df["ma20"] - 1

    prev_close = g["close"].shift(1)
    tr = pd.concat(
        [
            df["high"] - df["low"],
            (df["high"] - prev_close).abs(),
            (df["low"] - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    df["atr14"] = tr.groupby(df["code"], sort=False).transform(lambda s: s.rolling(14, min_periods=10).mean())
    df["vol_ratio"] = df["atr14"] / df["close"]

    hh = g["high"].transform(lambda s: s.rolling(DD_M, min_periods=30).max())
    df["dd"] = df["close"] / hh - 1  # ≤ 0，越深越接近 -1

    # 250 日滚动百分位（含当日，逐股）
    def _roll_pct(col: str) -> pd.Series:
        return (
            df.groupby("code", sort=False)[col]
            .transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=MIN_PERIODS).rank(pct=True))
            * 100
        )

    df["trend_heat"] = _roll_pct("bias20")
    df["vol_p"] = _roll_pct("vol_ratio")
    df["dd_pressure"] = 100 - _roll_pct("dd")  # 反向：回撤越深百分位越高

    # 逐日市场聚合：成分均值 + 宽度
    ok = df[["date", "trend_heat", "vol_p", "dd_pressure", "bias20", "ma20", "close"]].dropna(
        subset=["trend_heat", "vol_p", "dd_pressure"]
    )
    agg = ok.groupby("date").agg(
        trend_heat=("trend_heat", "mean"),
        vol_p=("vol_p", "mean"),
        dd_pressure=("dd_pressure", "mean"),
        stock_n=("close", "size"),
        above_n=("bias20", lambda s: (s > 0).sum()),
    )
    agg["risk_score"] = 0.4 * agg["trend_heat"] + 0.35 * agg["vol_p"] + 0.25 * agg["dd_pressure"]
    # 方案 B：先合成市场级原始指标（截面中位数），再做市场级时序百分位——波动远大于方案 A
    lvl = df.groupby("date").agg(
        m_bias=("bias20", "median"),
        m_vol=("vol_ratio", "median"),
        m_dd=("dd", "median"),
    )
    w = ROLL_WINDOW
    mp = MIN_PERIODS
    lvl["b_p"] = lvl["m_bias"].rolling(w, min_periods=mp).rank(pct=True) * 100
    lvl["v_p"] = lvl["m_vol"].rolling(w, min_periods=mp).rank(pct=True) * 100
    lvl["d_p"] = 100 - lvl["m_dd"].rolling(w, min_periods=mp).rank(pct=True) * 100  # 反向
    lvl["risk_score_b"] = 0.4 * lvl["b_p"] + 0.35 * lvl["v_p"] + 0.25 * lvl["d_p"]
    agg = agg.merge(lvl[["risk_score_b"]], on="date", how="left")
    # 剔除数据覆盖不全的脏日子（如回填残留只落到个位数股票）
    agg = agg[agg["stock_n"] >= 1000]
    return agg.reset_index()


def calc_outperform_ratio(df: pd.DataFrame, idx_close: pd.Series) -> pd.Series:
    """黄线（对方确认口径）：20 日累计收益跑赢上证指数的个股家数占比（%）。

    df 需含 code/date/close（复权后）；idx_close 为按日期升序的指数收盘序列（index=date 字符串）。
    """
    g = df.groupby("code", sort=False)
    sr = g["close"].transform(lambda s: s.pct_change(OUTPERFORM_WIN)) * 100
    m = pd.DataFrame({"date": df["date"], "stock_r": sr}).dropna(subset=["stock_r"])
    idx_win = (idx_close / idx_close.shift(OUTPERFORM_WIN) - 1) * 100
    m["idx_r"] = m["date"].map(idx_win)
    m = m.dropna(subset=["idx_r"])
    ratio = m.groupby("date").apply(lambda x: (x["stock_r"] > x["idx_r"]).mean() * 100, include_groups=False)
    n_cnt = m.groupby("date").size()
    return ratio[n_cnt >= 1000]


def ensure_index_history(db: DatabaseManager, ts_code: str = "000001.SH") -> None:
    """确保 index_daily 有足够的指数历史（252 日窗口预热），不足则从 Tushare 回补。"""
    from src.storage import IndexDaily
    from sqlalchemy import func

    with db.get_session() as s:
        cnt = s.query(func.count()).filter(IndexDaily.ts_code == ts_code).scalar()
        mind = s.query(func.min(IndexDaily.trade_date)).filter(IndexDaily.ts_code == ts_code).scalar()
        s.commit()
    need = LOAD_START.replace("-", "")
    if cnt and mind and mind <= need:
        print(f"index_daily {ts_code} 已有 {cnt} 行（{mind} 起），无需回补")
        return

    print(f"index_daily {ts_code} 仅 {cnt} 行（{mind} 起），从 Tushare 回补 {LOAD_START} 起…")
    from dotenv import load_dotenv
    load_dotenv()
    from data_provider.tushare_fetcher import TushareFetcher

    fetcher = TushareFetcher.get_instance()
    if fetcher._api is None:
        raise RuntimeError("Tushare API 未初始化，请检查 TUSHARE_TOKEN")
    fetcher._check_rate_limit()
    raw = fetcher._api.index_daily(ts_code=ts_code, start_date=need,
                                   end_date=pd.Timestamp.today().strftime("%Y%m%d"))
    if raw is None or raw.empty:
        raise RuntimeError("Tushare index_daily 未返回数据")
    rows = []
    for _, r in raw.iterrows():
        def _f(v):
            return float(v) if v == v else None
        rows.append({
            "ts_code": ts_code, "trade_date": str(r["trade_date"]),
            "open": _f(r["open"]), "high": _f(r["high"]), "low": _f(r["low"]),
            "close": _f(r["close"]), "pre_close": _f(r["pre_close"]),
            "pct_chg": _f(r["pct_chg"]), "vol": _f(r["vol"]), "amount": _f(r["amount"]),
        })
    with db.get_session() as s:
        conn = s.connection()
        from sqlalchemy import text as _text
        stmt = _text(
            "INSERT INTO index_daily (ts_code, trade_date, open, high, low, close, pre_close, pct_chg, vol, amount, created_at, updated_at) "
            "VALUES (:ts_code, :trade_date, :open, :high, :low, :close, :pre_close, :pct_chg, :vol, :amount, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) "
            "ON CONFLICT(ts_code, trade_date) DO UPDATE SET "
            "open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close, "
            "pre_close=excluded.pre_close, pct_chg=excluded.pct_chg, vol=excluded.vol, amount=excluded.amount, "
            "updated_at=CURRENT_TIMESTAMP"
        )
        for row in rows:
            conn.execute(stmt, row)
        s.commit()
    print(f"回补完成：{len(rows)} 行 UPSERT 到 index_daily")


def load_sh_index(db: DatabaseManager) -> pd.DataFrame:
    with db.get_session() as s:
        conn = s.connection()
        rows = conn.execute(
            text("SELECT trade_date, high, low, close FROM index_daily WHERE ts_code='000001.SH' ORDER BY trade_date")
        ).fetchall()
        s.commit()
    df = pd.DataFrame(rows, columns=["date", "sh_high", "sh_low", "sh_close"])
    d = df["date"].astype(str)
    df["date"] = d.str.slice(0, 4) + "-" + d.str.slice(4, 6) + "-" + d.str.slice(6, 8)
    return df


def calc_index_risk(idx: pd.DataFrame) -> pd.Series:
    """方案C：直接在指数自身上计算风险评分（示例代码口径 + 校准）。

    idx 需含 sh_high / sh_low / sh_close 列，按日期升序。
    分项独立百分位窗口：趋势 60 / 波动 252 / 回撤 30（高位横盘形态校准）。
    """
    close = idx["sh_close"]

    # (a) 趋势过热：偏离 20 日均线的程度（%）
    ma = close.rolling(TREND_WIN).mean()
    trend_heat = (close - ma) / ma * 100

    # (b) 波动放大：ATR(50)/Close（%）——长周期 ATR 降温慢，冲高后维持高位
    prev = close.shift(1)
    tr = pd.concat(
        [idx["sh_high"] - idx["sh_low"], (idx["sh_high"] - prev).abs(), (idx["sh_low"] - prev).abs()],
        axis=1,
    ).max(axis=1)
    volatility = tr.rolling(ATR_WIN, min_periods=ATR_WIN // 2).mean() / close * 100

    # (c) 回撤压力：距 60 日高点的距离（%），方向一致——越接近高点风险越高
    rolling_high = close.rolling(DD_WIN).max()
    drawdown = (close - rolling_high) / rolling_high * 100  # 负值

    th_n = trend_heat.rolling(TH_ROLL, min_periods=TH_ROLL // 2).rank(pct=True) * 100
    vo_n = volatility.rolling(VOL_ROLL, min_periods=VOL_ROLL // 2).rank(pct=True) * 100
    dd_n = drawdown.rolling(DD_ROLL, min_periods=max(DD_ROLL // 2, MINP_C)).rank(pct=True) * 100

    return 0.40 * th_n + 0.35 * vo_n + 0.25 * dd_n


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2026-01-01", help="展示序列起点（默认 2026-01-01，与参考图对齐）")
    args = ap.parse_args()

    db = DatabaseManager()
    print("加载数据…")
    df = load_data(db)
    print(f"stock_daily {len(df)} 行, {df['code'].nunique()} 只, {df['date'].min()} ~ {df['date'].max()}")
    print("计算逐股指标与滚动百分位…")
    agg = compute(df)
    print("加载上证指数…")
    ensure_index_history(db)
    sh = load_sh_index(db)
    out = agg.merge(sh, on="date", how="left")
    print("计算方案C（指数自身口径）…")
    out["risk_score_c"] = calc_index_risk(out)
    print("计算黄线（20日跑赢指数占比）…")
    ratio = calc_outperform_ratio(df, sh.set_index("date")["sh_close"])
    out["breadth"] = out["date"].map(ratio)

    full = {
        "dates": out["date"].tolist(),
        "risk": [round(v, 2) if v == v else None for v in out["risk_score"]],
        "risk_b": [round(v, 2) if v == v else None for v in out["risk_score_b"]],
        "risk_c": [round(v, 2) if v == v else None for v in out["risk_score_c"]],
        "breadth": [round(v, 2) if v == v else None for v in out["breadth"]],
        "sh_close": [round(v, 2) if v == v else None for v in out["sh_close"]],
    }
    view = out[out["date"] >= args.start]
    slice_ = {
        "dates": view["date"].tolist(),
        "risk": [round(v, 2) if v == v else None for v in view["risk_score"]],
        "risk_b": [round(v, 2) if v == v else None for v in view["risk_score_b"]],
        "risk_c": [round(v, 2) if v == v else None for v in view["risk_score_c"]],
        "breadth": [round(v, 2) if v == v else None for v in view["breadth"]],
        "sh_close": [round(v, 2) if v == v else None for v in view["sh_close"]],
    }
    payload = {"full": full, "view": slice_, "meta": {
        "roll_window": ROLL_WINDOW, "dd_m": DD_M, "load_start": LOAD_START,
        "trend_win": TREND_WIN, "dd_win": DD_WIN,
        "th_roll": TH_ROLL, "atr_win": ATR_WIN, "vol_roll": VOL_ROLL, "dd_roll": DD_ROLL,
        "outperform_win": OUTPERFORM_WIN,
    }}
    with open("/tmp/risk_score_proto.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)

    v = view.dropna(subset=["risk_score"])
    print(f"\n展示区间 {args.start} ~ {out['date'].max()}  共 {len(view)} 个交易日")
    print(f"方案A RiskScore  min={v['risk_score'].min():.1f} max={v['risk_score'].max():.1f} mean={v['risk_score'].mean():.1f}")
    vb = view.dropna(subset=["risk_score_b"])
    print(f"方案B RiskScore  min={vb['risk_score_b'].min():.1f} max={vb['risk_score_b'].max():.1f} mean={vb['risk_score_b'].mean():.1f}")
    vc = view.dropna(subset=["risk_score_c"])
    print(f"方案C RiskScore  min={vc['risk_score_c'].min():.1f} max={vc['risk_score_c'].max():.1f} mean={vc['risk_score_c'].mean():.1f}")
    print(f"Breadth    min={view['breadth'].min():.1f} max={view['breadth'].max():.1f} mean={view['breadth'].mean():.1f}")
    print("最近 5 日:")
    print(v.tail(5)[["date", "risk_score_c", "breadth", "sh_close"]].to_string(index=False))
    print("\n输出: /tmp/risk_score_proto.json")


if __name__ == "__main__":
    main()
