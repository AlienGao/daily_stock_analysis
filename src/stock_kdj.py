"""个股级 KDJ 多信号评分（方案 B，口径与机会风险/行业评分同语言）。

信号（全部来自 stock_daily OHLC，无新增数据依赖，逐日持久化到 stock_kdj_daily）：
- KDJ(9,3,3)：k/d/j；over = K>75 且 D>75（超买），under = K<15 且 D<15（超卖）
- bias20：(C-MA20)/MA20*100，短线乖离
- dist_high60：(C-60日最高)/60日最高*100（≤0，越接近 0 越贴近阶段高点）
- dist_low60：(C-60日最低)/60日最低*100（≥0，越小越贴近阶段低点）
- up_streak / down_streak：连续上涨/下跌天数（平盘清零）

评分（近 250 交易日 = 个股自身历史分位，与全市场面板「近1年分位」同义）：
- 风险分位 = mean( pct(k), pct(bias20), pct(dist_high60), pct(up_streak) )
- 机会分位 = mean( 100-pct(k), 100-pct(dist_low60), pct(down_streak) )
- score = 50 + (机会分位 - 风险分位) / 2，clip 0-100
- market_state：风险分位 ≥80 偏热 / ≤20 偏冷 / 其余中性；rating 阈值同面板
- 最终页面评分 = 本模块基础分占 20% + src.technical_score 的 MACD/RSI/OBV/MA 条件按 25%/25%/15%/15% 加权

说明：单股 KDJ 存在钝化（强势股长期超买不跌），因此风险/机会侧混入
乖离、阶段高低点距离、连涨跌等多个独立信号，避免单一 KDJ 误导。

代码口径：stock_kdj_daily 仅存 A 股 6 位主格式（GLOB 6 位数字，排除港股、
上证指数 000001.SH 与 .SZ/.SH 后缀重复个股）。港股 KDJ 不落此表，按
hk_stock_daily 日线在港股链路独立计算。
"""
import math

import numpy as np
import pandas as pd
from sqlalchemy import bindparam, text

_PCT_WINDOW = 250  # 分位窗口（交易日）
_PCT_MIN = 60  # 分位最少样本（不足不评分）


def a_share_code_filter(alias: str = "") -> str:
    """stock_kdj_daily / stock_daily 的 A 股主格式过滤条件（仅 6 位数字代码）。"""
    col = f"{alias}.code" if alias else "code"
    return f"{col} GLOB '[0-9][0-9][0-9][0-9][0-9][0-9]'"


def is_a_share_code(code: object) -> bool:
    """是否为 A 股主格式代码（6 位数字，排除 HK 前缀、后缀代码与指数）。"""
    value = str(code or "").strip()
    return len(value) == 6 and value.isdigit()


_STOCK_FILTER = a_share_code_filter()

_KDJ_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS stock_kdj_daily(
    code TEXT NOT NULL, date TEXT NOT NULL, close REAL,
    k REAL, d REAL, j REAL, over INTEGER, under INTEGER,
    bias20 REAL, dist_high60 REAL, dist_low60 REAL,
    up_streak INTEGER, down_streak INTEGER,
    PRIMARY KEY (code, date)
)
"""

_COLS = ["code", "date", "close", "k", "d", "j", "over", "under",
         "bias20", "dist_high60", "dist_low60", "up_streak", "down_streak"]


_KDJ_DATE_INDEX_DDL = "CREATE INDEX IF NOT EXISTS ix_stock_kdj_daily_date ON stock_kdj_daily(date)"


def ensure_stock_kdj_table(connection) -> None:
    connection.execute(text(_KDJ_TABLE_DDL))
    connection.execute(text(_KDJ_DATE_INDEX_DDL))


def compute_stock_kdj_signals(
    connection, win_start: str, end_date: str, codes: list[str] | None = None
) -> pd.DataFrame:
    """计算 [win_start, end_date] 全市场个股逐日信号，返回 _COLS 列的 DataFrame。

    win_start 应比目标统计起点前推 ≥130 自然日（KDJ ewm 收敛预热 + 60 日窗口）。
    codes 非空时只计算指定个股（6 位裸代码）。
    仅返回 k 有效的行（≥9 个交易日历史）；OHLC 非正价的脏数据行会被跳过。
    """
    params = {"ws": win_start, "we": end_date}
    stmt = text(f"""
        SELECT code, date, close, high, low FROM stock_daily
        WHERE {_STOCK_FILTER} AND date >= :ws AND date <= :we
          AND close > 0 AND high > 0 AND low > 0
        ORDER BY code, date
    """)
    if codes:
        clean_codes = sorted({str(c).strip() for c in codes if str(c).strip()})
        if not clean_codes:
            return pd.DataFrame(columns=_COLS)
        stmt = text(f"""
            SELECT code, date, close, high, low FROM stock_daily
            WHERE {_STOCK_FILTER} AND date >= :ws AND date <= :we
              AND close > 0 AND high > 0 AND low > 0
              AND code IN :codes
            ORDER BY code, date
        """).bindparams(bindparam("codes", expanding=True))
        params["codes"] = clean_codes
    df = pd.read_sql(stmt, connection, params=params, parse_dates=["date"])
    return compute_stock_kdj_signals_from_frame(df)


def compute_stock_kdj_signals_from_frame(df: pd.DataFrame) -> pd.DataFrame:
    """从含 code/date/close/high/low 的日线 DataFrame 计算逐日信号。

    调用方需保证 OHLC 为正价、同一标的按日期升序。返回 _COLS 列，
    仅保留 k 有效的行（≥9 个交易日历史）。
    """
    if df is None or df.empty:
        return pd.DataFrame(columns=_COLS)

    df = df.reset_index(drop=True)
    g = df.groupby("code", sort=False)
    low9 = g["low"].transform(lambda x: x.rolling(9, min_periods=9).min())
    high9 = g["high"].transform(lambda x: x.rolling(9, min_periods=9).max())
    rng = (high9 - low9).replace(0, np.nan)
    rsv = ((df["close"] - low9) / rng * 100).astype("float64")
    k = rsv.groupby(df["code"], sort=False).transform(lambda x: x.ewm(alpha=1 / 3, adjust=False).mean())
    d = k.groupby(df["code"], sort=False).transform(lambda x: x.ewm(alpha=1 / 3, adjust=False).mean())

    ma20 = g["close"].transform(lambda x: x.rolling(20, min_periods=20).mean()).replace(0, np.nan)
    hh60 = g["high"].transform(lambda x: x.rolling(60, min_periods=60).max()).replace(0, np.nan)
    ll60 = g["low"].transform(lambda x: x.rolling(60, min_periods=60).min()).replace(0, np.nan)

    # 连涨/连跌天数（平盘清零；分组块内连续计数）
    prev_close = g["close"].transform(lambda x: x.shift(1))
    direction = np.sign(df["close"] - prev_close).fillna(0)
    blk = (direction != direction.groupby(df["code"]).shift(1)).groupby(df["code"]).cumsum()
    run = df.groupby([df["code"], blk]).cumcount() + 1

    out = pd.DataFrame({
        "code": df["code"],
        "date": df["date"],
        "close": df["close"],
        "k": k,
        "d": d,
        "j": 3 * k - 2 * d,
        "over": ((k > 75) & (d > 75)).astype("int8"),
        "under": ((k < 15) & (d < 15)).astype("int8"),
        "bias20": (df["close"] - ma20) / ma20 * 100,
        "dist_high60": (df["close"] - hh60) / hh60 * 100,
        "dist_low60": (df["close"] - ll60) / ll60 * 100,
        "up_streak": np.where(direction > 0, run, 0),
        "down_streak": np.where(direction < 0, run, 0),
    })
    out = out[out["k"].notna()].reset_index(drop=True)
    return out


def write_stock_kdj_rows(connection, df: pd.DataFrame) -> int:
    """批量写入 stock_kdj_daily（仅 A 股，INSERT OR REPLACE，executemany 分块）。"""
    ensure_stock_kdj_table(connection)
    if df.empty:
        return 0
    out = df.copy()
    out = out[out["code"].map(is_a_share_code)].reset_index(drop=True)
    if out.empty:
        return 0
    out = out.replace([np.inf, -np.inf], np.nan)
    out["date"] = out["date"].dt.strftime("%Y-%m-%d") if hasattr(out["date"].iloc[0], "strftime") else out["date"]
    out["over"] = out["over"].astype("int64")
    out["under"] = out["under"].astype("int64")
    out["up_streak"] = out["up_streak"].astype("int64")
    out["down_streak"] = out["down_streak"].astype("int64")
    sql = text(f"""
        INSERT OR REPLACE INTO stock_kdj_daily ({','.join(_COLS)})
        VALUES ({','.join('?' for _ in _COLS)})
    """)
    ins = 0
    chunk = 20000
    int_idx = [i for i, c in enumerate(_COLS) if c in ("over", "under", "up_streak", "down_streak")]
    data = out[_COLS].itertuples(index=False, name=None)
    buf: list[tuple] = []
    for t in data:
        vals = list(t)
        for i, v in enumerate(vals):
            if isinstance(v, float) and not math.isfinite(v):
                vals[i] = None  # NaN / Inf → NULL
            elif isinstance(v, (bool,)):
                vals[i] = int(v)
            elif hasattr(v, "item"):  # np.int64/np.float64 → python 原生类型
                vals[i] = v.item()
            elif int_idx and i in int_idx and v is not None:
                vals[i] = int(v)
        buf.append(tuple(vals))
        if len(buf) >= chunk:
            connection.exec_driver_sql(sql.text, buf)
            ins += len(buf)
            buf = []
    if buf:
        connection.exec_driver_sql(sql.text, buf)
        ins += len(buf)
    return ins


def add_pctiles_and_score(df: pd.DataFrame, window: int = _PCT_WINDOW) -> pd.DataFrame:
    """对单只个股按日期排序的信号 DataFrame 计算滚动分位与评分（就地追加列）。

    pct 用 pandas rolling.rank(pct=True)（近 window 交易日窗口内自身分位 0-100）。
    """
    need = {"k", "bias20", "dist_high60", "up_streak", "dist_low60", "down_streak"} - set(df.columns)
    if need:
        raise ValueError(f"缺少信号列: {need}")
    idx_df = df.sort_values("date").reset_index(drop=True)
    w = min(window, max(_PCT_MIN, len(idx_df)))

    def _pct(col: str) -> pd.Series:
        return idx_df[col].rolling(w, min_periods=_PCT_MIN).rank(pct=True) * 100

    k_pct = _pct("k")
    bias_pct = _pct("bias20")
    dhigh_pct = _pct("dist_high60")
    up_pct = _pct("up_streak")
    dlow_pct = _pct("dist_low60")
    dstreak_pct = _pct("down_streak")

    risk = (k_pct + bias_pct + dhigh_pct + up_pct) / 4
    opp = ((100 - k_pct) + (100 - dlow_pct) + dstreak_pct) / 3
    score = (50 + (opp - risk) / 2).clip(0, 100)

    idx_df["risk_pct"] = risk.round(1)
    idx_df["opp_pct"] = opp.round(1)
    idx_df["score"] = score.round(0)
    return idx_df


def latest_day_pctiles(hist: pd.DataFrame, window: int = _PCT_WINDOW) -> dict | None:
    """给定个股近 window+ 交易日信号行（按日期升序），算最新日的分位与评分。

    hist 只含该股：用「最新值在窗口内的 rank」实现，避免整段 rolling。
    """
    if hist.empty:
        return None
    tail = hist.tail(window)
    last = tail.iloc[-1]

    def _pct(col: str) -> float | None:
        v = last[col]
        if v is None or v != v:
            return None
        vals = tail[col].dropna()
        if len(vals) < _PCT_MIN:
            return None
        lo = int((vals < v).sum())
        hi = int((vals <= v).sum())
        return round((lo + hi) / 2 / len(vals) * 100, 1)

    k_pct = _pct("k")
    bias_pct = _pct("bias20")
    dhigh_pct = _pct("dist_high60")
    up_pct = _pct("up_streak")
    dlow_pct = _pct("dist_low60")
    dstreak_pct = _pct("down_streak")
    parts_r = [p for p in (k_pct, bias_pct, dhigh_pct, up_pct) if p is not None]
    parts_o = [p for p in ((100 - k_pct) if k_pct is not None else None,
                           (100 - dlow_pct) if dlow_pct is not None else None,
                           dstreak_pct) if p is not None]
    if not parts_r or not parts_o:
        return None
    risk = round(sum(parts_r) / len(parts_r), 1)
    opp = round(sum(parts_o) / len(parts_o), 1)
    score = int(max(0, min(100, round(50 + (opp - risk) / 2))))
    return {"risk_pct": risk, "opp_pct": opp, "score": score,
            "k_pct": k_pct, "bias_pct": bias_pct, "dhigh_pct": dhigh_pct,
            "up_pct": up_pct, "dlow_pct": dlow_pct, "dstreak_pct": dstreak_pct}


def rating_of(score: int) -> str:
    if score >= 70:
        return "积极参与"
    if score >= 50:
        return "逢低布局"
    if score >= 30:
        return "观望"
    return "谨慎防御"


def market_state_of(risk_pct: float | None) -> str:
    if risk_pct is None:
        return "中性"
    if risk_pct >= 80:
        return "偏热"
    if risk_pct <= 20:
        return "偏冷"
    return "中性"


# ── A 股推荐快照（stock_kdj_recommend_daily）──────────────────────────────
# 每个基准日只存第一次生成的 A 股推荐列表（INSERT OR IGNORE 冻结），
# 历史回看直接读快照，保证"当时推荐了什么"不被后续重算改写
# （股票名称/ST 状态以推荐当日解析结果为准）。

_RECOMMEND_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS stock_kdj_recommend_daily(
    trade_date TEXT NOT NULL,
    code TEXT NOT NULL,
    name TEXT,
    industry TEXT,
    score INTEGER NOT NULL,
    rating TEXT,
    risk_pct REAL,
    opp_pct REAL,
    risk_chg REAL,
    opp_chg REAL,
    close_rec REAL,
    trend_score INTEGER,
    opportunity_score INTEGER,
    overheat_score INTEGER,
    rule_version INTEGER,
    created_at TEXT,
    PRIMARY KEY (trade_date, code)
)
"""

_RECOMMEND_COLS = ["trade_date", "code", "name", "industry", "score", "rating",
                   "risk_pct", "opp_pct", "risk_chg", "opp_chg", "close_rec",
                   "trend_score", "opportunity_score", "overheat_score"]


def ensure_recommend_table(connection) -> None:
    connection.execute(text(_RECOMMEND_TABLE_DDL))
    from sqlalchemy import inspect

    existing = {col["name"] for col in inspect(connection).get_columns("stock_kdj_recommend_daily")}
    for col in ("trend_score", "opportunity_score", "overheat_score", "rule_version"):
        if col not in existing:
            connection.execute(text(
                f"ALTER TABLE stock_kdj_recommend_daily ADD COLUMN {col} INTEGER"
            ))


def save_recommend_snapshot(
    connection, trade_date: str, items: list[dict], rule_version: int = 2
) -> int:
    """写入某基准日的推荐快照（INSERT OR IGNORE，已有快照的日期不会被覆盖）。

    items 为字典列表，键对应 _RECOMMEND_COLS 去掉 trade_date。
    返回实际新写入行数（0 = 该日快照已存在，保持冻结）。
    """
    ensure_recommend_table(connection)
    items = [it for it in items if is_a_share_code(it.get("code"))]
    if not items:
        return 0
    from datetime import datetime as _dt
    now = _dt.now().strftime("%Y-%m-%d %H:%M:%S")
    sql = text(f"""
        INSERT OR IGNORE INTO stock_kdj_recommend_daily
            ({','.join(_RECOMMEND_COLS)}, rule_version, created_at)
        VALUES ({','.join('?' for _ in _RECOMMEND_COLS)}, ?, ?)
    """)
    buf = []
    for it in items:
        # trade_date 来自函数参数（item 字典不含该键），其余列按 _RECOMMEND_COLS[1:] 取
        vals = [trade_date] + [it.get(c) for c in _RECOMMEND_COLS[1:]]
        if vals[4] is not None:  # score → int
            vals[4] = int(vals[4])
        buf.append(tuple(vals) + (int(rule_version), now))
    connection.exec_driver_sql(sql.text, buf)
    return len(buf)


def load_recommend_snapshot(connection, trade_date: str) -> list[dict]:
    """读取某基准日的 A 股推荐快照（按评分降序）。无快照返回空列表。"""
    ensure_recommend_table(connection)
    rows = connection.execute(text(
        "SELECT code, name, industry, score, rating, risk_pct, opp_pct, "
        "risk_chg, opp_chg, close_rec, trend_score, opportunity_score, overheat_score, "
        "rule_version "
        "FROM stock_kdj_recommend_daily "
        "WHERE trade_date = :d AND code GLOB '[0-9][0-9][0-9][0-9][0-9][0-9]' "
        "ORDER BY score DESC, code"
    ), {"d": trade_date}).fetchall()
    keys = ["code", "name", "industry", "score", "rating",
            "risk_pct", "opp_pct", "risk_chg", "opp_chg", "close_rec",
            "trend_score", "opportunity_score", "overheat_score", "rule_version"]
    return [dict(zip(keys, r)) for r in rows]
