"""KDJ 全市场超买/超卖占比计算（供回填脚本与 API 端点共用）。

口径（复刻参考工具，已与 2026-12-18 实测对齐）：
- KDJ(9,3,3)：RSV=(C-L9)/(H9-L9)*100（区间高低相等时 RSV 沿用 50），
  K=(2K'+RSV)/3, D=(2D'+K)/3，等价于 ewm(alpha=1/3, adjust=False)
- 超买 = K>75 且 D>75；超卖 = K<15 且 D<15
- 占比分母 = 当日 K/D/RSV 均有效的个股数（≥9 个交易日数据）
- 排除港股（HK 前缀与 .HK 后缀两种格式）
"""
import pandas as pd
from sqlalchemy import text

_KDJ_FILTER = "code NOT LIKE 'HK%' AND code NOT LIKE '%.HK'"


def compute_kdj_breadth(connection, win_start: str, end_date: str, codes: set[str] | None = None) -> pd.DataFrame:
    """计算 [win_start, end_date] 内每日超买/超卖占比，返回按日期索引的 DataFrame。

    win_start 应比目标统计起点前推 ≥130 自然日（KDJ ewm 收敛预热）。
    codes 非空时仅统计给定个股（行业级 KDJ 评分用，如 ths_industry_map 的 6 位代码）。
    """
    sql = f"""
        SELECT code, date, close, high, low FROM stock_daily
        WHERE {_KDJ_FILTER} AND date >= :ws AND date <= :we
    """
    params: dict = {"ws": win_start, "we": end_date}
    if codes:
        code_list = sorted(codes)
        chunks = []
        for i in range(0, len(code_list), 500):
            chunk = code_list[i:i + 500]
            chunks.append("code IN (" + ",".join(f"'{c}'" for c in chunk) + ")")
        sql += " AND (" + " OR ".join(chunks) + ")"
    sql += " ORDER BY code, date"
    df = pd.read_sql(text(sql), connection, params=params, parse_dates=["date"])
    if df.empty:
        return pd.DataFrame(columns=["stock_n", "over_n", "under_n", "over_pct", "under_pct"])

    g = df.groupby("code", sort=False)
    low9 = g["low"].transform(lambda x: x.rolling(9, min_periods=9).min())
    high9 = g["high"].transform(lambda x: x.rolling(9, min_periods=9).max())
    rng = (high9 - low9).replace(0, pd.NA)
    rsv = ((df["close"] - low9) / rng * 100).astype("float64")
    k = rsv.groupby(df["code"], sort=False).transform(lambda x: x.ewm(alpha=1 / 3, adjust=False).mean())
    d = k.groupby(df["code"], sort=False).transform(lambda x: x.ewm(alpha=1 / 3, adjust=False).mean())

    df["over"] = ((k > 75) & (d > 75)).astype("int8")
    df["under"] = ((k < 15) & (d < 15)).astype("int8")
    df["valid"] = (k.notna() & d.notna() & rsv.notna()).astype("int8")

    agg = (
        df[df["valid"] == 1]
        .groupby("date")
        .agg(stock_n=("valid", "sum"), over_n=("over", "sum"), under_n=("under", "sum"))
    )
    agg["over_pct"] = agg["over_n"] / agg["stock_n"] * 100
    agg["under_pct"] = agg["under_n"] / agg["stock_n"] * 100
    return agg


def write_kdj_rows(connection, agg: pd.DataFrame, only_dates: set[str] | None = None) -> int:
    """写入 market_kdj_daily（INSERT OR REPLACE），可仅写 only_dates 内的日期。"""
    connection.execute(text("""
        CREATE TABLE IF NOT EXISTS market_kdj_daily(
            date TEXT PRIMARY KEY, over_pct REAL, under_pct REAL,
            over_n INTEGER, under_n INTEGER, stock_n INTEGER
        )
    """))
    ins = 0
    for date_idx, row in agg.iterrows():
        d = date_idx.strftime("%Y-%m-%d") if hasattr(date_idx, "strftime") else str(date_idx)
        if only_dates is not None and d not in only_dates:
            continue
        connection.execute(text(
            "INSERT OR REPLACE INTO market_kdj_daily VALUES(:d,:o,:u,:on,:un,:n)"),
            {"d": d,
             "o": round(float(row.over_pct), 4) if row.stock_n else None,
             "u": round(float(row.under_pct), 4) if row.stock_n else None,
             "on": int(row.over_n), "un": int(row.under_n), "n": int(row.stock_n)})
        ins += 1
    return ins


def _kdj_flags(df: pd.DataFrame) -> pd.DataFrame:
    """对按 (code, date) 排序的行情 DataFrame 计算 KDJ 超买/超卖/有效标记（就地追加列）。"""
    g = df.groupby("code", sort=False)
    low9 = g["low"].transform(lambda x: x.rolling(9, min_periods=9).min())
    high9 = g["high"].transform(lambda x: x.rolling(9, min_periods=9).max())
    rng = (high9 - low9).replace(0, pd.NA)
    rsv = ((df["close"] - low9) / rng * 100).astype("float64")
    k = rsv.groupby(df["code"], sort=False).transform(lambda x: x.ewm(alpha=1 / 3, adjust=False).mean())
    d = k.groupby(df["code"], sort=False).transform(lambda x: x.ewm(alpha=1 / 3, adjust=False).mean())
    df["over"] = ((k > 75) & (d > 75)).astype("int8")
    df["under"] = ((k < 15) & (d < 15)).astype("int8")
    df["valid"] = (k.notna() & d.notna() & rsv.notna()).astype("int8")
    return df


def compute_industry_kdj_daily(connection, win_start: str, end_date: str) -> pd.DataFrame:
    """按同花顺行业分组计算每日超买/超卖占比，返回 MultiIndex(industry, date) DataFrame。

    一次全市场 KDJ 计算（JOIN ths_industry_map），供行业评分批量端点使用。
    """
    df = pd.read_sql(
        text("""
            SELECT m.industry_name AS industry, d.code, d.date, d.close, d.high, d.low
            FROM stock_daily d
            INNER JOIN ths_industry_map m ON d.code = m.stock_code
            WHERE d.code NOT LIKE 'HK%' AND d.code NOT LIKE '%.HK' AND d.date >= :ws AND d.date <= :we
            ORDER BY d.code, d.date
        """),
        connection,
        params={"ws": win_start, "we": end_date},
        parse_dates=["date"],
    )
    if df.empty:
        return pd.DataFrame(columns=["stock_n", "over_n", "under_n", "over_pct", "under_pct"])
    df = _kdj_flags(df)
    agg = (
        df[df["valid"] == 1]
        .groupby(["industry", "date"])
        .agg(stock_n=("valid", "sum"), over_n=("over", "sum"), under_n=("under", "sum"))
    )
    agg["over_pct"] = agg["over_n"] / agg["stock_n"] * 100
    agg["under_pct"] = agg["under_n"] / agg["stock_n"] * 100
    return agg


def compute_industry_mv_daily(connection, win_start: str, end_date: str, industry: str | None = None) -> dict[str, dict[str, float]]:
    """按行业聚合每日总市值（daily_basic.total_mv，单位万元），返回 {industry: {YYYY-MM-DD: 亿元}}。

    industry 传入时只算该行业（单行业端点用），否则全行业。
    """
    sql = """
        SELECT m.industry_name AS industry, b.trade_date, SUM(b.total_mv) AS total_mv
        FROM daily_basic b
        INNER JOIN ths_industry_map m ON b.code = m.stock_code
        WHERE b.total_mv > 0 AND b.trade_date >= :ws AND b.trade_date <= :we
    """
    params: dict = {"ws": win_start.replace("-", ""), "we": end_date.replace("-", "")}
    if industry is not None:
        sql += " AND m.industry_name = :ind"
        params["ind"] = industry
    sql += " GROUP BY m.industry_name, b.trade_date"
    rows = connection.execute(text(sql), params).all()
    out: dict[str, dict[str, float]] = {}
    for industry, td, mv in rows:
        d = str(td)
        iso = f"{d[:4]}-{d[4:6]}-{d[6:]}" if len(d) == 8 and "-" not in d else d
        out.setdefault(str(industry), {})[iso] = float(mv) / 10000.0
    return out


def load_industry_index_daily(
    connection, win_start: str, end_date: str
) -> dict[str, dict[str, tuple[float, float | None, float | None, float | None, float | None, float | None]]]:
    """读取同花顺行业指数日线（ths_industry_index_daily，881xxx）。

    返回 {行业名: {YYYY-MM-DD: (收盘, 涨跌幅%, 开盘, 最高, 最低, 成交量)}}。
    行业名与 ths_industry_map.industry_name 一一对应（90/90 验证匹配）；OHLC 缺失时对应元素为 None。
    """
    sql = """
        SELECT name, trade_date, close, pct_change, open, high, low, vol
        FROM ths_industry_index_daily
        WHERE trade_date >= :ws AND trade_date <= :we
    """
    rows = connection.execute(text(sql), {"ws": win_start.replace("-", ""), "we": end_date.replace("-", "")}).all()
    out: dict[str, dict[str, tuple[
        float, float | None, float | None, float | None, float | None, float | None
    ]]] = {}
    for name, td, close, pct, op, hi, lo, vol in rows:
        d = str(td)
        iso = f"{d[:4]}-{d[4:6]}-{d[6:]}" if len(d) == 8 and "-" not in d else d
        if close is None:
            continue
        out.setdefault(str(name), {})[iso] = (
            float(close),
            float(pct) if pct is not None else None,
            float(op) if op is not None else None,
            float(hi) if hi is not None else None,
            float(lo) if lo is not None else None,
            float(vol) if vol is not None else None,
        )
    return out


def build_industry_index_frame(idx_ind: dict[str, tuple]) -> pd.DataFrame:
    """将单行业指数日线映射转为按日期升序的 OHLCV DataFrame。

    open/high/low 缺失时以收盘价兜底（兼容尚未回填 OHLC 的历史行）。
    """
    rows: list[dict] = []
    for d in sorted(idx_ind):
        v = idx_ind[d]
        close = v[0] if v else None
        if close is None:
            continue
        op = v[2] if len(v) > 2 and v[2] is not None else close
        hi = v[3] if len(v) > 3 and v[3] is not None else close
        lo = v[4] if len(v) > 4 and v[4] is not None else close
        vol = v[5] if len(v) > 5 else None
        rows.append({
            "date": d,
            "open": float(op),
            "high": float(hi),
            "low": float(lo),
            "close": float(close),
            "volume": float(vol) if vol is not None else None,
        })
    return pd.DataFrame(rows, columns=["date", "open", "high", "low", "close", "volume"])
