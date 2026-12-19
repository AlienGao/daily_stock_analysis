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


def compute_kdj_breadth(connection, win_start: str, end_date: str) -> pd.DataFrame:
    """计算 [win_start, end_date] 内每日超买/超卖占比，返回按日期索引的 DataFrame。

    win_start 应比目标统计起点前推 ≥130 自然日（KDJ ewm 收敛预热）。
    """
    df = pd.read_sql(
        text(f"""
            SELECT code, date, close, high, low FROM stock_daily
            WHERE {_KDJ_FILTER} AND date >= :ws AND date <= :we
            ORDER BY code, date
        """),
        connection,
        params={"ws": win_start, "we": end_date},
        parse_dates=["date"],
    )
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
