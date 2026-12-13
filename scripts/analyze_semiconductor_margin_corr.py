"""半导体行业：融资余额 vs 同花顺半导体指数(881121.TI) 相关性分析。

数据：margin_detail 按 ths_industry_map 聚合「半导体」行业 rzye（2023-01-03 ~ 2026-12-10），
指数行情 tushare ths_daily。注意：行业映射为当前快照，历史聚合存在口径漂移。
"""
import os
import sys

import numpy as np
import pandas as pd
import tushare as ts

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.storage import DatabaseManager  # noqa: E402

IND = "半导体"
START, END = "20230103", "20261210"

# ── 1. 聚合半导体融资余额 ──
db = DatabaseManager()
with db.get_session() as s:
    rows = s.execute(
        __import__("sqlalchemy").text(
            "select md.trade_date, sum(md.rzye) as rzye, count(*) as cnt "
            "from margin_detail md join ths_industry_map m on md.code = m.stock_code "
            "where m.industry_name = :ind and md.trade_date between :s and :e "
            "group by md.trade_date order by md.trade_date"
        ),
        {"ind": IND, "s": START, "e": END},
    ).fetchall()

margin = pd.DataFrame(rows, columns=["date", "rzye", "cnt"])
margin["date"] = pd.to_datetime(margin["date"])
margin["rzye_yi"] = margin["rzye"] / 1e8
print(f"半导体融资余额: {len(margin)} 天, {margin['date'].min().date()} ~ {margin['date'].max().date()}")
print(f"  参与个股数: {margin['cnt'].iloc[0]} → {margin['cnt'].iloc[-1]}（映射快照漂移风险）")

# ── 2. 指数行情 ──
pro = ts.pro_api()
idx = pro.ths_daily(ts_code="881121.TI", start_date=START, end_date=END)
idx["date"] = pd.to_datetime(idx["trade_date"])
idx = idx[["date", "close", "pct_change"]].sort_values("date").rename(columns={"pct_change": "idx_pct"})

df = margin.merge(idx, on="date", how="inner").sort_values("date").reset_index(drop=True)
df["d_margin"] = df["rzye_yi"].diff()                     # 当日余额变化（亿）
df["d_margin_pct"] = df["rzye_yi"].pct_change() * 100     # 当日余额变化（%）
df = df.dropna(subset=["d_margin", "idx_pct"])
print(f"\n对齐后样本: {len(df)} 天（{df['date'].min().date()} ~ {df['date'].max().date()}）")

def corr(x, y, method="pearson"):
    x, y = pd.Series(x), pd.Series(y)
    m = x.notna() & y.notna()
    x, y = x[m], y[m]
    if len(x) < 3:
        return np.nan, np.nan, 0
    r = x.corr(y, method=method)
    if method == "pearson":
        t = r * np.sqrt((len(x) - 2) / (1 - r**2 + 1e-12))
        p = 2 * (1 - min(1, __import__("scipy.stats", fromlist=["t"]).t.cdf(abs(t), len(x) - 2))) if abs(r) < 0.9999 else 0.0
    else:
        try:
            from scipy.stats import kendalltau
            p = None
        except Exception:
            p = None
    return r, p, len(x)

try:
    from scipy import stats as sps
    HAVE_SCIPY = True
except Exception:
    HAVE_SCIPY = False

def pearson(x, y):
    r, _, n = corr(x, y)
    return r, n

def spearman(x, y):
    r, _, n = corr(x, y, "spearman")
    return r, n

def pval(x, y):
    if not HAVE_SCIPY:
        return None
    m = pd.Series(x).notna() & pd.Series(y).notna()
    return sps.pearsonr(pd.Series(x)[m], pd.Series(y)[m])[1]

# ── 3. 日度相关性 ──
print("\n=== 日度相关性（当日指数涨跌% vs 当日融资余额变化） ===")
r, n = pearson(df["idx_pct"], df["d_margin_pct"])
rs, _ = spearman(df["idx_pct"], df["d_margin_pct"])
print(f"同期:    Pearson={r:+.3f} (p={pval(df['idx_pct'], df['d_margin_pct']):.4f}) Spearman={rs:+.3f}  n={n}")

lag1 = df.copy()
lag1["d_margin_next"] = lag1["d_margin_pct"].shift(-1)
r, n = pearson(lag1["idx_pct"].dropna(), lag1["d_margin_next"].dropna())
rs, _ = spearman(lag1["idx_pct"].dropna(), lag1["d_margin_next"].dropna())
print(f"指数t → 余额t+1: Pearson={r:+.3f} Spearman={rs:+.3f}  n={n}")

lag2 = df.copy()
lag2["idx_next"] = lag2["idx_pct"].shift(-1)
r, n = pearson(lag2["d_margin_pct"].dropna(), lag2["idx_next"].dropna())
rs, _ = spearman(lag2["d_margin_pct"].dropna(), lag2["idx_next"].dropna())
print(f"余额t → 指数t+1: Pearson={r:+.3f} Spearman={rs:+.3f}  n={n}")

# ── 4. 指数上涨/下跌日的余额变化分布 ──
print("\n=== 按指数当日涨跌分组 ===")
for label, mask in [("指数上涨日", df["idx_pct"] > 0), ("指数下跌日", df["idx_pct"] < 0)]:
    sub = df[mask]
    up_ratio = (sub["d_margin"] > 0).mean() * 100
    print(f"{label}（{len(sub)} 天）: 余额平均 {sub['d_margin'].mean():+.2f} 亿（{sub['d_margin_pct'].mean():+.2f}%），"
          f"余额上升占比 {up_ratio:.1f}%")

print("\n按指数涨跌幅分桶（余额变化均值 / 余额上升占比）:")
bins = [-np.inf, -2, -1, 0, 1, 2, np.inf]
labels = ["<-2%", "-2~-1%", "-1~0%", "0~1%", "1~2%", ">2%"]
df["bucket"] = pd.cut(df["idx_pct"], bins=bins, labels=labels)
for b, sub in df.groupby("bucket", observed=True):
    if len(sub) == 0:
        continue
    print(f"  {b:>7}: n={len(sub):>3}  Δ余额 {sub['d_margin'].mean():+.2f} 亿  上升占比 {(sub['d_margin'] > 0).mean() * 100:5.1f}%")

# ── 5. 月度 ──
print("\n=== 月度（月末余额环比 vs 指数月收益） ===")
df["ym"] = df["date"].dt.to_period("M")
month = df.groupby("ym").agg(
    idx_ret=("idx_pct", lambda x: (np.prod(1 + x / 100) - 1) * 100),
    margin_last=("rzye_yi", "last"),
).reset_index()
month["margin_chg_pct"] = month["margin_last"].pct_change() * 100
month = month.dropna(subset=["margin_chg_pct"])
r, n = pearson(month["idx_ret"], month["margin_chg_pct"])
rs, _ = spearman(month["idx_ret"], month["margin_chg_pct"])
same_dir = ((month["idx_ret"] > 0) == (month["margin_chg_pct"] > 0)).mean() * 100
print(f"Pearson={r:+.3f} Spearman={rs:+.3f}  n={n} 个月 · 同向月份占比 {same_dir:.1f}%")
print("指数月涨 → 余额增加占比:", f"{(month[month['idx_ret'] > 0]['margin_chg_pct'] > 0).mean() * 100:.1f}%")
print("指数月跌 → 余额减少占比:", f"{(month[month['idx_ret'] < 0]['margin_chg_pct'] < 0).mean() * 100:.1f}%")

# ── 6. 分年 ──
print("\n=== 分年 Spearman（当日指数% vs 当日余额变化%） ===")
df["year"] = df["date"].dt.year
for y, sub in df.groupby("year"):
    rs, _ = spearman(sub["idx_pct"], sub["d_margin_pct"])
    up_ratio = (sub[sub["idx_pct"] > 0]["d_margin"] > 0).mean() * 100
    print(f"  {y}: Spearman={rs:+.3f} n={len(sub)} · 上涨日余额上升占比 {up_ratio:.1f}%")

# ── 7. 保存合并序列 ──
out = df[["date", "close", "idx_pct", "rzye_yi", "d_margin", "d_margin_pct"]].copy()
out.columns = ["date", "index_close", "index_pct", "margin_yi", "d_margin_yi", "d_margin_pct"]
out.to_csv("/tmp/ths_semiconductor_margin.csv", index=False)
print("\n已保存: /tmp/ths_semiconductor_margin.csv")
