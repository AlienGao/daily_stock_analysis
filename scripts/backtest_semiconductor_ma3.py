"""半导体行业：融资余额 MA3 拐点策略回测。

策略：MA3（融资余额 3 日均值）由跌转涨 → 满仓；由涨转跌 → 空仓。
信号 T 日收盘确认，T+1 收盘执行（滞后 1 日，避免前视）。
标的：同花顺半导体指数 881121.TI；余额：margin_detail 聚合（2023-01 ~ 2026-12）。
"""
import numpy as np
import pandas as pd

df = pd.read_csv("/tmp/ths_semiconductor_margin.csv", parse_dates=["date"]).sort_values("date").reset_index(drop=True)
print(f"样本: {len(df)} 天（{df['date'].min().date()} ~ {df['date'].max().date()}）")

df["ma3"] = df["margin_yi"].rolling(3).mean()
df["ma3_dir"] = np.sign(df["ma3"].diff())  # +1 上升 / -1 下降

# 信号 T 日确认 → T+1 生效持仓；收益按 T+1 日指数涨跌计（收盘执行口径）
df["pos_signal"] = np.where(df["ma3_dir"] > 0, 1, np.where(df["ma3_dir"] < 0, 0, np.nan))
df["pos"] = df["pos_signal"].shift(1)  # T+1 执行
df["idx_ret"] = df["index_pct"] / 100

def backtest(pos: pd.Series, ret: pd.Series, fee_bps: float = 0.0) -> dict:
    """fee_bps: 每次仓位切换的单边成本（基点，万3=3）"""
    strat_ret = pos * ret
    switches = int((pos.diff().abs() == 1).sum())
    fee = switches * fee_bps / 1e4 * 2 if fee_bps else 0  # 双边
    nav = (1 + strat_ret).cumprod() * (1 - fee)
    total = nav.iloc[-1] - 1
    years = (df["date"].iloc[-1] - df["date"].iloc[0]).days / 365.25
    ann = (1 + total) ** (1 / years) - 1
    peak = nav.cummax()
    mdd = ((nav - peak) / peak).min()
    return {"total": total, "ann": ann, "mdd": mdd, "switches": switches, "nav": nav}

bh = backtest(pd.Series(1.0, index=df.index), df["idx_ret"])
print(f"\n买入持有: 总收益 {bh['total']:+.1%}  年化 {bh['ann']:+.1%}  MDD {bh['mdd']:.1%}")

for fee_label, fee_bps in [("零成本", 0.0), ("万3双边", 3.0), ("万6双边", 6.0)]:
    r = backtest(df["pos"].dropna().reindex(df.index).fillna(0), df["idx_ret"], fee_bps)
    print(f"MA3 拐点（{fee_label}）: 总收益 {r['total']:+.1%}  年化 {r['ann']:+.1%}  "
          f"MDD {r['mdd']:.1%}  切换 {r['switches']} 次")

# 正向对照：MA3 转跌满仓 / 转涨空仓
r = backtest((1 - df["pos"]).dropna().reindex(df.index).fillna(0), df["idx_ret"])
print(f"正向对照（反向操作）: 总收益 {r['total']:+.1%}  MDD {r['mdd']:.1%}")

# 分年
print("\n分年（零成本 vs 买入持有）:")
df["year"] = df["date"].dt.year
strat_ret = df["pos"] * df["idx_ret"]
for y, sub in df.groupby("year"):
    s = (1 + strat_ret[sub.index]).prod() - 1
    b = (1 + sub["idx_ret"]).prod() - 1
    sw = int((df.loc[sub.index, "pos"].diff().abs() == 1).sum())
    print(f"  {y}: 策略 {s:+.1%} vs 指数 {b:+.1%}  超额 {s - b:+.1%}  切换 {sw} 次")

# 空仓时段的规避效果
flat = df[df["pos"] == 0]
held = df[df["pos"] == 1]
print(f"\n持仓 {len(held)} 天（指数累计 {(1 + held['idx_ret']).prod() - 1:+.1%}）· "
      f"空仓 {len(flat)} 天（规避 {(1 + flat['idx_ret']).prod() - 1:+.1%}）")
