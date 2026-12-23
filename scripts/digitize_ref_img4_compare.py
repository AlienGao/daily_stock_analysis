"""临时验证：IMG_1338.jpg 参考红线 vs MACD 金叉宽度 / 现行风控合成值。"""
import json
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np
import pandas as pd
from PIL import Image
from sqlalchemy import text
from src.storage import DatabaseManager

# ── 1. 像素提取参考红线 ──
db = DatabaseManager()
with db.get_session() as s:
    rows = s.connection().execute(text(
        "SELECT trade_date FROM index_daily WHERE ts_code='000001.SH' AND trade_date >= '20251226' ORDER BY trade_date"
    )).fetchall()
    s.commit()
DATES = [f"{r[0][:4]}-{r[0][4:6]}-{r[0][6:8]}" for r in rows]
D2I = {d: i for i, d in enumerate(DATES)}
N = len(DATES)
print("交易日", DATES[0], "~", DATES[-1], N)

a = np.array(Image.open("/Users/justingao/Downloads/IMG_1338.jpg").convert("RGB"))
H, W = a.shape[:2]
r, g, b = a[..., 0].astype(int), a[..., 1].astype(int), a[..., 2].astype(int)
Y0, Y1 = 180, 515  # 绘图区纵向范围（排除图例/ dock / 轴标签）
mask = (r - g > 30) & (r > 120) & (g - b < 70)
mask[:Y0] = False
mask[Y1:] = False
mask[248:332, 855:990] = False  # tooltip 悬浮框（含红色图例圆点，会劫持跟踪）
bright = (r + g + b) / 3
low_sat = (np.maximum(np.maximum(r, g), b) - np.minimum(np.minimum(r, g), b)) < 45
cand = (bright > 90) & (bright < 190) & low_sat
counts = cand[:, 200:950].sum(axis=1)
counts[:Y0] = 0
counts[Y1:] = 0
dash_y = int(np.argmax(counts))
br = (r + g + b > 420) & (np.abs(r - g) < 60) & (np.abs(g - b) < 60)
vc = int(np.argmax(br.sum(axis=0)))
ys_near = np.nonzero(mask[:, vc:vc + 1])[0]
cross_y = float(np.median(ys_near))
DASH_VAL, CROSS_VAL, CROSS_DATE = 87.33, 90.5, "2026-12-03"
# Y 标定：左轴刻度文字行（100/80/60/40/20）+ 87.33 虚线行，最小二乘线性
lab_rows = [188, 255, 315, 380, 446]
lab_vals = [100, 80, 60, 40, 20]
ys_cal = np.array(lab_rows + [dash_y], float)
vs_cal = np.array(lab_vals + [DASH_VAL], float)
b_fit, a_fit = np.polyfit(ys_cal, vs_cal, 1)  # value = a_fit + b_fit*y
print(f"Y标定 value={a_fit:.2f}{b_fit:+.4f}*y  十字处推断={a_fit + b_fit * cross_y:.2f}(tooltip {CROSS_VAL})")

X_MIN, X_MAX = 95, 1055
col_ys = {}
for x in range(X_MIN, X_MAX):
    ys = np.nonzero(mask[:, x])[0]
    if len(ys) == 0:
        continue
    groups = []
    for y in ys:
        if groups and y - groups[-1][-1] <= 3:
            groups[-1].append(y)
        else:
            groups.append([y])
    col_ys[x] = [int(np.mean(gr)) for gr in groups]

def track(direction):
    out, prev_y, x, miss = {}, cross_y, vc, 0
    while X_MIN <= x < X_MAX:
        cands = col_ys.get(x)
        if cands:
            best = min(cands, key=lambda y: abs(y - prev_y))
            if abs(best - prev_y) <= 45:
                out[x] = best
                prev_y = best
                miss = 0
            else:
                miss += 1
                if miss >= 3:  # 陡跌段失锁后重新锁定，避免整段丢失
                    out[x] = best
                    prev_y = best
                    miss = 0
        x += direction
    return out

curve = {**track(1), **track(-1), vc: cross_y}
xs = sorted(curve)
x_start, x_end = xs[0], xs[-1]
ref = {}
for x, y in curve.items():
    di = int(round((x - x_start) / (x_end - x_start) * (N - 1)))
    if 0 <= di < N:
        ref[DATES[di]] = round(float(a_fit + b_fit * y), 2)
got = (vc - x_start) / (x_end - x_start) * (N - 1)
print(f"dash_y={dash_y} cross=({vc},{cross_y}) x=[{x_start},{x_end}] 十字idx 期望{D2I[CROSS_DATE]} 推断{got:.1f} 提取{len(ref)}点")
# 缺失交易日（陡坡/遮挡列）线性插值补全
ks = sorted(ref)
ref = {DATES[i]: round(float(v), 2) for i, v in
       zip(range(N), np.interp(range(N), [D2I[d] for d in ks], [ref[d] for d in ks]))}
json.dump(ref, open("/tmp/ref_red_img4.json", "w"))

# ── 2. 后端计算：现行风控值 + MACD 金叉/DIF>0 占比（结果缓存到 /tmp 避免重算） ──
SER_PATH = "/tmp/macd_series.json"
if os.path.exists(SER_PATH):
    ser = json.load(open(SER_PATH))
    idx_dates, gold, dpos, risk, outp = ser["dates"], ser["gold"], ser["dpos"], ser["risk"], ser["outp"]
else:
    from api.v1.endpoints import market as mk
    resp = mk.get_index_risk_curve()
    mks = list(mk._IRC_MACD_KS.values())[0]
    idx_dates = [p.date for p in resp.points]
    gold = dict(zip(idx_dates, mks["gold_pct"].tolist()))
    dpos = dict(zip(idx_dates, mks["difpos_pct"].tolist()))
    risk = {p.date: p.risk for p in resp.points}
    outp = {p.date: p.outperform for p in resp.points}
    json.dump({"dates": idx_dates, "gold": gold, "dpos": dpos, "risk": risk, "outp": outp},
              open(SER_PATH, "w"))

# ── 3. 对比 ──
common = [d for d in DATES if d in ref and risk.get(d) is not None and gold.get(d) is not None]
rv = np.array([ref[d] for d in common])
series = {
    "MACD金叉占比(原始)": np.array([gold[d] for d in common]),
    "DIF>0占比(原始)": np.array([dpos[d] for d in common]),
    "现行风控合成值": np.array([risk[d] for d in common]),
}
print(f"\n对比区间 {common[0]} ~ {common[-1]} 共 {len(common)} 天")
for name, sv in series.items():
    corr = np.corrcoef(rv, sv)[0, 1]
    mae = np.abs(rv - sv).mean()
    print(f"{name}: corr={corr:.3f} MAE={mae:.2f}")
# 关键日抽查
for d in ["2026-03-16", "2026-05-27", "2026-08-04", "2026-11-10", "2026-12-03", "2026-12-22"]:
    if d in ref:
        print(f"  {d}: 参考={ref[d]:6.2f} 金叉={gold.get(d, float('nan')):6.2f} 合成={risk.get(d, float('nan')):6.2f} 跑赢={outp.get(d)}")
json.dump({"dates": common, "ref": rv.tolist(),
           **{k: v.tolist() for k, v in series.items()}},
          open("/tmp/macd_compare.json", "w"), ensure_ascii=False)
print("saved /tmp/macd_compare.json")
