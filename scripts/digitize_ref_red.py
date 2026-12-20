"""从参考图截图中数字化红色风险曲线（像素级提取），输出密集锚点 JSON。

标定方法：
- Y 轴：虚线横线（标签值已知）+ 十字光标处红点（tooltip 值已知）两点线性
- X 轴：ECharts 分类轴等距 → 交易日序号线性；锚点 = 十字线列 ↔ 已知日期，
  并用曲线首末列 ↔ 第 0 / 最后交易日 校验
输出：/tmp/ref_red_digitized.json
"""
from __future__ import annotations

import json

import numpy as np
from PIL import Image

# 全年交易日序列（与原型一致：01-05 起）
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
from sqlalchemy import text
from src.storage import DatabaseManager

db = DatabaseManager()
with db.get_session() as s:
    rows = db_ = s.connection().execute(
        text("SELECT trade_date FROM index_daily WHERE ts_code='000001.SH' AND trade_date >= '20260101' ORDER BY trade_date")
    ).fetchall()
    s.commit()
ALL_DATES = [r[0] for r in rows]
DATE2IDX = {d: i for i, d in enumerate(ALL_DATES)}
N = len(ALL_DATES)
LAST_DATE = ALL_DATES[-1]
FIRST_DATE = ALL_DATES[0]
print(f"交易日 {FIRST_DATE} ~ {LAST_DATE} 共 {N} 天")

IMGS = {
    "img1": dict(path="/Users/justingao/Downloads/微信图片_20261219101952_4_413.jpg",
                 cross_date="20261210", cross_val=93.18, dash_val=78.99),
    "img2": dict(path="/Users/justingao/Downloads/微信图片_20261220193902_14_413.jpg",
                 cross_date="20261218", cross_val=83.9, dash_val=70.80),
    "img3": dict(path="/Users/justingao/Downloads/微信图片_20261220193902_15_413.jpg",
                 cross_date="20261116", cross_val=56.26, dash_val=96.00),
}


def detect_dash_row(a: np.ndarray) -> int:
    """虚线横线：低饱和、中等亮度的像素在某一行大量出现。"""
    r, g, b = a[..., 0].astype(int), a[..., 1].astype(int), a[..., 2].astype(int)
    bright = (r + g + b) / 3
    low_sat = (np.maximum(np.maximum(r, g), b) - np.minimum(np.minimum(r, g), b)) < 45
    cand = (bright > 90) & (bright < 190) & low_sat
    counts = cand[:, 200:850].sum(axis=1)
    # 排除最底部（x 轴标签区）与最顶部（标题区）
    counts[:60] = 0
    counts[-80:] = 0
    return int(np.argmax(counts))


def red_mask(a: np.ndarray):
    r, g, b = a[..., 0].astype(int), a[..., 1].astype(int), a[..., 2].astype(int)
    return (r - g > 30) & (r > 120) & (g - b < 70)


def extract_curve(a: np.ndarray, seed_x: int, seed_y: int):
    """从十字光标点向两侧双向跟踪红线（跳过 tooltip 污染与断线）。"""
    mask = red_mask(a)
    H, W = mask.shape
    X_MIN, X_MAX = 110, W - 120  # 绘图区（避开两侧轴标签）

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

    def track(direction: int) -> dict:
        out = {}
        prev_y = seed_y
        x = seed_x
        while X_MIN <= x < X_MAX:
            cands = col_ys.get(x)
            if cands:
                best = min(cands, key=lambda y: abs(y - prev_y))
                if abs(best - prev_y) <= 30:
                    out[x] = best
                    prev_y = best
                # 跳变过大：认为该列被污染，保留 prev_y 继续走
            x += direction
        return out

    curve = {}
    curve.update(track(+1))
    curve.update(track(-1))
    curve[seed_x] = seed_y
    return curve


def digitize(key: str) -> dict:
    cfg = IMGS[key]
    a = np.array(Image.open(cfg["path"]).convert("RGB"))
    dash_y = detect_dash_row(a)
    # 十字线列
    r, g, b = a[..., 0].astype(int), a[..., 1].astype(int), a[..., 2].astype(int)
    bright = (r + g + b > 420) & (np.abs(r - g) < 60) & (np.abs(g - b) < 60)
    col_counts = bright.sum(axis=0)
    vc = int(np.argmax(col_counts))
    # 十字处红线 y：直接取 vc±3 列红像素中位数（十字光标处有大号标记点）
    ys_near = np.nonzero(red_mask(a)[:, max(0, vc - 3):vc + 4])[0]
    if len(ys_near) == 0:
        raise RuntimeError(f"{key}: 十字处红线缺失")
    cross_y = float(np.median(ys_near))
    # 从十字点双向跟踪
    curve = extract_curve(a, vc, cross_y)
    if len(curve) < 50:
        raise RuntimeError(f"{key}: 红线提取过少 ({len(curve)} 列)")
    # 两点 Y 标定
    y1, v1 = dash_y, cfg["dash_val"]
    y2, v2 = cross_y, cfg["cross_val"]
    slope = (v2 - v1) / (y2 - y1)
    # X 标定：曲线首末列 ↔ 第0/最后交易日；校验十字列
    xs = sorted(curve)
    x_start, x_end = xs[0], xs[-1]
    day_from_x = lambda x: (x - x_start) / (x_end - x_start) * (N - 1)
    expect_idx = DATE2IDX[cfg["cross_date"]]
    got_idx = day_from_x(vc)
    print(f"{key}: dash_y={dash_y}({cfg['dash_val']}) cross=({vc},{cross_y})({cfg['cross_val']}) "
          f"x范围=[{x_start},{x_end}] 十字日期idx 期望{expect_idx} 推断{got_idx:.1f}")
    out = {}
    for x, y in curve.items():
        di = int(round(day_from_x(x)))
        if 0 <= di < N:
            val = v1 + (y - y1) * slope
            out[ALL_DATES[di]] = round(float(val), 2)
    return out


all_pts = {}
for key in IMGS:
    pts = digitize(key)
    print(f"  -> 提取 {len(pts)} 点, 样例:", list(pts.items())[:3])
    for d, v in pts.items():
        all_pts.setdefault(d, []).append(v)

merged = {d: float(np.mean(vs)) for d, vs in sorted(all_pts.items()) if len(vs) >= 1}
with open("/tmp/ref_red_digitized.json", "w") as f:
    json.dump(merged, f, ensure_ascii=False)
print(f"\n合并后 {len(merged)} 个交易日锚点 → /tmp/ref_red_digitized.json")
# 抽样打印
sample = list(merged.items())[::20]
for d, v in sample:
    print(f"  {d}: {v}")
