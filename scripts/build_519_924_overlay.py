# -*- coding: utf-8 -*-
"""生成「5·19 行情 vs 9·24 行情」上证指数走势叠加图（HTML，ECharts）。

口径：
- 5·19：启动日 1999-05-19，往前取 150 个交易日，往后取 1500 个交易日
- 9·24：启动日 2024-09-24，往前取 150 个交易日，往后到最新交易日
- X 轴 = 相对启动日的交易日序号（启动日为 0）
- Y 轴 = 相对「启动前 150 个交易日基准日」收盘的累计涨跌幅 %
数据源：新浪财经（akshare stock_zh_index_daily，上证指数 000001 全历史）
"""

import json
import os
import sys
from pathlib import Path

# 新浪接口不走系统代理
for _k in ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
    os.environ.pop(_k, None)

PROJECT = Path(__file__).resolve().parent.parent
OUT_HTML = PROJECT / "reports_market" / "519_vs_924_overlay.html"

import akshare as ak  # noqa: E402


def load_sh_index() -> "list[dict]":
    df = ak.stock_zh_index_daily(symbol="sh000001")
    df["date"] = df["date"].astype(str)
    df = df[["date", "close"]].sort_values("date").reset_index(drop=True)
    return df.to_dict("records")


def find_idx(rows: "list[dict]", date: str) -> int:
    """精确日期 → 下标；非交易日取其后第一个交易日。"""
    dates = [r["date"] for r in rows]
    if date in dates:
        return dates.index(date)
    for i, d in enumerate(dates):
        if d >= date:
            return i
    raise ValueError(f"日期 {date} 超出数据范围")


def build_window(rows: "list[dict]", event_idx: int, before: int, after: int | None):
    """返回 [(offset, pct, date, close)]；pct 相对 event_idx-before 收盘。"""
    lo = event_idx - before
    hi = len(rows) - 1 if after is None else min(event_idx + after, len(rows) - 1)
    base = float(rows[lo]["close"])
    out = []
    for i in range(lo, hi + 1):
        r = rows[i]
        out.append({
            "x": i - lo,
            "pct": round((float(r["close"]) / base - 1) * 100, 2),
            "date": r["date"],
            "close": round(float(r["close"]), 2),
        })
    return out


def peak_in(win: "list[dict]", d1: str, d2: str) -> dict:
    sub = [p for p in win if d1 <= p["date"] <= d2]
    return max(sub, key=lambda p: p["close"])


def offset_of(win: "list[dict]", date: str) -> int:
    dates = [p["date"] for p in win]
    return dates.index(date)


def main() -> int:
    rows = load_sh_index()
    print(f"上证指数 {len(rows)} 天: {rows[0]['date']} ~ {rows[-1]['date']}")

    i519 = find_idx(rows, "1999-05-19")
    i924 = find_idx(rows, "2024-09-24")
    win519 = build_window(rows, i519, 150, 1500)
    win924 = build_window(rows, i924, 150, None)
    print(f"5·19 窗口 {len(win519)} 天; 9·24 窗口 {len(win924)} 天")

    # 关键事件标注（自动定位峰值日期）
    ev519 = [
        {"date": "1999-06-15", "name": "人民日报社论", "pos": "insideTopLeft"},
        {"date": peak_in(win519, "1999-06-01", "1999-07-31")["date"], "name": "第一波高点", "pos": "right"},
        {"date": peak_in(win519, "2000-06-01", "2001-12-31")["date"], "name": "2245 大顶", "pos": "top"},
    ]
    ev924 = [
        {"date": "2024-09-26", "name": "9·26 政治局定调", "pos": "insideTopLeft"},
        {"date": peak_in(win924, "2024-09-24", "2024-11-01")["date"], "name": "第一波高点", "pos": "right"},
        {"date": peak_in(win924, "2025-01-01", win924[-1]["date"])["date"], "name": "区间最高", "pos": "top"},
    ]

    # 横向拉伸：9·24 启动后按固定倍数拉伸（启动前 -150~0 保持原刻度）；Y 轴为各自真实点位（双轴）
    STRETCH_K = 1.185
    print(f"9·24 启动后横向拉伸 ×{STRETCH_K}")

    def xform519(t):
        return t

    def xform924(t):
        return t if t <= 0 else round(t * STRETCH_K, 1)

    def make_series(win, events, color, name, yaxis_idx, xform):
        # [x拉伸后, 收盘, date, 较基准涨跌幅%, 原始t]
        pts = [[xform(p["x"] - 150), p["close"], p["date"], p["pct"], p["x"] - 150] for p in win]
        marks = []
        for ev in events:
            if ev["date"] not in [p["date"] for p in win]:
                continue
            p = next(p for p in win if p["date"] == ev["date"])
            marks.append({
                "value": [xform(p["x"] - 150), p["close"]],
                "name": ev["name"],
                "date": p["date"],
                "close": p["close"],
                "t": p["x"] - 150,
            })
        return {
            "name": name,
            "type": "line",
            "yAxisIndex": yaxis_idx,
            "showSymbol": False,
            "symbolSize": 6,
            "lineStyle": {"width": 2.2, "color": color},
            "itemStyle": {"color": color},
            "emphasis": {"focus": "series"},
            "data": pts,
        }, marks

    def make_marks(marks, color, name, yaxis_idx):
        """事件标注：独立 scatter 系列（ECharts 6 下 markPoint 不渲染，散点更可靠）。"""
        if not marks:
            return None
        return {
            "name": name,
            "type": "scatter",
            "yAxisIndex": yaxis_idx,
            "symbolSize": 8,
            "itemStyle": {"color": color, "borderColor": "#fff", "borderWidth": 1},
            "data": marks,
        }

    s519, m519 = make_series(win519, ev519, "#f59e0b", "5·19 行情（1999-05-19，T+1500 交易日）", 0, xform519)
    s924, m924 = make_series(win924, ev924, "#38bdf8", f"9·24 行情（2024-09-24，横向拉伸×{STRETCH_K}）", 1, xform924)
    k519 = make_marks(m519, "#f59e0b", "5·19 事件", 0)
    k924 = make_marks(m924, "#38bdf8", "9·24 事件", 1)
    all_series = [s519, s924] + [x for x in (k519, k924) if x]

    last924 = win924[-1]
    stats = {
        "win519_days": len(win519),
        "win924_days": len(win924),
        "stretch_k924": STRETCH_K,
        "start519": next(p for p in win519 if p["date"] == "1999-05-19")["close"],
        "start924": next(p for p in win924 if p["date"] == "2024-09-24")["close"],
        "peak519": max(win519, key=lambda p: p["close"]),
        "peak924": max(win924, key=lambda p: p["close"]),
        "last924": last924,
    }

    cfg = {"series": all_series, "stats": stats}
    html = HTML_TEMPLATE.replace("__CFG__", json.dumps(cfg, ensure_ascii=False))

    # 内联本地 echarts.min.js（离线可用）；找不到则保留 CDN 引用
    echarts_path = PROJECT / "apps" / "dsa-web" / "node_modules" / "echarts" / "dist" / "echarts.min.js"
    cdn_tag = '<script src="https://cdn.jsdelivr.net/npm/echarts@5.5.0/dist/echarts.min.js"></script>'
    if echarts_path.exists() and cdn_tag in html:
        # 关键：转义 </script>，否则会提前终止 script 标签导致 echarts 未定义
        ech_src = echarts_path.read_text(encoding="utf-8").replace("</script", "<\\/script").replace("<!--", "<\\!--")
        html = html.replace(cdn_tag, "<script>" + ech_src + "</script>")

    OUT_HTML.write_text(html, encoding="utf-8")
    print(f"已生成: {OUT_HTML}")
    print("5·19 启动收盘:", stats["start519"], "区间最高:", stats["peak519"])
    print("9·24 启动收盘:", stats["start924"], "区间最高:", stats["peak924"], "最新:", last924)
    return 0


HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>5·19 行情 vs 9·24 行情 · 上证指数叠加</title>
<script src="https://cdn.jsdelivr.net/npm/echarts@5.5.0/dist/echarts.min.js"></script>
<style>
  html, body { margin: 0; padding: 0; background: #0d1017; color: #e2e8f0;
    font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif; }
  .wrap { max-width: 1280px; margin: 0 auto; padding: 20px 16px; }
  h1 { font-size: 20px; margin: 0 0 4px; }
  .sub { font-size: 12px; color: #8b93a7; margin-bottom: 12px; line-height: 1.7; }
  #chart { width: 100%; height: 560px; border: 1px solid #232838; border-radius: 8px; background: #12151d; }
  .cards { display: flex; gap: 12px; margin-top: 14px; flex-wrap: wrap; }
  .card { flex: 1; min-width: 240px; border: 1px solid #232838; border-radius: 8px;
    background: #12151d; padding: 12px 16px; }
  .card h3 { font-size: 13px; margin: 0 0 8px; }
  .card .row { display: flex; justify-content: space-between; font-size: 12px;
    color: #aab2c5; padding: 3px 0; font-variant-numeric: tabular-nums; }
  .card .row b { color: #e2e8f0; }
  .up { color: #ef4444; } .g519 { color: #f59e0b; } .g924 { color: #38bdf8; }
</style>
</head>
<body>
<div class="wrap">
  <h1>5·19 行情 vs 9·24 行情 · 上证指数走势叠加</h1>
  <div class="sub">
    按行情启动日对齐：<span class="g519">左轴 = 5·19 行情上证指数点位</span>，
    <span class="g924">右轴 = 9·24 行情上证指数点位</span>（两轴各自真实点位、刻度自适应，无归一化）。
    <b>9·24 启动后横向拉伸 ×<span id="k924"></span></b>（启动前 -150~0 段保持原刻度）。
    悬停可见各点的原始交易日偏移 T、点位、日期、较基准涨跌幅。数据来源：新浪财经。
  </div>
  <div id="chart"></div>
  <div class="cards">
    <div class="card">
      <h3 class="g519">5·19 行情（1999-05-19 启动）</h3>
      <div class="row"><span>启动日收盘</span><b id="s519"></b></div>
      <div class="row"><span>窗口内最高</span><b id="p519"></b></div>
      <div class="row"><span>窗口交易日数</span><b id="d519"></b></div>
    </div>
    <div class="card">
      <h3 class="g924">9·24 行情（2024-09-24 启动）</h3>
      <div class="row"><span>启动日收盘</span><b id="s924"></b></div>
      <div class="row"><span>窗口内最高</span><b id="p924"></b></div>
      <div class="row"><span>最新收盘（<span id="l924d"></span>）</span><b id="l924"></b></div>
      <div class="row"><span>横向拉伸因子</span><b id="k924b"></b></div>
    </div>
  </div>
</div>
<script>
const CFG = __CFG__;
const s = CFG.stats;
document.getElementById('s519').textContent = s.start519;
document.getElementById('p519').textContent = `${s.peak519.close}（${s.peak519.date}）`;
document.getElementById('d519').textContent = s.win519_days;
document.getElementById('s924').textContent = s.start924;
document.getElementById('p924').textContent = `${s.peak924.close}（${s.peak924.date}）`;
document.getElementById('l924').textContent = `${s.last924.close}（${(s.last924.pct).toFixed(1)}%）`;
document.getElementById('l924d').textContent = s.last924.date;
document.getElementById('k924').textContent = s.stretch_k924;
document.getElementById('k924b').textContent = `×${s.stretch_k924}`;

const chart = echarts.init(document.getElementById('chart'));
chart.setOption({
  backgroundColor: 'transparent',
  textStyle: { color: '#aab2c5' },
  grid: { left: 56, right: 88, top: 46, bottom: 56 },
  legend: {
    top: 8, textStyle: { color: '#aab2c5', fontSize: 12 },
    data: CFG.series.filter(s => s.type === 'line').map(s => s.name),
  },
  tooltip: {
    trigger: 'axis',
    backgroundColor: '#1a1e2b', borderColor: '#2a3040',
    textStyle: { color: '#e2e8f0', fontSize: 12 },
    formatter: function (params) {
      const lines = params.filter(p => p.seriesType === 'line');
      if (!lines.length) return '';
      let html = '';
      for (const p of lines) {
        // [x拉伸后, 收盘, date, 较基准涨跌幅%, 原始t]
        const t = p.value[4];
        html += `<div style="margin-top:3px">${p.marker} ${p.seriesName.split('（')[0]}：`
          + `<b style="color:${p.color}">${p.value[1]} 点</b>`
          + ` <span style="color:#8b93a7">（${p.value[2]} · T${t >= 0 ? '+' : ''}${t} · 较基准 ${(Number(p.value[3]) >= 0 ? '+' : '')}${Number(p.value[3]).toFixed(1)}%）</span></div>`;
      }
      return html;
    },
  },
  xAxis: {
    type: 'value',
    min: -150,
    // 注意：不要用回调（ECharts 6 下回调参数非数值会导致 max=NaN、X 轴映射失效、曲线被压平）
    max: Math.max(1500, CFG.stats.win519_days - 151),
    name: '交易日偏移（T）', nameLocation: 'middle', nameGap: 26,
    nameTextStyle: { color: '#8b93a7', fontSize: 11 },
    axisLabel: { color: '#8b93a7', fontSize: 11,
      formatter: v => (v === 0 ? 'T0' : (v > 0 ? '+' : '') + v) },
    splitLine: { show: true, lineStyle: { color: '#1c2130' } },
  },
  yAxis: [
    {
      type: 'value',
      name: '5·19 点位', nameTextStyle: { color: '#f59e0b', fontSize: 11 },
      scale: true,
      axisLabel: { color: '#f59e0b', fontSize: 11 },
      axisLine: { lineStyle: { color: '#f59e0b55' } },
      splitLine: { show: true, lineStyle: { color: '#1c2130' } },
      axisPointer: { label: { backgroundColor: '#f59e0b' } },
    },
    {
      type: 'value',
      name: '9·24 点位', nameTextStyle: { color: '#38bdf8', fontSize: 11 },
      scale: true,
      axisLabel: { color: '#38bdf8', fontSize: 11 },
      axisLine: { show: true, lineStyle: { color: '#38bdf855' } },
      splitLine: { show: false },
      axisPointer: { label: { backgroundColor: '#38bdf8' } },
    },
  ],
  series: CFG.series.map(s => s.type === 'scatter' ? {
    ...s,
    label: {
      show: true, fontSize: 10, color: s.itemStyle.color, position: 'top',
      formatter: p => `${p.name}\n${p.data.date} · ${p.data.close}`,
    },
  } : {
    ...s,
    markLine: {
      silent: true,
      symbol: 'none',
      data: [{ xAxis: 0 }],
      lineStyle: { color: '#5a6478', type: 'dashed' },
      label: { formatter: '启动日 T0', color: '#8b93a7', fontSize: 10, position: 'start' },
    },
  }),
});
window.addEventListener('resize', () => chart.resize());
</script>
</body>
</html>
"""

if __name__ == "__main__":
    sys.exit(main())
