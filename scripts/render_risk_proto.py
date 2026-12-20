"""把 /tmp/risk_score_proto.json 渲染成与参考图同风格的深色走势图 HTML（方案 A/B/C 对比）。"""
import json
import os
import shutil

with open("/tmp/risk_score_proto.json", encoding="utf-8") as f:
    payload = json.load(f)

view = payload["view"]

def js(v):
    return "null" if v is None else str(v)

dates_js = json.dumps(view["dates"])
ser = {k: ",".join(js(v) for v in view[k]) for k in ("risk", "risk_b", "risk_c", "breadth", "sh_close")}

def panel(div_id, title, risk_data, color):
    return f"""
<div id="t{div_id}" style="padding:14px 20px 2px;font-size:14px;font-weight:600">{title}</div>
<div id="{div_id}" style="width:1060px;height:430px;"></div>
<script>
const d{div_id} = {dates_js};
const r{div_id} = [{risk_data}];
const s{div_id} = [{ser['sh_close']}];
const c{div_id} = echarts.init(document.getElementById('{div_id}'), 'dark');
c{div_id}.setOption({{
  backgroundColor: '#161b22',
  legend: {{ data: ['风险', '市场宽度', '上证指数'], top: 4, textStyle: {{ fontSize: 12 }} }},
  grid: {{ left: 56, right: 64, top: 36, bottom: 30 }},
  tooltip: {{
    trigger: 'axis', confine: true,
    backgroundColor: 'rgba(15,20,30,0.95)', borderColor: 'rgba(255,255,255,0.15)',
    textStyle: {{ color: '#e2e8f0', fontSize: 12 }},
  }},
  xAxis: {{ type: 'category', data: d{div_id}, axisLabel: {{ fontSize: 11 }} }},
  yAxis: [
    {{ type: 'value', min: 0, max: 100, splitLine: {{ lineStyle: {{ opacity: 0.15 }} }} }},
    {{ type: 'value', scale: true, axisLabel: {{ fontSize: 11 }}, splitLine: {{ show: false }} }},
  ],
  series: [
    {{ name: '风险', type: 'line', data: r{div_id}, yAxisIndex: 0, showSymbol: false,
       lineStyle: {{ width: 1.6, color: '{color}' }}, itemStyle: {{ color: '{color}' }} }},
    {{ name: '市场宽度', type: 'line', data: breadth_arr, yAxisIndex: 0, showSymbol: false,
       lineStyle: {{ width: 1.6, color: '#fbbf24' }}, itemStyle: {{ color: '#fbbf24' }} }},
    {{ name: '上证指数', type: 'line', data: s{div_id}, yAxisIndex: 1, showSymbol: false,
       lineStyle: {{ width: 1.4, color: '#94a3b8', opacity: 0.9 }}, itemStyle: {{ color: '#94a3b8' }} }},
  ],
}});
</script>"""

breadth_arr = [js(v) for v in view["breadth"]]
meta = payload["meta"]
html = f"""<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="utf-8">
<script src="echarts.min.js"></script>
<script>const breadth_arr = [{','.join(breadth_arr)}];</script>
<style>
  body {{ margin:0; background:#0d1117; font-family:-apple-system,'PingFang SC',sans-serif; color:#e2e8f0; }}
</style>
</head>
<body>
{panel('c', f"方案C：红线=指数自身 RiskScore trend_win={meta['trend_win']}·百分位窗{meta['th_roll']}/{meta['vol_roll']}/{meta['dd_roll']}｜黄线={meta['outperform_win']}日跑赢指数家数占比", ser['risk_c'], '#f43f5e')}
{panel('b', f"方案B：市场级中位数 → 市场级 {meta['roll_window']} 日时序百分位（波动更大）", ser['risk_b'], '#ef4444')}
{panel('a', f"方案A：逐股 {meta['roll_window']} 日滚动百分位 → 截面均值（平滑）", ser['risk'], '#fb7185')}
</body>
</html>
"""

out_dir = "/Users/justingao/WorkBuddy/2026-11-29-14-31-23"
src = "/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/node_modules/echarts/dist/echarts.min.js"
with open(os.path.join(out_dir, "risk_score_proto.html"), "w", encoding="utf-8") as f:
    f.write(html)
shutil.copy(src, os.path.join(out_dir, "echarts.min.js"))
print("HTML 已生成:", os.path.join(out_dir, "risk_score_proto.html"))
