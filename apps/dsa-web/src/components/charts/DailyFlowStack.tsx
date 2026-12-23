import React, { useEffect, useRef, useState } from 'react';
import * as echarts from 'echarts/core';
import { BarChart, LineChart } from 'echarts/charts';
import {
  DataZoomComponent,
  GridComponent,
  LegendComponent,
  TooltipComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import { Loader2 } from 'lucide-react';
import {
  fetchEtfFlowBoard,
  fetchEtfThemeBoard,
  type EtfFlowBoardResponse,
} from '../../api/publicFund';

echarts.use([
  BarChart,
  LineChart,
  GridComponent,
  LegendComponent,
  TooltipComponent,
  DataZoomComponent,
  CanvasRenderer,
]);

// 分类配色（按列序循环取用）
const PALETTE = [
  '#facc15', '#38bdf8', '#34d399', '#f97316', '#a78bfa', '#ef4444',
  '#4ade80', '#22d3ee', '#f472b6', '#eab308', '#94a3b8', '#fb7185',
  '#60a5fa', '#fdba74', '#c084fc', '#2dd4bf', '#fde047', '#818cf8',
  '#a3e635', '#f43f5e', '#0ea5e9', '#fb923c', '#4ade80', '#64748b',
];

const fmtYi = (v: number): string => `${v > 0 ? '+' : ''}${v.toFixed(1)} 亿`;

// tooltip 数值着色：净流入（正）红、净流出（负）绿
const fmtYiColored = (v: number): string =>
  `<span style="color:${v > 0 ? '#ef4444' : v < 0 ? '#22c55e' : '#e2e8f0'}">${fmtYi(v)}</span>`;

/** 资金看板顶部：宽基 / 行业主题 ETF 每日净流入按分类堆积柱状图 + 区间累计白线 */
const DailyFlowStack: React.FC<{ kind?: 'base' | 'theme' }> = ({ kind = 'base' }) => {
  const isTheme = kind === 'theme';
  const [range, setRange] = useState<'1y' | '3y'>('1y');
  const rangeLabel = range === '3y' ? '近3年' : '近一年';
  const title = isTheme
    ? `行业主题 ETF 每日净买入按行业堆积 · 白线=${rangeLabel}累计`
    : `全市场宽基 ETF 每日净买入按指数堆积 · 白线=${rangeLabel}累计`;
  const [data, setData] = useState<EtfFlowBoardResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [err, setErr] = useState<string | null>(null);
  const chartRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setErr(null);
    (isTheme ? fetchEtfThemeBoard : fetchEtfFlowBoard)(range === '3y' ? 730 : 260)
      .then((resp) => {
        if (!cancelled) setData(resp);
      })
      .catch((e: unknown) => {
        if (!cancelled) setErr(e instanceof Error ? e.message : String(e));
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [isTheme, range]);

  useEffect(() => {
    if (!chartRef.current || !data) return;
    const cats = data.cols.filter((c) => c !== '汇总');
    // 升序：当前范围全部数据，白线累计从窗口首日起算
    const rowsAsc = [...data.rows].reverse();
    if (rowsAsc.length === 0) return;
    const dates = rowsAsc.map((r) => r.date);
    // 当日合计 = 各分类非空差值之和（口径同看板汇总列）
    const totals = rowsAsc.map((r) =>
      Math.round(
        r.vals.slice(0, cats.length).reduce((a, v) => (v != null ? a + v : a), 0) * 10,
      ) / 10,
    );
    let cum = 0;
    const cums = totals.map((t) => (cum = Math.round((cum + t) * 10) / 10));

    const chart = echarts.init(chartRef.current);
    chart.setOption({
      legend: {
        type: 'scroll',
        top: 0,
        itemWidth: 12,
        itemHeight: 8,
        textStyle: { color: '#cbd5e1', fontSize: 11 },
        pageIconColor: '#94a3b8',
        pageTextStyle: { color: '#94a3b8' },
      },
      grid: { left: 58, right: 62, top: 68, bottom: 46 },
      tooltip: {
        trigger: 'axis',
        confine: true,
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(255,255,255,0.15)',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        formatter: (params: unknown) => {
          const idx = (params as { dataIndex: number }[])[0]?.dataIndex ?? 0;
          // axis 触发时 p.name 是类目值（日期），系列名要用 p.seriesName
          const items = (params as { marker: string; seriesName: string; value: number }[]).filter(
            (p) => p.seriesName !== '累计' && p.value != null && p.value !== 0,
          );
          const lines = items.map(
            (p) => `<div>${p.marker}${p.seriesName}：${fmtYiColored(p.value)}</div>`,
          );
          lines.push(
            `<div style="margin-top:4px;font-weight:600">当日合计：${fmtYiColored(totals[idx])}</div>`,
            `<div style="font-weight:600">${rangeLabel}累计：${fmtYiColored(cums[idx])}</div>`,
          );
          return `<div style="font-weight:600;margin-bottom:4px">${dates[idx]}</div>${lines.join('')}`;
        },
      },
      xAxis: {
        type: 'category',
        data: dates,
        axisLabel: { color: '#94a3b8', fontSize: 10 },
        axisLine: { lineStyle: { color: 'rgba(255,255,255,0.15)' } },
        axisTick: { show: false },
      },
      yAxis: [
        {
          type: 'value',
          name: '当日净流入(亿元)',
          nameGap: 12,
          nameTextStyle: { color: '#94a3b8', fontSize: 10, align: 'left' },
          axisLabel: { color: '#94a3b8', fontSize: 10 },
          splitLine: { lineStyle: { color: 'rgba(255,255,255,0.06)' } },
        },
        {
          type: 'value',
          name: '累计(亿元)',
          nameGap: 12,
          nameTextStyle: { color: '#94a3b8', fontSize: 10, align: 'right' },
          axisLabel: { color: '#94a3b8', fontSize: 10 },
          splitLine: { show: false },
        },
      ],
      dataZoom: [
        { type: 'inside', start: 0, end: 100 },
        {
          type: 'slider',
          height: 16,
          bottom: 8,
          borderColor: 'rgba(255,255,255,0.15)',
          textStyle: { color: '#94a3b8', fontSize: 10 },
        },
      ],
      series: [
        ...cats.map((c, i) => ({
          name: c,
          type: 'bar' as const,
          stack: 'flow',
          data: rowsAsc.map((r) => r.vals[i] ?? 0),
          barMaxWidth: 6,
          itemStyle: { color: PALETTE[i % PALETTE.length] },
        })),
        {
          name: '累计',
          type: 'line' as const,
          yAxisIndex: 1,
          data: cums,
          symbol: 'none',
          lineStyle: { color: '#f8fafc', width: 1.6 },
          z: 10,
        },
      ],
    });
    const onResize = () => chart.resize();
    window.addEventListener('resize', onResize);
    return () => {
      window.removeEventListener('resize', onResize);
      chart.dispose();
    };
  }, [data, rangeLabel]);

  return (
    <div className="rounded-lg border border-white/10 bg-black/20 p-3">
      <div className="flex items-center justify-between">
        <h3 className="text-sm font-semibold text-foreground">{title}</h3>
        <div className="flex overflow-hidden rounded-md border border-white/10">
          {([['1y', '近一年'], ['3y', '近3年']] as const).map(([v, label]) => (
            <button
              key={v}
              onClick={() => setRange(v)}
              className="px-2.5 py-1 text-xs"
              style={{
                color: range === v ? '#e2e8f0' : '#94a3b8',
                background: range === v ? 'rgba(255,255,255,0.12)' : 'transparent',
              }}
            >
              {label}
            </button>
          ))}
        </div>
      </div>
      {loading && !data ? (
        <div className="flex h-64 items-center justify-center text-secondary-text">
          <Loader2 className="mr-2 h-5 w-5 animate-spin" />
          堆积图数据加载中…
        </div>
      ) : err ? (
        <div className="mt-2 rounded-lg border border-red-500/30 bg-red-500/10 px-3 py-2 text-sm text-red-400">
          加载失败：{err}
        </div>
      ) : (
        <div ref={chartRef} style={{ height: 380, marginTop: 4 }} />
      )}
    </div>
  );
};

export default DailyFlowStack;
