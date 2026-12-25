import type React from 'react';
import { useEffect, useRef, useState } from 'react';
import * as echarts from 'echarts/core';
import { LineChart, ScatterChart } from 'echarts/charts';
import {
  GridComponent,
  LegendComponent,
  MarkLineComponent,
  TooltipComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import apiClient from '../api';
import { AppPage } from '../components/common';

echarts.use([
  LineChart,
  ScatterChart,
  GridComponent,
  LegendComponent,
  TooltipComponent,
  MarkLineComponent,
  CanvasRenderer,
]);

/** 9·24 启动后横向拉伸倍数（启动前 -150~0 保持原刻度），与生成脚本口径一致 */
const STRETCH_K = 1.154;

type OverlayPoint = { t: number; date: string; close: number; pct: number };
type OverlayEvent = { name: string; date: string; t: number; close: number };
type OverlayWindow = {
  key: string;
  name: string;
  color: string;
  event_date: string;
  points: OverlayPoint[];
  events: OverlayEvent[];
};
type OverlayStats = {
  win519_days: number;
  win924_days: number;
  start519: number;
  start924: number;
  peak519: OverlayPoint;
  peak924: OverlayPoint;
  last924: OverlayPoint;
};
type OverlayResponse = {
  as_of: string;
  total_days: number;
  windows: OverlayWindow[];
  stats: OverlayStats;
};

const fmtDate = (d: string) => d; // 后端已返回 YYYY-MM-DD

const MarketOverlayPage: React.FC = () => {
  const chartRef = useRef<HTMLDivElement>(null);
  const chartInstanceRef = useRef<echarts.ECharts | null>(null);
  const [data, setData] = useState<OverlayResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    let alive = true;
    setLoading(true);
    apiClient
      .get<OverlayResponse>('/api/v1/market/index-overlay')
      .then((resp) => {
        if (!alive) return;
        setData(resp.data);
        setError(null);
      })
      .catch((e) => {
        if (!alive) return;
        setError(e?.response?.data?.detail?.message || e?.message || '加载失败');
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, []);

  // 渲染图表：按启动日对齐，双轴真实点位（无归一化），9·24 启动后横向拉伸
  useEffect(() => {
    if (!data || !chartRef.current) return;
    const win519 = data.windows.find((w) => w.key === '519');
    const win924 = data.windows.find((w) => w.key === '924');
    if (!win519 || !win924) return;

    const stretch = (t: number) => (t <= 0 ? t : Math.round(t * STRETCH_K * 10) / 10);

    const toLineData = (win: OverlayWindow, applyStretch: boolean) =>
      win.points.map((p) => [
        applyStretch ? stretch(p.t) : p.t,
        p.close,
        p.date,
        p.pct,
        p.t,
      ]);

    const toMarkData = (win: OverlayWindow, applyStretch: boolean) =>
      win.events.map((e) => ({
        value: [applyStretch ? stretch(e.t) : e.t, e.close],
        name: e.name,
        date: e.date,
        close: e.close,
        t: e.t,
      }));

    const maxT924 = win924.points.length ? win924.points[win924.points.length - 1].t : 0;
    const xMax = Math.max(1500, stretch(maxT924));
    // 图例名称中的拉伸系数跟随前端 STRETCH_K，避免与后端静态名称脱节
    const name924 = `9·24 行情（2024-09-24，横向拉伸×${STRETCH_K}）`;
    const displayName = (win: OverlayWindow) => (win.key === '924' ? name924 : win.name);

    const mkScatter = (win: OverlayWindow, applyStretch: boolean) => ({
      name: `${win.key} 事件`,
      type: 'scatter' as const,
      yAxisIndex: win.key === '519' ? 0 : 1,
      symbolSize: 8,
      itemStyle: { color: win.color, borderColor: '#fff', borderWidth: 1 },
      data: toMarkData(win, applyStretch),
      label: {
        show: true,
        fontSize: 10,
        color: win.color,
        position: 'top' as const,
        formatter: (p: { name: string; data: { date: string; close: number } }) =>
          `${p.name}\n${p.data.date} · ${p.data.close}`,
      },
    });

    const mkLine = (win: OverlayWindow, applyStretch: boolean) => ({
      name: displayName(win),
      type: 'line' as const,
      yAxisIndex: win.key === '519' ? 0 : 1,
      showSymbol: false,
      symbolSize: 6,
      lineStyle: { width: 2.2, color: win.color },
      itemStyle: { color: win.color },
      emphasis: { focus: 'series' as const },
      data: toLineData(win, applyStretch),
      markLine: {
        silent: true,
        symbol: 'none',
        data: [{ xAxis: 0 }],
        lineStyle: { color: '#5a6478', type: 'dashed' },
        label: { formatter: '启动日 T0', color: '#8b93a7', fontSize: 10, position: 'start' },
      },
    });

    const option: echarts.EChartsCoreOption = {
      backgroundColor: 'transparent',
      textStyle: { color: '#aab2c5' },
      grid: { left: 56, right: 88, top: 46, bottom: 56 },
      legend: {
        top: 8,
        textStyle: { color: '#aab2c5', fontSize: 12 },
        data: [displayName(win519), displayName(win924)],
      },
      tooltip: {
        trigger: 'axis',
        backgroundColor: '#1a1e2b',
        borderColor: '#2a3040',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        formatter: (params: unknown) => {
          const list = (Array.isArray(params) ? params : [params]) as Array<{
            seriesType: string;
            seriesName: string;
            marker: string;
            color: string;
            value: [number, number, string, number, number];
          }>;
          const lines = list.filter((p) => p.seriesType === 'line');
          if (!lines.length) return '';
          let html = '';
          for (const p of lines) {
            const t = p.value[4];
            const pct = Number(p.value[3]);
            html += `<div style="margin-top:3px">${p.marker} ${p.seriesName.split('（')[0]}：`
              + `<b style="color:${p.color}">${p.value[1]} 点</b>`
              + ` <span style="color:#8b93a7">（${p.value[2]} · T${t >= 0 ? '+' : ''}${t} · 较基准 ${pct >= 0 ? '+' : ''}${pct.toFixed(1)}%）</span></div>`;
          }
          return html;
        },
      },
      xAxis: {
        type: 'value',
        min: -150,
        max: xMax,
        name: '交易日偏移（T）',
        nameLocation: 'middle',
        nameGap: 30,
        nameTextStyle: { color: '#8b93a7', fontSize: 11 },
        axisLabel: {
          color: '#8b93a7',
          fontSize: 11,
          formatter: (v: number) => (v === 0 ? 'T0' : v > 0 ? `+${v}` : `${v}`),
        },
        splitLine: { show: true, lineStyle: { color: '#1c2130' } },
      },
      yAxis: [
        {
          type: 'value',
          name: '5·19 点位',
          nameTextStyle: { color: '#f59e0b', fontSize: 11 },
          scale: true,
          axisLabel: { color: '#f59e0b', fontSize: 11 },
          axisLine: { show: true, lineStyle: { color: '#f59e0b55' } },
          splitLine: { show: true, lineStyle: { color: '#1c2130' } },
          axisPointer: { label: { backgroundColor: '#f59e0b' } },
        },
        {
          type: 'value',
          name: '9·24 点位',
          nameTextStyle: { color: '#38bdf8', fontSize: 11 },
          scale: true,
          axisLabel: { color: '#38bdf8', fontSize: 11 },
          axisLine: { show: true, lineStyle: { color: '#38bdf855' } },
          splitLine: { show: false },
          axisPointer: { label: { backgroundColor: '#38bdf8' } },
        },
      ],
      series: [mkLine(win519, false), mkLine(win924, true), mkScatter(win519, false), mkScatter(win924, true)],
    };

    const el = chartRef.current;
    const chart = chartInstanceRef.current ?? echarts.init(el);
    chartInstanceRef.current = chart;
    chart.setOption(option, true);

    const onResize = () => chart.resize();
    window.addEventListener('resize', onResize);
    return () => {
      window.removeEventListener('resize', onResize);
    };
  }, [data]);

  useEffect(() => () => {
    chartInstanceRef.current?.dispose();
    chartInstanceRef.current = null;
  }, []);

  const s = data?.stats;

  return (
    <AppPage className="max-w-none px-2 pb-3 md:px-3">
      <div className="flex items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold">行情对比</h1>
          <p className="mt-1 text-xs text-tertiary-text">
            5·19 行情 vs 9·24 行情 · 上证指数双轴真实点位 · 9·24 启动后横向拉伸 ×{STRETCH_K} · 数据截至{' '}
            {data?.as_of ?? '--'}（随交易日自动更新）
          </p>
        </div>
      </div>

      {error ? (
        <div className="mt-4 rounded-xl border border-danger/30 bg-danger/10 px-4 py-3 text-sm text-danger">
          加载失败：{error}
        </div>
      ) : loading && !data ? (
        <div className="mt-4 flex items-center justify-center py-24 text-sm text-tertiary-text">
          加载上证指数全历史…
        </div>
      ) : (
        <>
          <div
            ref={chartRef}
            className="mt-3 w-full rounded-xl border border-border/40 bg-[#0d1017]"
            style={{ height: 560 }}
          />
          {s ? (
            <div className="mt-3 flex flex-wrap gap-3">
              <div className="min-w-[240px] flex-1 rounded-xl border border-border/40 bg-[#12151d] px-4 py-3">
                <h3 className="mb-2 text-[13px] font-medium text-[#f59e0b]">5·19 行情（1999-05-19 启动）</h3>
                <Row label="启动日收盘" value={s.start519} />
                <Row label="窗口内最高" value={`${s.peak519.close}（${fmtDate(s.peak519.date)}）`} />
                <Row label="窗口交易日数" value={s.win519_days} />
              </div>
              <div className="min-w-[240px] flex-1 rounded-xl border border-border/40 bg-[#12151d] px-4 py-3">
                <h3 className="mb-2 text-[13px] font-medium text-[#38bdf8]">9·24 行情（2024-09-24 启动）</h3>
                <Row label="启动日收盘" value={s.start924} />
                <Row label="窗口内最高" value={`${s.peak924.close}（${fmtDate(s.peak924.date)}）`} />
                <Row
                  label={`最新收盘（${fmtDate(s.last924.date)}）`}
                  value={`${s.last924.close}（${s.last924.pct >= 0 ? '+' : ''}${s.last924.pct.toFixed(1)}%）`}
                />
                <Row label="横向拉伸因子" value={`×${STRETCH_K}`} />
              </div>
            </div>
          ) : null}
        </>
      )}
    </AppPage>
  );
};

const Row: React.FC<{ label: string; value: string | number }> = ({ label, value }) => (
  <div className="flex items-center justify-between py-[3px] text-xs tabular-nums text-[#aab2c5]">
    <span>{label}</span>
    <b className="font-medium text-[#e2e8f0]">{value}</b>
  </div>
);

export default MarketOverlayPage;
