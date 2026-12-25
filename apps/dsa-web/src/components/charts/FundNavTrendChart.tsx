import type React from 'react';
import { useEffect, useMemo, useRef, useState } from 'react';
import * as echarts from 'echarts/core';
import { LineChart } from 'echarts/charts';
import { GridComponent, TooltipComponent, DataZoomComponent } from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import { Loader2 } from 'lucide-react';
import { fetchFundNavHistory, type FundNavHistoryResponse } from '../../api/publicFund';

echarts.use([CanvasRenderer, LineChart, GridComponent, TooltipComponent, DataZoomComponent]);

const UP = '#ef4444';
const DOWN = '#22c55e';
const NAV_COLOR = '#38bdf8';

// 客户端缓存：避免重复展开同一基金时重复请求
const navHistoryCache = new Map<string, FundNavHistoryResponse>();

type AxisBounds = {
  baseNav: number;
  navMin: number;
  navMax: number;
  navInterval: number;
  navDecimals: number;
  pctMin: number;
  pctMax: number;
  pctStep: number;
  pctDecimals: number;
};

/** 把粗略步长归整到 1/2/5×10^n，保证右轴百分比刻度整齐 */
function niceStep(raw: number): number {
  if (!Number.isFinite(raw) || raw <= 0) return 1;
  const mag = Math.pow(10, Math.floor(Math.log10(raw)));
  const norm = raw / mag;
  const factor = norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 5 ? 5 : 10;
  return factor * mag;
}

function decimalsForStep(step: number, minDecimals: number): number {
  if (!Number.isFinite(step) || step <= 0) return minDecimals;
  return Math.min(6, Math.max(minDecimals, Math.ceil(-Math.log10(step))));
}

/**
 * 构造左右联动的 Y 轴范围：左轴为复权净值，右轴为相对起始净值（baseNav）的涨跌幅（%）。
 * 两轴按同一比例映射（pct → baseNav * (1 + pct / 100)），保证刻度线严格对齐。
 */
function buildAxisBounds(vals: (number | null)[], baseNav: number): AxisBounds | null {
  let minNav = Infinity;
  let maxNav = -Infinity;
  for (const v of vals) {
    if (v == null || v <= 0) continue;
    if (v < minNav) minNav = v;
    if (v > maxNav) maxNav = v;
  }
  if (!Number.isFinite(minNav) || !Number.isFinite(maxNav)) return null;

  const rawMinPct = (minNav / baseNav - 1) * 100;
  const rawMaxPct = (maxNav / baseNav - 1) * 100;
  const span = Math.max(rawMaxPct - rawMinPct, 0.01);
  const pctStep = niceStep(span / 4);
  const minIdx = Math.floor(rawMinPct / pctStep);
  const maxIdx = Math.ceil(rawMaxPct / pctStep);
  const intervals = Math.max(1, maxIdx - minIdx);
  const pctMin = minIdx * pctStep;
  const pctMax = pctMin + intervals * pctStep;
  const navMin = baseNav * (1 + pctMin / 100);
  const navMax = baseNav * (1 + pctMax / 100);
  const navInterval = (navMax - navMin) / intervals;
  return {
    baseNav,
    navMin,
    navMax,
    navInterval,
    navDecimals: decimalsForStep(navInterval, 2),
    pctMin,
    pctMax,
    pctStep,
    pctDecimals: decimalsForStep(pctStep, 0),
  };
}

function formatPct(v: number, decimals: number): string {
  const rounded = Number(v.toFixed(decimals));
  return `${rounded > 0 ? '+' : ''}${rounded.toFixed(decimals)}%`;
}

function buildYAxis(bounds: AxisBounds) {
  return [
    {
      type: 'value' as const,
      min: bounds.navMin,
      max: bounds.navMax,
      interval: bounds.navInterval,
      axisLabel: { formatter: (v: number) => v.toFixed(bounds.navDecimals), fontSize: 11 },
      splitLine: { show: true, lineStyle: { opacity: 0.2 } },
      axisPointer: {
        label: {
          formatter: (params: { value: number | string }) => {
            const v = Number(params.value);
            return Number.isFinite(v) ? v.toFixed(bounds.navDecimals) : '';
          },
        },
      },
    },
    {
      type: 'value' as const,
      position: 'right' as const,
      min: bounds.pctMin,
      max: bounds.pctMax,
      interval: bounds.pctStep,
      axisLabel: { formatter: (v: number) => formatPct(v, bounds.pctDecimals), fontSize: 11 },
      splitLine: { show: false },
      axisPointer: {
        label: {
          formatter: (params: { value: number | string }) => {
            const v = Number(params.value);
            return Number.isFinite(v) ? formatPct(v, bounds.pctDecimals) : '';
          },
        },
      },
    },
  ];
}

/** 基金净值走势（展开行）：复权净值曲线 + 当日涨跌 tooltip */
const FundNavTrendChart: React.FC<{ tsCode: string; fundName?: string | null }> = ({ tsCode, fundName }) => {
  const containerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<echarts.ECharts | null>(null);
  const [data, setData] = useState<FundNavHistoryResponse | null>(navHistoryCache.get(tsCode) ?? null);
  const [isLoading, setIsLoading] = useState(!navHistoryCache.has(tsCode));
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const cached = navHistoryCache.get(tsCode);
    if (cached) {
      setData(cached);
      setIsLoading(false);
      setError(null);
      return;
    }
    let alive = true;
    setIsLoading(true);
    setError(null);
    fetchFundNavHistory(tsCode)
      .then((d) => {
        navHistoryCache.set(tsCode, d);
        if (alive) setData(d);
      })
      .catch((e) => {
        if (alive) setError(e instanceof Error ? e.message : '加载失败');
      })
      .finally(() => {
        if (alive) setIsLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [tsCode]);

  const { dates, navVals, baseNav, baseDate } = useMemo(() => {
    if (!data || !data.items.length) {
      return { dates: [] as string[], navVals: [] as (number | null)[], baseNav: null as number | null, baseDate: '' };
    }
    const ds = data.items.map((p) => p.nav_date);
    // 曲线用复权净值（分红再投资口径连续），缺失处退化单位净值
    const vals = data.items.map((p) => p.adj_nav ?? p.unit_nav ?? null);
    const baseIdx = vals.findIndex((v) => v != null && v > 0);
    return {
      dates: ds,
      navVals: vals,
      baseNav: baseIdx >= 0 ? vals[baseIdx] : null,
      baseDate: baseIdx >= 0 ? ds[baseIdx] : '',
    };
  }, [data]);

  // 全区间坐标范围（右轴以首个有效净值为 0%，滚轮缩放时按可视区间重算）
  const fullBounds = useMemo(
    () => (baseNav != null ? buildAxisBounds(navVals, baseNav) : null),
    [navVals, baseNav],
  );

  // 最大回撤统计：遍历复权净值序列跟踪运行高点，回撤 = (现值 − 高点) / 高点，取最深处的 高点→低点 区间
  const mddInfo = useMemo(() => {
    if (!navVals.length) return null;
    let peak = -Infinity;
    let peakIdx = 0;
    let mdd = 0; // 负分数（如 -0.2345）
    let peakI = 0;
    let troughI = 0;
    for (let i = 0; i < navVals.length; i++) {
      const v = navVals[i];
      if (v == null || v <= 0) continue;
      if (v >= peak) { peak = v; peakIdx = i; }
      else {
        const dd = (v - peak) / peak;
        if (dd < mdd) { mdd = dd; peakI = peakIdx; troughI = i; }
      }
    }
    if (mdd >= 0) return null;
    return { pct: mdd * 100, peakDate: dates[peakI], troughDate: dates[troughI], peakIdx: peakI, troughIdx: troughI };
  }, [dates, navVals]);

  const option = useMemo(() => {
    if (!data || !data.items.length) return null;
    const pctByDate = new Map(data.items.map((p) => [p.nav_date, p.pct]));
    const unitByDate = new Map(data.items.map((p) => [p.nav_date, p.unit_nav]));
    const accumByDate = new Map(data.items.map((p) => [p.nav_date, p.accum_nav]));
    const adjByDate = new Map(data.items.map((p) => [p.nav_date, p.adj_nav]));
    const relPctByDate = new Map(data.items.map((p, i) => {
      const v = navVals[i];
      return [p.nav_date, baseNav != null && v != null && v > 0 ? (v / baseNav - 1) * 100 : null];
    }));

    return {
      grid: { left: 56, right: 56, top: 26, bottom: 40 },
      tooltip: {
        trigger: 'axis',
        confine: true,
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(255,255,255,0.15)',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        axisPointer: { type: 'cross', label: { backgroundColor: '#334155' } },
        formatter: (params: { axisValueLabel?: string }[]) => {
          const d = params[0]?.axisValueLabel;
          if (!d) return '';
          const pct = pctByDate.get(d);
          const relPct = relPctByDate.get(d);
          const row = (name: string, v: number | null | undefined) =>
            `<div style="display:flex;justify-content:space-between;gap:16px;font-family:monospace;font-size:11px;line-height:1.7"><span style="color:#94a3b8">${name}</span><span style="font-weight:600">${v == null ? '--' : v.toFixed(4)}</span></div>`;
          const pctRow = (name: string, p: number | null | undefined) => (p == null
            ? ''
            : `<div style="display:flex;justify-content:space-between;gap:16px;font-family:monospace;font-size:11px;line-height:1.7"><span style="color:#94a3b8">${name}</span><span style="color:${p >= 0 ? UP : DOWN};font-weight:600">${p >= 0 ? '+' : ''}${p.toFixed(2)}%</span></div>`);
          return `<div style="font-weight:600;margin-bottom:2px">${d}</div>`
            + pctRow('当日涨跌', pct)
            + pctRow('较起点', relPct)
            + row('复权净值', adjByDate.get(d))
            + row('累计净值', accumByDate.get(d))
            + row('单位净值', unitByDate.get(d));
        },
      },
      xAxis: { type: 'category', data: dates, boundaryGap: false, axisLabel: { fontSize: 11 } },
      yAxis: fullBounds
        ? buildYAxis(fullBounds)
        : {
            type: 'value' as const,
            scale: true,
            axisLabel: { formatter: (v: number) => v.toFixed(2), fontSize: 11 },
            splitLine: { show: true, lineStyle: { opacity: 0.2 } },
          },
      dataZoom: [{ type: 'inside' }],
      series: [
        {
          name: '复权净值',
          type: 'line',
          data: navVals,
          showSymbol: false,
          smooth: 0.3,
          lineStyle: { width: 1.6, color: NAV_COLOR },
          itemStyle: { color: NAV_COLOR },
          areaStyle: {
            color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
              { offset: 0, color: 'rgba(56,189,248,0.22)' },
              { offset: 1, color: 'rgba(56,189,248,0.02)' },
            ]),
          },
          markArea: mddInfo
            ? {
                silent: false,
                itemStyle: { color: 'rgba(239,68,68,0.10)' },
                label: {
                  show: true,
                  position: 'insideTop',
                  fontSize: 10,
                  color: UP,
                  formatter: `最大回撤 ${mddInfo.pct.toFixed(2)}%`,
                },
                data: [[{ xAxis: dates[mddInfo.peakIdx] }, { xAxis: dates[mddInfo.troughIdx] }]],
              }
            : undefined,
          markPoint: mddInfo
            ? {
                silent: true,
                symbol: 'circle',
                symbolSize: 7,
                itemStyle: { color: UP, borderColor: '#fff', borderWidth: 1 },
                label: {
                  show: true,
                  position: 'bottom',
                  fontSize: 10,
                  fontWeight: 600,
                  color: UP,
                  formatter: `${mddInfo.pct.toFixed(2)}%`,
                },
                data: [{ coord: [dates[mddInfo.troughIdx], navVals[mddInfo.troughIdx]] }],
              }
            : undefined,
        },
      ],
    };
  }, [data, dates, navVals, baseNav, fullBounds, mddInfo]);

  // 挂载图表：容器为条件渲染（加载中不渲染），必须在 option 就绪且容器挂载后再初始化；
  // 否则首次加载时 useLayoutEffect 先于容器渲染执行，chartRef 恒为 null，图区空白
  useEffect(() => {
    const el = containerRef.current;
    if (!option || !el) return undefined;
    const chart = echarts.getInstanceByDom(el) || echarts.init(el);
    chartRef.current = chart;
    chart.setOption(option, { notMerge: true });

    // 滚轮缩放时按可视区间重算 Y 轴范围：保留原来纵轴自适应缩放的手感，
    // 右轴仍以首个净值点为 0% 基准。
    let handleDataZoom: (() => void) | null = null;
    if (baseNav != null && navVals.length > 1) {
      handleDataZoom = () => {
        const rawDz = chart.getOption().dataZoom as unknown;
        const dzList = Array.isArray(rawDz) ? rawDz : rawDz ? [rawDz] : [];
        const dz = dzList[0] as { start?: number; end?: number } | undefined;
        if (!dz) return;
        const last = navVals.length - 1;
        const startPct = typeof dz.start === 'number' ? dz.start : 0;
        const endPct = typeof dz.end === 'number' ? dz.end : 100;
        const startIdx = Math.max(0, Math.min(last, Math.floor((startPct / 100) * last)));
        const endIdx = Math.max(startIdx, Math.min(last, Math.ceil((endPct / 100) * last)));
        const bounds = buildAxisBounds(navVals.slice(startIdx, endIdx + 1), baseNav);
        if (bounds) chart.setOption({ yAxis: buildYAxis(bounds) });
      };
      chart.on('dataZoom', handleDataZoom);
    }

    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(el);
    return () => {
      if (handleDataZoom) chart.off('dataZoom', handleDataZoom);
      observer.disconnect();
    };
  }, [option, baseNav, navVals]);

  const latest = data?.items[data.items.length - 1];

  return (
    <div className="rounded-lg border border-tertiary-text/10 bg-black/10 px-3 py-2">
      <div className="mb-1 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-secondary-text">
        <span className="font-medium text-foreground">净值走势</span>
        {fundName && <span>{fundName}</span>}
        <span className="font-mono">{tsCode}</span>
        {latest && (
          <span>
            最新净值日 <span className="font-mono">{latest.nav_date}</span>
            {latest.pct != null && (
              <span className="ml-1 font-mono" style={{ color: latest.pct >= 0 ? UP : DOWN }}>
                {latest.pct >= 0 ? '+' : ''}{latest.pct.toFixed(2)}%
              </span>
            )}
          </span>
        )}
        {mddInfo && (
          <span>
            最大回撤 <span className="font-mono font-medium" style={{ color: UP }}>{mddInfo.pct.toFixed(2)}%</span>
            <span className="font-mono text-tertiary-text">（{mddInfo.peakDate} → {mddInfo.troughDate}）</span>
          </span>
        )}
        <span className="text-tertiary-text">
          曲线为复权净值（分红再投资口径）· 右轴为相对起始净值涨跌幅（{baseDate ? `${baseDate} = 0%` : '起始点 = 0%'}）· 红色背景=最大回撤区间（段高点→段低点）· 滚轮缩放 · 悬浮显示当日涨跌、较起点与三类净值
        </span>
        {isLoading && <Loader2 className="h-3 w-3 animate-spin" />}
      </div>
      {error ? (
        <div className="py-3 text-xs text-tertiary-text">净值走势加载失败：{error}</div>
      ) : isLoading && !data ? (
        <div className="flex items-center justify-center py-8 text-xs text-secondary-text">
          <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
          加载净值走势…
        </div>
      ) : !data || data.items.length === 0 ? (
        <div className="py-3 text-xs text-tertiary-text">该基金暂无净值记录</div>
      ) : (
        <div ref={containerRef} className="h-[240px] w-full" />
      )}
    </div>
  );
};

export default FundNavTrendChart;
