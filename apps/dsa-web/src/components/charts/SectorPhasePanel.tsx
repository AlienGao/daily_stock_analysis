import type React from 'react';
import { Fragment, useEffect, useMemo, useRef, useState } from 'react';
import { Input, Segmented, Select, Tooltip } from 'antd';
import * as echarts from 'echarts/core';
import { BarChart, LineChart } from 'echarts/charts';
import { GridComponent, LegendComponent, MarkPointComponent, TooltipComponent } from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import {
  fetchSectorPhases,
  type SectorHeatItem,
  type SectorLeader,
  type SectorPhasesResponse,
  type SectorPriceItem,
  type SectorRotationDay,
} from '../../api/sectorPhase';

echarts.use([LineChart, BarChart, GridComponent, LegendComponent, MarkPointComponent, TooltipComponent, CanvasRenderer]);

export const STAGES: string[] = ['启动期', '持续走强', '高潮期', '退潮期', '观察中', '资料不足'];
export const STAGE_COLORS: Record<string, string> = {
  启动期: '#ffb99f',
  持续走强: '#ff858a',
  高潮期: '#ff6369',
  退潮期: '#4ade80',
  观察中: '#94a3b8',
  未上榜: '#64748b',
  资料不足: '#475569',
};
export const STAGE_BG: Record<string, string> = {
  启动期: 'rgba(255,185,159,0.20)',
  持续走强: 'rgba(255,133,138,0.24)',
  高潮期: 'rgba(255,99,105,0.32)',
  退潮期: 'rgba(74,222,128,0.22)',
  观察中: 'rgba(148,163,184,0.09)',
  未上榜: 'rgba(148,163,184,0.04)',
  资料不足: 'rgba(148,163,184,0.05)',
};
export const STAGE_CHAR: Record<string, string> = {
  启动期: '启',
  持续走强: '续',
  高潮期: '高',
  退潮期: '退',
  观察中: '·',
  未上榜: '·',
  资料不足: '?',
};

export const C = { blue: '#38bdf8', gold: '#f5b942', violet: '#a78bfa', pos: '#f87171', neg: '#4ade80', flat: '#94a3b8' };
const tone = (v: number | null | undefined) => (!v ? C.flat : v > 0 ? C.pos : C.neg);
export const num = (v: number | null | undefined, d = 2, sign = false) =>
  v == null || !Number.isFinite(v) ? '—' : `${sign && v > 0 ? '+' : ''}${v.toFixed(d)}`;
export const pctText = (v: number | null | undefined, d = 1) => (v == null || !Number.isFinite(v) ? '—' : `${v.toFixed(d)}%`);

export const StageTag: React.FC<{ stage: string }> = ({ stage }) => (
  <span
    className="rounded px-1.5 py-0.5 text-[10px] font-medium whitespace-nowrap"
    style={{ color: STAGE_COLORS[stage] ?? C.flat, background: STAGE_BG[stage] ?? 'transparent' }}
  >
    {stage}
  </span>
);

// 结论句和小字行里的带符号数值按红涨绿跌着色（与参考站 withChanges / chg 一致）
export const HighlightChanges: React.FC<{ text: string }> = ({ text }) => (
  <>
    {text.split(/([+-]\d+(?:\.\d+)?(?:%| pp)?)/g).map((part, i) => {
      if (i % 2 === 1) {
        const v = parseFloat(part);
        if (Number.isFinite(v)) {
          return <span key={i} style={{ color: v > 0 ? C.pos : v < 0 ? C.neg : 'inherit' }}>{part}</span>;
        }
      }
      return <Fragment key={i}>{part}</Fragment>;
    })}
  </>
);

export type MiniSeries = {
  name: string;
  values: (number | null)[];
  color: string;
  bar?: boolean;
  area?: boolean;
  unit?: string;
  decimals?: number;
};

// 参考站外置方形图例：8×8 圆角色块 + 系列名
export const PlotLegend: React.FC<{ series: MiniSeries[] }> = ({ series }) => (
  <div className="mb-2.5 flex flex-wrap items-center gap-x-4 gap-y-1 text-[12px] text-secondary-text">
    {series.map((s) => (
      <span key={s.name} className="inline-flex items-center gap-1.5">
        <i className="inline-block h-2 w-2 rounded-[2px]" style={{ background: s.color }} />
        {s.name}
      </span>
    ))}
  </div>
);

export const MiniPlot: React.FC<{
  days: string[];
  series: MiniSeries[];
  height?: number;
  zero?: boolean;
}> = ({ days, series, height = 187, zero = false }) => {
  const ref = useRef<HTMLDivElement>(null);
  const inst = useRef<echarts.ECharts | null>(null);
  useEffect(() => {
    if (!ref.current) return;
    const chart = echarts.init(ref.current, undefined, { renderer: 'canvas' });
    inst.current = chart;
    const ro = new ResizeObserver(() => chart.resize());
    ro.observe(ref.current);
    return () => { ro.disconnect(); chart.dispose(); inst.current = null; };
  }, []);
  useEffect(() => {
    const chart = inst.current;
    if (!chart) return;
    const isDark = document.documentElement.classList.contains('dark');
    const axisText = isDark ? '#cbd5e1' : '#64748b';
    const gridColor = isDark ? 'rgba(203,213,225,0.14)' : 'rgba(100,116,139,0.18)';
    const cardColor = isDark ? '#191c23' : '#ffffff';

    // 与参考站相同的 12% 上下留白及刻度小数位规则
    const vals = series.flatMap((s) => s.values).filter((v): v is number => v != null && Number.isFinite(v));
    let lo = vals.length ? Math.min(...vals) : 0;
    let hi = vals.length ? Math.max(...vals) : 1;
    if (zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    const pad = (hi - lo || Math.abs(hi) || 1) * 0.12;
    lo -= pad;
    hi += pad;
    if (hi <= lo) hi = lo + 1;
    const decimals = hi - lo > 10 ? 0 : hi - lo > 2 ? 1 : 2;
    const tickStep = Math.max(1, Math.round((days.length - 1) / 5));

    chart.setOption({
      animationDuration: 220,
      grid: { left: 50, right: 12, top: 10, bottom: 24 },
      legend: { show: false },
      tooltip: {
        trigger: 'axis',
        confine: true,
        backgroundColor: 'rgba(33,37,46,0.97)',
        borderColor: '#464c5b',
        borderWidth: 1,
        padding: [10, 14],
        extraCssText: 'box-shadow:0 14px 28px rgba(2,8,17,0.3);border-radius:8px;',
        textStyle: { color: '#e0e3eb', fontSize: 12 },
        axisPointer: { type: 'line', lineStyle: { color: axisText, type: 'dashed', width: 1 } },
        formatter: (raw) => {
          const arr = Array.isArray(raw) ? raw : [raw];
          if (!arr.length) return '';
          const day = days[arr[0].dataIndex] ?? '';
          const rows = arr.map((p) => {
            const cfg = series[p.seriesIndex] ?? series.find((s) => s.name === p.seriesName);
            const v = Array.isArray(p.value) ? Number(p.value[0]) : Number(p.value);
            return `<div style="display:flex;justify-content:space-between;gap:20px;line-height:1.9">` +
              `<span style="color:${cfg?.color ?? p.color}">${p.seriesName}</span>` +
              `<b style="font-weight:700;color:#e0e3eb">${num(v, cfg?.decimals ?? 2)}${cfg?.unit ?? ''}</b></div>`;
          }).join('');
          return `<div style="font-weight:700;font-size:13px;margin-bottom:2px;color:#f1f5f9">${day}</div>${rows}`;
        },
      },
      xAxis: {
        type: 'category',
        data: days.map((d) => d.slice(5)),
        boundaryGap: !!series.find((s) => s.bar),
        axisLine: { lineStyle: { color: 'rgba(100,116,139,0.35)' } },
        axisTick: { show: false },
        axisLabel: {
          color: axisText,
          fontSize: 11,
          interval: (i: number) => i % tickStep === 0 || i === days.length - 1,
        },
      },
      yAxis: {
        type: 'value',
        min: lo,
        max: hi,
        interval: (hi - lo) / 4,
        splitLine: { lineStyle: { color: gridColor, type: 'dashed' } },
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: { color: axisText, fontSize: 11, formatter: (v: number) => v.toFixed(decimals) },
      },
      series: series.map((s) => {
        const lastIdx = s.values.reduce((acc, v, i) => (v != null && Number.isFinite(v) ? i : acc), -1);
        const gradColor = s.color.replace(/^#/, '');
        const toRgba = (alpha: number) => {
          const r = parseInt(gradColor.slice(0, 2), 16);
          const g = parseInt(gradColor.slice(2, 4), 16);
          const b = parseInt(gradColor.slice(4, 6), 16);
          return `rgba(${r},${g},${b},${alpha})`;
        };
        return {
          name: s.name,
          type: s.bar ? 'bar' : 'line',
          data: s.values,
          showSymbol: false,
          symbol: 'circle',
          symbolSize: 7,
          barMaxWidth: 12,
          lineStyle: { color: s.color, width: 2.1 },
          itemStyle: { color: s.color, borderColor: cardColor, borderWidth: 1.5 },
          areaStyle: s.area ? {
            color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
              { offset: 0, color: toRgba(0.20) },
              { offset: 1, color: toRgba(0.008) },
            ]),
          } : undefined,
          markPoint: !s.bar && lastIdx >= 0 ? {
            silent: true,
            symbol: 'circle',
            symbolSize: 7,
            label: { show: false },
            itemStyle: { color: s.color, borderColor: cardColor, borderWidth: 1.5 },
            data: [{ coord: [lastIdx, s.values[lastIdx]] }],
          } : undefined,
          connectNulls: false,
          markLine: zero ? {
            silent: true, symbol: 'none', label: { show: false },
            lineStyle: { color: axisText, opacity: 0.45, width: 1 },
            data: [{ yAxis: 0 }],
          } : undefined,
        };
      }),
    }, true);
  }, [days, series, zero]);
  return <div ref={ref} style={{ width: '100%', height }} />;
};

export const Panel: React.FC<{
  title: React.ReactNode;
  right?: React.ReactNode;
  subtitle?: string;
  children: React.ReactNode;
  largeTitle?: boolean;
}> = ({ title, right, subtitle, children, largeTitle = false }) => (
  <section className="rounded-xl border border-border/50 bg-card/70 p-4">
    <div className="mb-3 flex flex-wrap items-start justify-between gap-2">
      <div>
        <div className={largeTitle ? 'flex items-center gap-2 text-[16px] font-semibold' : 'text-xs font-semibold'}>{title}</div>
        {subtitle ? <div className="mt-0.5 text-[11px] text-secondary-text">{subtitle}</div> : null}
      </div>
      {right}
    </div>
    {children}
  </section>
);

export const SectorPhasePanel: React.FC<{ onJumpToLadder?: (sector: string) => void }> = ({ onJumpToLadder }) => {
  const [data, setData] = useState<SectorPhasesResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [mode, setMode] = useState<'sectors' | 'heat'>('sectors');
  const [stage, setStage] = useState<string>('');
  const [search, setSearch] = useState('');
  const [order, setOrder] = useState<string>('');
  const [metric, setMetric] = useState<string>('phase');
  const [selected, setSelected] = useState<string>('');
  const [selectedDay, setSelectedDay] = useState<string>('');
  const detailRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    let alive = true;
    setLoading(true);
    fetchSectorPhases()
      .then((d) => { if (alive) { setData(d); setError(null); } })
      .catch((e: Error) => { if (alive) setError(e.message); })
      .finally(() => { if (alive) setLoading(false); });
    return () => { alive = false; };
  }, []);

  const rotation = data?.rotation ?? [];
  const last = rotation[rotation.length - 1];
  const days = rotation.map((r) => r.day);
  const activeDay = selectedDay && days.includes(selectedDay) ? selectedDay : (last?.day ?? '');
  const dayIndex = Math.max(0, days.indexOf(activeDay));
  const activeRotation = rotation[dayIndex];
  const activePrev = rotation[dayIndex - 1];
  const price = mode === 'sectors';
  const industries = price
    ? (data?.industries ?? [])
    : (data?.heat_industries ?? data?.industries ?? []);

  const rows = useMemo(() => {
    if (!activeRotation) return [] as string[];
    const items = industries.map((name) => ({ name, info: price ? activeRotation.sectors[name] : activeRotation.heat[name] }));
    const filtered = items.filter(({ name, info }) =>
      (!stage || info?.phase === stage) && name.includes(search.trim())
    );
    const val = (info: SectorPriceItem | SectorHeatItem | undefined, key: string): number => {
      if (!info) return -Infinity;
      const x = (info as unknown as Record<string, unknown>)[key];
      return typeof x === 'number' ? x : -Infinity;
    };
    return filtered.sort((a, b) => {
      if (order === 'name') return a.name.localeCompare(b.name, 'zh');
      if (order) return val(b.info, order) - val(a.info, order);
      if (price) return val(b.info, 'shift5') - val(a.info, 'shift5');
      const rank = (p: string | undefined) => (p === '未上榜' ? 4 : STAGES.indexOf(p ?? '资料不足'));
      return (rank(a.info?.phase) > 3 ? 1 : 0) - (rank(b.info?.phase) > 3 ? 1 : 0) || val(b.info, 'n') - val(a.info, 'n');
    }).map((x) => x.name);
  }, [activeRotation, industries, price, stage, search, order]);

  const activeName = selected && rows.includes(selected) ? selected : rows[0] ?? '';

  // 切换行业或日期格后：更新明细并平滑滚动到下方明细图表
  const selectIndustry = (name: string, day?: string) => {
    setSelected(name);
    if (day) setSelectedDay(day);
    requestAnimationFrame(() => {
      detailRef.current?.scrollIntoView({ behavior: 'smooth', block: 'start' });
    });
  };
  const activeInfo = activeName
    ? (price ? activeRotation?.sectors[activeName] : activeRotation?.heat[activeName])
    : undefined;
  const isLatestDay = activeDay === last?.day;
  const activeLeaders = useMemo(() => {
    if (!isLatestDay || !data?.leaders || !activeName) return [] as SectorLeader[];
    return Object.values(data.leaders)
      .filter((x) => (price
        ? Boolean(x.related) && x.sector === activeName
        : (x.sub_sector ?? x.sector) === activeName))
      .sort((a, b) => b.boards - a.boards || (a.first ?? '99').localeCompare(b.first ?? '99'));
  }, [data, activeName, price, isLatestDay]);

  const cellText = (day: SectorRotationDay, name: string): string => {
    const info = price ? day.sectors[name] : day.heat[name];
    if (!info) return '?';
    if (metric === 'share') return num(info.share, 1);
    if (metric === 'amount') return num((info as SectorPriceItem).amt, 0);
    if (metric === 'counts') return String((info as SectorHeatItem).n);
    return STAGE_CHAR[info.phase] ?? '?';
  };

  const cellTip = (day: SectorRotationDay, name: string): string => {
    const info = price ? day.sectors[name] : day.heat[name];
    if (!info) return `${day.day}　${name}　无可核实记录`;
    if (price) {
      const p = info as SectorPriceItem;
      return `${day.day}　${name}\n${p.phase} · 成交占比 ${num(p.share, 2)}% · 相对基准 ${num(p.relative, 2)} 倍\n${p.reason}`;
    }
    const h = info as SectorHeatItem;
    return `${day.day}　${name}\n${h.phase} · ${h.n} 家 · 连板 ${h.repeat} 家 · 占池 ${pctText(h.share)}\n${h.reason}`;
  };

  const stageCounts = useMemo(() => {
    const items = industries.map((name) => price ? activeRotation?.sectors[name] : activeRotation?.heat[name]);
    return {
      all: items.filter(Boolean).length,
      ...Object.fromEntries(STAGES.map((s) => [s, items.filter((x) => x?.phase === s).length])),
    };
  }, [industries, activeRotation, price]);

  const sortOptions = price
    ? [['', '五日份额增量'], ['share', '成交占比'], ['amt', '成交额'], ['pct', '涨跌幅'], ['name', '行业名称']]
    : [['', '活跃阶段优先'], ['n', '涨停家数'], ['repeat', '连板家数'], ['share', '涨停占比'], ['name', '行业名称']];
  const metricOptions = price
    ? [['phase', '阶段'], ['share', '占比 %'], ['amount', '成交亿']]
    : [['phase', '阶段'], ['share', '占比 %'], ['counts', '涨停家数']];

  if (loading && !data) return <div className="py-20 text-center text-sm text-tertiary-text">加载行业阶段数据…</div>;
  if (error) return <div className="rounded-xl border border-danger/30 bg-danger/10 px-4 py-3 text-sm text-danger">{error}</div>;
  if (!data || !last) return <div className="py-20 text-center text-sm text-tertiary-text">暂无可用数据</div>;

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <Segmented
          size="small"
          value={mode}
          onChange={(v) => { setMode(v as 'sectors' | 'heat'); setMetric('phase'); setOrder(''); setStage(''); setSelected(''); setSelectedDay(''); }}
          options={[{ label: '行业成交阶段', value: 'sectors' }, { label: '涨停热度', value: 'heat' }]}
        />
        <span className="text-[11px] text-tertiary-text">
          观察日 {activeDay}{activeDay !== data.as_of ? '（回看）' : ''} · 最近 {rotation.length} 个交易日 · {price ? `${data.industries.length} 个申万一级行业` : `${industries.length} 个申万二级行业`}
        </span>
      </div>

      <Panel
        title="行业演化"
        subtitle={price
          ? `${data.industries.length} 个申万一级行业按成交份额和相对沪深 300 表现划分阶段。成交份额变化体现行业成交重心转移。`
          : '以涨停池个股按申万二级行业归属观察热度，连板与家数变化刻画接力强度。'}
        right={<span className="rounded bg-sky-500/15 px-1.5 py-0.5 text-[10px] text-sky-400">最近 {rotation.length} 个交易日</span>}
      >
        <div className="mb-2 flex flex-wrap gap-1.5">
          <button type="button" onClick={() => setStage('')}
            className={`rounded-md px-2 py-1 text-[11px] ${stage === '' ? 'bg-primary/20 font-medium text-primary' : 'text-secondary-text hover:bg-hover'}`}>
            全部 {stageCounts.all}
          </button>
          {STAGES.map((s) => (
            <button key={s} type="button" onClick={() => setStage(stage === s ? '' : s)}
              className={`flex items-center gap-1 rounded-md px-2 py-1 text-[11px] ${stage === s ? 'bg-primary/20 font-medium text-primary' : 'text-secondary-text hover:bg-hover'}`}>
              <StageTag stage={s} /> {stageCounts[s] ?? 0}
            </button>
          ))}
        </div>
        <div className="mb-2 flex flex-wrap items-center gap-2">
          <Input
            size="small"
            allowClear
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="搜索行业"
            className="w-40"
          />
          <Select size="small" value={order} onChange={setOrder} options={sortOptions.map(([k, label]) => ({ value: k, label }))} className="w-36" />
          <Segmented size="small" value={metric} onChange={(v) => setMetric(String(v))} options={metricOptions.map(([k, label]) => ({ value: k, label }))} />
        </div>
        <div className="max-h-[610px] overflow-auto" style={{ scrollbarWidth: 'thin' }}>
          <table className="w-full border-collapse text-[11px]">
            <thead>
              <tr className="border-b border-border/50 text-tertiary-text">
                <th className="sticky left-0 top-0 z-30 bg-card px-2 py-1 text-left font-normal">行业</th>
                {rotation.map((d) => (
                  <th key={d.day} className="sticky top-0 z-20 bg-card px-0.5 py-1 text-center font-normal">
                    <button type="button" onClick={() => setSelectedDay(d.day)}
                      className={`rounded px-1 py-0.5 hover:text-primary ${d.day === activeDay ? 'bg-primary/15 font-semibold text-primary' : ''}`}>
                      {d.day.slice(5).replace('-', '/')}
                    </button>
                  </th>
                ))}
                <th className="sticky top-0 z-20 bg-card px-1 py-1 text-center font-normal">本日</th>
                <th className="sticky top-0 z-20 bg-card px-1 py-1 text-center font-normal">上日</th>
                <th className="sticky top-0 z-20 bg-card px-1 py-1 text-right font-normal">{price ? '5日 Δpp' : '家数'}</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((name) => {
                const info = price ? activeRotation.sectors[name] : activeRotation.heat[name];
                const prevInfo = activePrev ? (price ? activePrev.sectors[name] : activePrev.heat[name]) : undefined;
                return (
                  <tr key={name} className="border-b border-border/30 hover:bg-hover/40">
                    <td className="sticky left-0 z-10 bg-card px-2 py-1">
                      <button type="button" onClick={() => selectIndustry(name)}
                        className={`whitespace-nowrap ${activeName === name ? 'font-semibold text-primary' : 'hover:text-primary'}`}>
                        {name}
                      </button>
                    </td>
                    {rotation.map((d) => {
                      const phase = (price ? d.sectors[name] : d.heat[name])?.phase ?? '资料不足';
                      return (
                        <td key={d.day} className="px-0.5 py-1 text-center">
                          <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{cellTip(d, name)}</span>}>
                            <button
                              type="button"
                              onClick={() => selectIndustry(name, d.day)}
                              className={`h-[22px] w-[26px] rounded-[3px] text-[10px] leading-[22px] transition-opacity hover:opacity-80 ${d.day === activeDay ? 'ring-1 ring-primary/60' : ''}`}
                              style={{ color: STAGE_COLORS[phase], background: STAGE_BG[phase] }}
                            >
                              {cellText(d, name)}
                            </button>
                          </Tooltip>
                        </td>
                      );
                    })}
                    <td className="px-1 py-1 text-center"><StageTag stage={info?.phase ?? '资料不足'} /></td>
                    <td className="px-1 py-1 text-center text-tertiary-text">
                      {prevInfo?.phase ? (prevInfo.phase === info?.phase ? '延续' : prevInfo.phase) : '—'}
                    </td>
                    <td className="px-1 py-1 text-right tabular-nums" style={{ color: price ? tone(info?.shift5) : undefined }}>
                      {price ? num((info as SectorPriceItem | undefined)?.shift5, 2, true) : (info as SectorHeatItem | undefined)?.n ?? '—'}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
          {!rows.length ? <div className="py-8 text-center text-xs text-tertiary-text">当日没有符合条件的行业记录。</div> : null}
        </div>
        <p className="mt-2 text-[11px] text-tertiary-text">
          启 · 启动期　续 · 持续走强　高 · 高潮期　退 · 退潮期　浅点 · 观察中或未上榜　? · 资料不足。悬停看当日依据，点击行业或日期格回看当日明细。
        </p>
      </Panel>

      {activeName && activeInfo ? (
        <div ref={detailRef} style={{ scrollMarginTop: 12 }}>
        <Panel
          largeTitle
          title={<span className="flex items-center gap-2">{activeName}<StageTag stage={activeInfo.phase} /></span>}
          right={<span className="rounded bg-[#22324b] px-2 py-0.5 font-mono text-[11px] font-medium text-[#8bbaff]">{activeDay}</span>}
          subtitle="点击矩阵中的行业或日期格可切换明细。"
        >
          <h3 className="text-[15px] font-semibold leading-snug text-foreground">
            <HighlightChanges text={activeInfo.reason} />
          </h3>
          <div className="mb-4 mt-1 text-[12px] text-secondary-text">
            <HighlightChanges text={price ? (() => {
              const p = activeInfo as SectorPriceItem;
              return `成交额 ${num(p.amt, 2)} 亿元 · 成交占比 ${pctText(p.share, 1)} · 当日超额 ${num(p.excess, 2, true)} pp · 五日变化 ${num(p.shift5, 2, true)} pp`;
            })() : (() => {
              const h = activeInfo as SectorHeatItem;
              return `三日涨停路径 ${h.path.join(' → ')} 家 · 当日 ${h.n} 家 · 连板 ${h.repeat} 家 · 占涨停池 ${pctText(h.share)}`;
            })()} />
          </div>
          {(() => {
            const leftSeries: MiniSeries[] = price ? [
              { name: '成交占比', values: rotation.map((d) => d.sectors[activeName]?.share ?? null), color: '#8bbaff', area: true, unit: '%' },
              { name: '前十日中位数', values: rotation.map((d) => d.sectors[activeName]?.base ?? null), color: '#ffac64', unit: '%' },
            ] : [
              { name: '涨停家数', values: rotation.map((d) => d.heat[activeName]?.n ?? null), color: C.pos, bar: true, unit: ' 家', decimals: 0 },
            ];
            const rightSeries: MiniSeries[] = price ? [
              { name: '行业成交额', values: rotation.map((d) => d.sectors[activeName]?.amt ?? null), color: '#bea5ff', area: true, unit: ' 亿元' },
            ] : [
              { name: '占涨停池比例', values: rotation.map((d) => d.heat[activeName]?.share ?? null), color: '#ffac64', area: true, unit: '%' },
            ];
            return (
              <div className="grid gap-4 lg:grid-cols-2">
                <div className="min-w-0"><PlotLegend series={leftSeries} /><MiniPlot days={days} series={leftSeries} /></div>
                <div className="min-w-0"><PlotLegend series={rightSeries} /><MiniPlot days={days} series={rightSeries} /></div>
              </div>
            );
          })()}
          <div className="mt-4 border-t border-border/60 pt-4">
            <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
              <div className="text-[14px] font-semibold">
                {price ? '关联' : '行业'}涨停股{activeLeaders.length ? ` · ${activeLeaders.length} 家` : ''}
              </div>
              {activeLeaders.length ? (
                <button type="button" onClick={() => onJumpToLadder?.(activeName)}
                  className="text-[12px] text-[#f3ca86] hover:underline">
                  筛选涨停梯队 →
                </button>
              ) : null}
            </div>
            {activeLeaders.length ? (
              <div className="overflow-x-auto">
                <table className="w-full whitespace-nowrap text-[12px]">
                  <thead>
                    <tr className="border-b border-border/60 bg-raised/70 text-[11px] font-normal text-tertiary-text">
                      <th className="px-2.5 py-1.5 text-left font-normal">股票</th>
                      <th className="px-2.5 py-1.5 text-right font-normal">所属行业</th>
                      <th className="px-2.5 py-1.5 text-right font-normal">连板</th>
                      <th className="px-2.5 py-1.5 text-right font-normal">首封</th>
                      <th className="px-2.5 py-1.5 text-right font-normal">末封</th>
                      <th className="px-2.5 py-1.5 text-right font-normal">开板</th>
                      <th className="px-2.5 py-1.5 text-right font-normal">换手率</th>
                      <th className="px-2.5 py-1.5 text-right font-normal">成交亿</th>
                      <th className="px-2.5 py-1.5 text-right font-normal">封单亿</th>
                      <th className="px-2.5 py-1.5 text-right font-normal">流通亿</th>
                    </tr>
                  </thead>
                  <tbody>
                    {activeLeaders.map((s) => (
                      <tr key={s.code} className="border-b border-border/30 hover:bg-hover/30">
                        <td className="px-2.5 py-2 text-left">
                          <div className="flex flex-col leading-tight">
                            <span className="font-medium text-[#8bbaff]">{s.name}</span>
                            <span className="text-[11px] text-tertiary-text">{s.code}</span>
                          </div>
                        </td>
                        <td className="px-2.5 py-2 text-right text-secondary-text">{s.sub_sector ?? s.sector ?? '—'}</td>
                        <td className="px-2.5 py-2 text-right">
                          <span className="rounded bg-raised px-1.5 py-0.5 text-[11px] text-secondary-text">{s.boards}板</span>
                        </td>
                        <td className="px-2.5 py-2 text-right tabular-nums text-secondary-text">{s.first ?? '—'}</td>
                        <td className="px-2.5 py-2 text-right tabular-nums text-secondary-text">{s.last ?? '—'}</td>
                        <td className="px-2.5 py-2 text-right tabular-nums text-secondary-text">{num(s.openings, 0)}</td>
                        <td className="px-2.5 py-2 text-right tabular-nums">{pctText(s.turn, 1)}</td>
                        <td className="px-2.5 py-2 text-right tabular-nums">{num(s.amount, 2)}</td>
                        <td className="px-2.5 py-2 text-right tabular-nums">{num(s.seal_amount, 2)}</td>
                        <td className="px-2.5 py-2 text-right tabular-nums">{num(s.float_value, 1)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : (
              <div className="text-[12px] text-tertiary-text">
                {isLatestDay ? '当日未核实到该行业的涨停名单。' : `涨停股名单仅归档最新观察日（${last?.day}），回看历史日期不展示。`}
              </div>
            )}
          </div>
          <div className="mt-2 text-[11px] text-tertiary-text">
            {price ? '按行业名称对照表匹配涨停池，关联名单仅作分类参考。' : '按当日涨停池行业归属列示。'}
          </div>
        </Panel>
        </div>
      ) : null}

      <Panel title="行业对比" subtitle="与矩阵使用相同筛选和顺序。pp 为百分点。">
        <div className="overflow-x-auto">
          <table className="w-full text-[11px]">
            <thead>
              <tr className="border-b border-border/50 text-tertiary-text">
                <th className="py-1.5 text-left font-normal">行业</th>
                {price ? (
                  <>
                    <th className="py-1.5 text-right font-normal">成交额 / 亿</th>
                    <th className="py-1.5 text-right font-normal">成交占比</th>
                    <th className="py-1.5 text-right font-normal">一日变化 / pp</th>
                    <th className="py-1.5 text-right font-normal">五日变化 / pp</th>
                    <th className="py-1.5 text-right font-normal">涨跌幅</th>
                    <th className="py-1.5 text-right font-normal">相对沪深 300 / pp</th>
                  </>
                ) : (
                  <>
                    <th className="py-1.5 text-left font-normal">近三日家数</th>
                    <th className="py-1.5 text-right font-normal">当日涨停</th>
                    <th className="py-1.5 text-right font-normal">当日连板</th>
                    <th className="py-1.5 text-right font-normal">占涨停池</th>
                  </>
                )}
              </tr>
            </thead>
            <tbody>
              {rows.map((name, i) => {
                const info = price ? activeRotation.sectors[name] : activeRotation.heat[name];
                return (
                  <tr key={name} className="border-b border-border/30 hover:bg-hover/30">
                    <td className="py-1.5">
                      <button type="button" onClick={() => selectIndustry(name)}
                        className={`${activeName === name ? 'font-semibold text-primary' : 'hover:text-primary'}`}>
                        {i + 1}　{name}
                      </button>
                    </td>
                    {price ? (() => {
                      const p = info as SectorPriceItem;
                      return (
                        <>
                          <td className="py-1.5 text-right tabular-nums">{num(p.amt, 2)}</td>
                          <td className="py-1.5 text-right tabular-nums">{pctText(p.share, 1)}</td>
                          <td className="py-1.5 text-right tabular-nums" style={{ color: tone(p.change) }}>{num(p.change, 2, true)}</td>
                          <td className="py-1.5 text-right tabular-nums" style={{ color: tone(p.shift5) }}>{num(p.shift5, 2, true)}</td>
                          <td className="py-1.5 text-right tabular-nums" style={{ color: tone(p.pct) }}>{pctText(p.pct, 2)}</td>
                          <td className="py-1.5 text-right tabular-nums" style={{ color: tone(p.excess) }}>{num(p.excess, 2, true)}</td>
                        </>
                      );
                    })() : (() => {
                      const h = info as SectorHeatItem;
                      return (
                        <>
                          <td className="py-1.5 text-tertiary-text tabular-nums">{h.path.join(' → ')}</td>
                          <td className="py-1.5 text-right tabular-nums">{h.n}</td>
                          <td className="py-1.5 text-right tabular-nums">{h.repeat}</td>
                          <td className="py-1.5 text-right tabular-nums">{pctText(h.share, 1)}</td>
                        </>
                      );
                    })()}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </Panel>
    </div>
  );
};
