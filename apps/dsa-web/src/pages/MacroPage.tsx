import type React from 'react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { Select } from 'antd';
import * as echarts from 'echarts/core';
import { LineChart } from 'echarts/charts';
import { GridComponent, LegendComponent, MarkLineComponent, TooltipComponent } from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import { AppPage } from '../components/common';
import {
  fetchMacroOverview,
  type MacroOverview,
  type NbsDisclosure,
  type NbsFaiRelease,
  type NbsIndustryRelease,
  type NbsIndustryRow,
} from '../api/nbsIndustry';

echarts.use([LineChart, GridComponent, LegendComponent, TooltipComponent, MarkLineComponent, CanvasRenderer]);

const C = {
  blue: '#38bdf8',
  gold: '#f5b942',
  violet: '#a78bfa',
  amber: '#fb923c',
  cyan: '#77cfed',
  pos: '#f87171',
  neg: '#4ade80',
  flat: '#94a3b8',
};

const valid = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v);
const fmt = (v: number | null | undefined, d = 1, sign = false) =>
  !valid(v) ? '—' : `${sign && v > 0 ? '+' : ''}${v.toLocaleString('zh-CN', { minimumFractionDigits: d, maximumFractionDigits: d })}`;
const toneColor = (v: number | null | undefined) => (!valid(v) || v === 0 ? C.flat : v > 0 ? C.pos : C.neg);
const ytd = (period?: string) => (period ? `${period.slice(0, 4)} 年 1—${Number(period.slice(-2))} 月` : '暂无数据');
const clock = (v?: string) => (v ? v.slice(0, 19).replace('T', ' ') : '—');

type PlotSeries = { name: string; values: (number | null)[]; color: string; unit?: string };

const LinePlot: React.FC<{
  periods: string[];
  series: PlotSeries[];
  height?: number;
  zeroLine?: boolean;
  legend?: boolean;
}> = ({ periods, series, height = 214, zeroLine = false, legend = true }) => {
  const ref = useRef<HTMLDivElement>(null);
  const inst = useRef<echarts.ECharts | null>(null);

  useEffect(() => {
    if (!ref.current) return;
    const chart = echarts.init(ref.current, undefined, { renderer: 'canvas' });
    inst.current = chart;
    const ro = new ResizeObserver(() => chart.resize());
    ro.observe(ref.current);
    return () => {
      ro.disconnect();
      chart.dispose();
      inst.current = null;
    };
  }, []);

  useEffect(() => {
    const chart = inst.current;
    if (!chart) return;
    const cs = getComputedStyle(document.documentElement);
    const isDark = document.documentElement.classList.contains('dark');
    const textDim = cs.getPropertyValue('--muted-text').trim() || '#94a3b8';
    // 坐标轴使用浅色（暗色主题下浅灰白，亮色主题下中灰），避免 CSS 变量未解析导致刻度过暗
    const axisText = isDark ? '#cbd5e1' : '#64748b';
    const axisLineColor = isDark ? 'rgba(203,213,225,0.3)' : 'rgba(100,116,139,0.35)';
    const gridColor = isDark ? 'rgba(203,213,225,0.14)' : 'rgba(100,116,139,0.18)';
    const option: echarts.EChartsCoreOption = {
      animationDuration: 260,
      grid: { left: 44, right: 14, top: legend ? 28 : 12, bottom: 26 },
      legend: legend
        ? { top: 0, right: 4, itemWidth: 10, itemHeight: 3, itemGap: 12, textStyle: { color: textDim, fontSize: 11 } }
        : { show: false },
      tooltip: {
        trigger: 'axis',
        confine: true,
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(148,163,184,0.25)',
        textStyle: { color: '#e5e7eb', fontSize: 11 },
        formatter: (params: unknown) => {
          const arr = params as Array<{ axisValue: string; marker: string; seriesName: string; value: number | null }>;
          if (!arr?.length) return '';
          const rows = arr
            .map((p) => {
              const unit = series.find((s) => s.name === p.seriesName)?.unit ?? '';
              return `<div style="display:flex;justify-content:space-between;gap:16px"><span>${p.marker}${p.seriesName}</span><b>${fmt(p.value, 1, unit === '%')}${unit}</b></div>`;
            })
            .join('');
          return `<div style="font-weight:600;margin-bottom:4px">${ytd(arr[0].axisValue)}</div>${rows}`;
        },
      },
      xAxis: {
        type: 'category',
        data: periods,
        boundaryGap: false,
        axisLine: { lineStyle: { color: axisLineColor } },
        axisTick: { show: false },
        axisLabel: {
          color: axisText,
          fontSize: 10,
          hideOverlap: true,
          interval: periods.length > 24 ? 2 : periods.length > 12 ? 1 : 0,
          formatter: (v: string) => v.slice(2),
        },
      },
      yAxis: {
        type: 'value',
        scale: true,
        splitLine: { lineStyle: { color: gridColor, type: 'dashed' } },
        axisLine: { show: false },
        axisLabel: { color: axisText, fontSize: 10, formatter: (v: number) => fmt(v, Math.abs(v) > 20 ? 0 : 1) },
      },
      series: series.map((s) => ({
        name: s.name,
        type: 'line',
        data: s.values,
        showSymbol: periods.length <= 16,
        symbol: 'circle',
        symbolSize: 5,
        lineStyle: { color: s.color, width: 2 },
        itemStyle: { color: s.color },
        connectNulls: false,
        markLine: zeroLine
          ? {
              silent: true,
              symbol: 'none',
              label: { show: false },
              lineStyle: { color: axisText, type: 'solid', opacity: 0.45, width: 1 },
              data: [{ yAxis: 0 }],
            }
          : undefined,
      })),
    };
    chart.setOption(option, true);
  }, [periods, series, zeroLine, legend]);

  return <div ref={ref} style={{ width: '100%', height }} />;
};

const Spark: React.FC<{ values: (number | null)[]; color: string }> = ({ values, color }) => {
  const pts = values.filter(valid) as number[];
  if (pts.length < 2) return null;
  const lo = Math.min(...pts);
  const hi = Math.max(...pts);
  const x = (i: number) => 1 + (i * 92) / Math.max(1, values.length - 1);
  const y = (v: number) => 29 - (25 * (v - lo)) / (hi - lo || 1);
  const runs: Array<Array<[number, number]>> = [];
  values.forEach((v, i) => {
    if (!valid(v)) return;
    if (i === 0 || !valid(values[i - 1])) runs.push([]);
    runs[runs.length - 1].push([x(i), y(v)]);
  });
  return (
    <svg viewBox="0 0 94 33" preserveAspectRatio="none" className="h-[33px] w-[94px]" aria-hidden="true">
      {runs.map((run, i) => (
        <polyline key={i} points={run.map((p) => p.join(',')).join(' ')} fill="none" stroke={color} strokeWidth={1.8} strokeLinejoin="round" />
      ))}
    </svg>
  );
};

const Panel: React.FC<{
  title: string;
  right?: React.ReactNode;
  subtitle?: string;
  footer?: React.ReactNode;
  children: React.ReactNode;
}> = ({ title, right, subtitle, footer, children }) => (
  <section className="rounded-xl border border-border/50 bg-card/70 p-4">
    <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
      <div className="flex items-baseline gap-2">
        <h2 className="text-sm font-semibold">{title}</h2>
        {subtitle && <span className="text-[11px] text-tertiary-text">{subtitle}</span>}
      </div>
      {right}
    </div>
    {children}
    {footer && <div className="mt-2 flex items-center justify-between text-[11px] text-tertiary-text">{footer}</div>}
  </section>
);

const Pill: React.FC<{ children: React.ReactNode; tone?: string }> = ({ children, tone }) => (
  <span
    className={`rounded px-1.5 py-0.5 text-[11px] font-medium ${
      tone === 'blue'
        ? 'bg-sky-500/15 text-sky-400'
        : tone === 'gold'
          ? 'bg-amber-500/15 text-amber-400'
          : 'border border-border/50 text-secondary-text'
    }`}
  >
    {children}
  </span>
);

const Value: React.FC<{ v: number | null | undefined; d?: number; sign?: boolean; suffix?: string }> = ({
  v,
  d = 1,
  sign = false,
  suffix = '',
}) => <span style={{ color: toneColor(v) }}>{fmt(v, d, sign) + suffix}</span>;

const KpiCard: React.FC<{
  label: string;
  value: number | null | undefined;
  unit: string;
  period: string;
  delta: number | null;
  deltaUnit: string;
  history: (number | null)[];
  fixedColor?: string;
  keepFixedColor?: boolean;
}> = ({ label, value, unit, period, delta, deltaUnit, history, fixedColor, keepFixedColor = false }) => (
  <div className="rounded-xl border border-border/50 bg-card/70 p-3.5">
    <div className="flex items-start justify-between gap-2">
      <div className="min-w-0 flex-1">
        <div className="text-[11px] text-tertiary-text">{label}</div>
        <div className="mt-1 flex items-baseline gap-1">
          <span className="text-xl font-semibold tabular-nums" style={{ color: keepFixedColor && fixedColor ? fixedColor : toneColor(value) }}>
            {fmt(value, 1, unit === '%')}
          </span>
          <span className="text-xs text-tertiary-text">{unit === '占比' ? '%' : unit}</span>
        </div>
        <div className="mt-1.5 text-[11px] text-tertiary-text">
          <div>{ytd(period)}</div>
          <div>
            较上期 {valid(delta) ? <Value v={delta} d={1} sign suffix={deltaUnit} /> : '无可比前值'}
          </div>
        </div>
      </div>
      <Spark values={history} color={toneColor(value)} />
    </div>
  </div>
);

const DisclosureTable: React.FC<{
  disclosures: NbsDisclosure[];
  showGroup?: boolean;
  expanded: boolean;
  onToggle: () => void;
}> = ({ disclosures, showGroup = false, expanded, onToggle }) => {
  const entries = useMemo(() => {
    // showGroup 时按回放可用时间倒序（合并两组数据时保留各自 group 标签）
    return showGroup
      ? [...disclosures].sort((a, b) => b.available.localeCompare(a.available))
      : disclosures;
  }, [disclosures, showGroup]);
  return (
    <Panel title="统计期与披露时间" right={<Pill>北京时间</Pill>} subtitle="统计期、对外披露与采集时间分别列示">
      <button type="button" className="text-xs text-primary hover:underline" onClick={onToggle}>
        {expanded ? '收起各期发布与采集记录' : '查看各期发布与采集记录'}
      </button>
      {expanded && (
        <div className="mt-2 max-h-[420px] overflow-auto">
          <table className="w-full text-xs">
            <thead>
              <tr className="border-b border-border/50 text-tertiary-text">
                {showGroup && <th className="py-1.5 text-left font-normal">数据组</th>}
                <th className="py-1.5 text-left font-normal">统计期</th>
                <th className="py-1.5 text-left font-normal">披露时间</th>
                <th className="py-1.5 text-left font-normal">回放可用时间</th>
                <th className="py-1.5 text-left font-normal">采集时间</th>
                <th className="py-1.5 text-left font-normal">版本</th>
              </tr>
            </thead>
            <tbody>
              {entries.map((d, i) => (
                <tr key={`${d.group ?? ''}-${d.period}-${d.published}-${i}`} className="border-b border-border/30">
                  {showGroup && <td className="py-1.5 text-secondary-text">{d.group}</td>}
                  <td className="py-1.5">{d.period}</td>
                  <td className="py-1.5 text-tertiary-text">{clock(d.published)}</td>
                  <td className="py-1.5 text-tertiary-text">{clock(d.available)}</td>
                  <td className="py-1.5 text-tertiary-text">{clock(d.fetched)}</td>
                  <td className="py-1.5"><Pill tone={d.revision ? 'gold' : undefined}>{d.revision ? '修订' : '初次收录'}</Pill></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <p className="mt-2 text-[11px] text-tertiary-text">
        数据来源为国家统计局。统计局合并发布的 1—2 月数据归入 2 月，不拆分。每个统计期使用观察日已经披露的最近一期，修订从取得该版本起生效。横杠代表缺测。
      </p>
    </Panel>
  );
};

const INVESTMENT_FIELDS: Array<[keyof NbsFaiRelease & string, string]> = [
  ['all', '全国投资（不含农户）'],
  ['nonstate', '民间投资'],
  ['infra', '基础设施投资'],
  ['equipment', '设备工器具购置'],
  ['construction', '建筑安装工程'],
  ['electronics', '电子设备制造'],
  ['info', '信息传输业'],
  ['utilities', '电热气水供应'],
];

const ORDER_OPTIONS: Array<[keyof Pick<NbsIndustryRow, 'profitGrowth' | 'revenueGrowth' | 'profit' | 'revenue'>, string]> = [
  ['profitGrowth', '利润同比'],
  ['revenueGrowth', '营收同比'],
  ['profit', '利润'],
  ['revenue', '营收'],
];

const deltaOf = <T extends object>(arr: T[], key: keyof T): number | null => {
  if (arr.length < 2) return null;
  const a = arr[arr.length - 1][key];
  const b = arr[arr.length - 2][key];
  return valid(a) && valid(b) ? (a as number) - (b as number) : null;
};

const industryFoot = (r: NbsIndustryRelease) => (
  <>
    <span>{ytd(r.period)} · {r.revision ? '修订于' : '发布于'} {r.available.slice(0, 10)}</span>
    <span>国家统计局</span>
  </>
);

/* ────────────────── 工业财务模块（#industry） ────────────────── */

const ProfitPanel: React.FC<{ rows: NbsIndustryRelease[] }> = ({ rows }) => {
  const last = rows[rows.length - 1];
  return (
    <Panel title="工业企业利润" right={<Pill tone="blue">{last.period}</Pill>} subtitle="累计同比 · %　规模以上工业企业" footer={industryFoot(last)}>
      <LinePlot
        periods={rows.map((r) => r.period)}
        zeroLine
        series={[
          { name: '全国利润', values: rows.map((r) => r.profitGrowth), color: C.blue, unit: '%' },
          { name: '行业中位数', values: rows.map((r) => r.median), color: C.gold, unit: '%' },
        ]}
      />
    </Panel>
  );
};

const SpreadPanel: React.FC<{ rows: NbsIndustryRelease[] }> = ({ rows }) => {
  const r = rows[rows.length - 1];
  const prev = rows[rows.length - 2];
  return (
    <Panel title="利润分布与周转天数" right={<Pill tone="blue">{r.period}</Pill>} subtitle={`${ytd(r.period)} · 规模以上工业企业`}>
      <div className="flex items-baseline gap-2">
        <span className="text-2xl font-semibold text-sky-400">{fmt(r.breadth, 1)}%</span>
        <span className="text-xs text-tertiary-text">利润同比增长行业占比</span>
      </div>
      <div className="mt-2 flex h-2 overflow-hidden rounded-full bg-hover">
        {([['positive', C.pos], ['zero', C.flat], ['negative', C.neg]] as const).map(([k, color]) => (
          <div key={k} style={{ width: `${r.valid ? (100 * r[k]) / r.valid : 0}%`, background: color }} />
        ))}
      </div>
      <div className="mt-2 flex gap-4 text-xs">
        <span>增长 <b style={{ color: C.pos }}>{r.positive}</b></span>
        <span>持平 <b style={{ color: C.flat }}>{r.zero}</b></span>
        <span>下降 <b style={{ color: C.neg }}>{r.negative}</b></span>
      </div>
      <table className="mt-3 w-full text-xs">
        <thead>
          <tr className="border-b border-border/50 text-tertiary-text">
            <th className="py-1.5 text-left font-normal">指标</th>
            <th className="py-1.5 text-right font-normal">本期</th>
            <th className="py-1.5 text-right font-normal">上期</th>
            <th className="py-1.5 text-right font-normal">同比变化</th>
          </tr>
        </thead>
        <tbody>
          {([['回收期', 'days', 'daysChange'], ['存货周转', 'inventory', 'inventoryChange']] as const).map(([label, key, chgKey]) => (
            <tr key={key} className="border-b border-border/30">
              <td className="py-1.5">{label}</td>
              <td className="py-1.5 text-right tabular-nums">{fmt(r[key])}</td>
              <td className="py-1.5 text-right tabular-nums">{fmt(prev?.[key])}</td>
              <td className="py-1.5 text-right tabular-nums"><Value v={r[chgKey]} sign suffix=" 天" /></td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="mt-2 text-[11px] text-tertiary-text">
        共 {r.count} 个行业，可比同比 {r.valid} 个。扭亏 {r.turn} 个，转亏 {r.loss} 个。持平计入分母，无可比数据的行业单列。
      </p>
    </Panel>
  );
};

const IndustryView: React.FC<{
  rows: NbsIndustryRelease[];
  disclosures: NbsDisclosure[];
  showDisclosures: boolean;
  onToggleDisclosures: () => void;
}> = ({ rows, disclosures, showDisclosures, onToggleDisclosures }) => {
  const [industryTrack, setIndustryTrack] = useState('');
  const [industryOrder, setIndustryOrder] = useState<'profitGrowth' | 'revenueGrowth' | 'profit' | 'revenue'>('profitGrowth');
  const [showHistoryTable, setShowHistoryTable] = useState(false);
  const [showChangeTable, setShowChangeTable] = useState(false);

  const latest = rows[rows.length - 1];
  const sortedIndustries = useMemo(
    () => (latest ? [...latest.industries].sort((a, b) => (b[industryOrder] ?? -Infinity) - (a[industryOrder] ?? -Infinity)) : []),
    [latest, industryOrder],
  );
  const choice = useMemo(
    () => sortedIndustries.find((x) => x.name === industryTrack) ?? sortedIndustries[0] ?? null,
    [sortedIndustries, industryTrack],
  );
  const history = useMemo(
    () => rows.map((r) => ({ period: r.period, row: r.industries.find((x) => x.name === choice?.name) })),
    [rows, choice],
  );

  if (!latest) return <div className="rounded-xl border border-border/50 bg-card/70 px-4 py-16 text-center text-sm text-tertiary-text">截至所选观察日，尚无可见的工业财务月度数据。</div>;

  return (
    <div className="space-y-3">
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <KpiCard label="全国利润同比" value={latest.profitGrowth} unit="%" period={latest.period} delta={deltaOf(rows, 'profitGrowth')} deltaUnit=" 个百分点" history={rows.map((r) => r.profitGrowth)} />
        <KpiCard label="增长行业占比" value={latest.breadth} unit="占比" period={latest.period} delta={deltaOf(rows, 'breadth')} deltaUnit=" 个百分点" history={rows.map((r) => r.breadth)} fixedColor={C.blue} keepFixedColor />
        <KpiCard label="应收账款平均回收期" value={latest.days} unit="天" period={latest.period} delta={deltaOf(rows, 'days')} deltaUnit=" 天" history={rows.map((r) => r.days)} fixedColor={C.gold} keepFixedColor />
        <KpiCard label="产成品存货周转" value={latest.inventory} unit="天" period={latest.period} delta={deltaOf(rows, 'inventory')} deltaUnit=" 天" history={rows.map((r) => r.inventory)} fixedColor={C.violet} keepFixedColor />
      </div>
      <div className="grid gap-3 lg:grid-cols-2">
        <ProfitPanel rows={rows} />
        <SpreadPanel rows={rows} />
      </div>
      <div className="grid gap-3 lg:grid-cols-2">
        <Panel
          title="行业历史对比"
          right={
            <Select<string>
              aria-label="选择工业行业"
              value={choice?.name ?? ''}
              onChange={setIndustryTrack}
              options={sortedIndustries.map((x) => ({ value: x.name, label: x.name }))}
              showSearch
              optionFilterProp="label"
              size="small"
              listHeight={280}
              style={{ minWidth: 200, maxWidth: 300 }}
            />
          }
          subtitle="累计同比 · %　金额单位为亿元"
        >
          <LinePlot
            periods={rows.map((r) => r.period)}
            zeroLine
            series={[
              { name: '营业收入', values: history.map((x) => x.row?.revenueGrowth ?? null), color: C.blue, unit: '%' },
              { name: '利润', values: history.map((x) => x.row?.profitGrowth ?? null), color: C.gold, unit: '%' },
            ]}
          />
          <button type="button" className="mt-2 text-xs text-primary hover:underline" onClick={() => setShowHistoryTable((v) => !v)}>
            {showHistoryTable ? '收起各期金额与增速' : '查看各期金额与增速'}
          </button>
          {showHistoryTable && (
            <div className="mt-2 max-h-72 overflow-auto">
              <table className="w-full text-xs">
                <thead><tr className="border-b border-border/50 text-tertiary-text"><th className="py-1.5 text-left font-normal">统计月</th><th className="py-1.5 text-right font-normal">营业收入</th><th className="py-1.5 text-right font-normal">同比</th><th className="py-1.5 text-right font-normal">利润</th><th className="py-1.5 text-right font-normal">同比</th></tr></thead>
                <tbody>
                  {[...history].reverse().map((x) => (
                    <tr key={x.period} className="border-b border-border/30">
                      <td className="py-1.5">{x.period}</td>
                      <td className="py-1.5 text-right tabular-nums">{fmt(x.row?.revenue)}</td>
                      <td className="py-1.5 text-right tabular-nums"><Value v={x.row?.revenueGrowth} sign suffix="%" /></td>
                      <td className="py-1.5 text-right tabular-nums">{fmt(x.row?.profit)}</td>
                      <td className="py-1.5 text-right tabular-nums">{x.row?.status ? <Pill tone="gold">{x.row.status}</Pill> : <Value v={x.row?.profitGrowth} sign suffix="%" />}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </Panel>

        <Panel title="回收期与库存" right={<Pill tone="blue">{latest.period}</Pill>} subtitle="期末观测 · 天" footer={industryFoot(latest)}>
          <LinePlot
            periods={rows.map((r) => r.period)}
            series={[
              { name: '应收账款回收期', values: rows.map((r) => r.days), color: C.blue, unit: '天' },
              { name: '产成品存货周转', values: rows.map((r) => r.inventory), color: C.violet, unit: '天' },
            ]}
          />
          <button type="button" className="mt-2 text-xs text-primary hover:underline" onClick={() => setShowChangeTable((v) => !v)}>
            {showChangeTable ? '收起各期变化' : '查看各期变化'}
          </button>
          {showChangeTable && (
            <div className="mt-2 max-h-72 overflow-auto">
              <table className="w-full text-xs">
                <thead><tr className="border-b border-border/50 text-tertiary-text"><th className="py-1.5 text-left font-normal">统计月</th><th className="py-1.5 text-right font-normal">回收期</th><th className="py-1.5 text-right font-normal">同比变化</th><th className="py-1.5 text-right font-normal">周转天数</th><th className="py-1.5 text-right font-normal">同比变化</th><th className="py-1.5 text-right font-normal">披露日</th></tr></thead>
                <tbody>
                  {[...rows].reverse().map((r) => (
                    <tr key={r.period} className="border-b border-border/30">
                      <td className="py-1.5">{r.period}</td>
                      <td className="py-1.5 text-right tabular-nums">{fmt(r.days)}</td>
                      <td className="py-1.5 text-right tabular-nums"><Value v={r.daysChange} sign /></td>
                      <td className="py-1.5 text-right tabular-nums">{fmt(r.inventory)}</td>
                      <td className="py-1.5 text-right tabular-nums"><Value v={r.inventoryChange} sign /></td>
                      <td className="py-1.5 text-right text-tertiary-text">{r.available.slice(0, 10)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </Panel>
      </div>
      <Panel
        title="工业行业排名"
        subtitle={`${ytd(latest.period)} · 亿元，按所选列降序排列。点击行业名称切换上方历史图。`}
        right={
          <div className="inline-flex rounded-lg border border-border/60 bg-card p-0.5">
            {ORDER_OPTIONS.map(([key, label]) => (
              <button key={key} type="button" onClick={() => setIndustryOrder(key)} className={`rounded-md px-2 py-1 text-xs transition-colors ${industryOrder === key ? 'bg-primary/15 font-medium text-primary' : 'text-secondary-text hover:bg-hover'}`}>{label}</button>
            ))}
          </div>
        }
      >
        <table className="w-full text-xs">
          <thead className="sticky top-0 bg-card">
            <tr className="border-b border-border/50 text-tertiary-text">
              <th className="py-2 text-left font-normal">行业</th>
              <th className="py-2 text-right font-normal">营业收入</th>
              <th className="py-2 text-right font-normal">同比</th>
              <th className="py-2 text-right font-normal">利润</th>
              <th className="py-2 text-right font-normal">同比</th>
            </tr>
          </thead>
          <tbody>
            {sortedIndustries.map((x) => (
              <tr key={x.name} className="border-b border-border/30 hover:bg-hover/60">
                <td className="py-1.5">
                  <button type="button" className={`text-left hover:text-primary hover:underline ${choice?.name === x.name ? 'font-semibold text-primary' : ''}`} onClick={() => setIndustryTrack(x.name)}>{x.name}</button>
                </td>
                <td className="py-1.5 text-right tabular-nums">{fmt(x.revenue)}</td>
                <td className="py-1.5 text-right tabular-nums"><Value v={x.revenueGrowth} sign suffix="%" /></td>
                <td className="py-1.5 text-right tabular-nums">{fmt(x.profit)}</td>
                <td className="py-1.5 text-right tabular-nums">{x.status ? <Pill tone="gold">{x.status}</Pill> : <Value v={x.profitGrowth} sign suffix="%" />}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </Panel>
      <DisclosureTable disclosures={disclosures} expanded={showDisclosures} onToggle={onToggleDisclosures} />
    </div>
  );
};

/* ────────────────── 固定资产投资模块（#investment） ────────────────── */

const CapitalPanel: React.FC<{ rows: NbsFaiRelease[] }> = ({ rows }) => {
  const last = rows[rows.length - 1];
  return (
    <Panel title="固定资产投资" right={<Pill tone="blue">{last.period}</Pill>} subtitle="累计同比 · %　全国投资不含农户" footer={industryFoot(last)}>
      <LinePlot
        periods={rows.map((r) => r.period)}
        zeroLine
        series={[
          { name: '全国投资', values: rows.map((r) => r.all), color: C.blue, unit: '%' },
          { name: '民间投资', values: rows.map((r) => r.nonstate), color: C.violet, unit: '%' },
          { name: '设备购置', values: rows.map((r) => r.equipment), color: C.gold, unit: '%' },
        ]}
      />
    </Panel>
  );
};

const GroupsPanel: React.FC<{ rows: NbsFaiRelease[] }> = ({ rows }) => {
  const r = rows[rows.length - 1];
  const max = Math.max(1, ...INVESTMENT_FIELDS.map(([key]) => Math.abs(r[key] ?? 0)));
  return (
    <Panel title="产业投资对比" right={<Pill tone="blue">{r.period}</Pill>} subtitle={`${ytd(r.period)} · 累计同比，按零线区分升降`}>
      <div className="space-y-1.5">
        {INVESTMENT_FIELDS.map(([key, label]) => {
          const x = r[key] as number | null;
          const w = valid(x) ? (47 * Math.abs(x)) / max : 0;
          return (
            <div key={key} className="flex items-center gap-2 text-xs">
              <span className="w-32 shrink-0 text-secondary-text">{label}</span>
              <div className="relative h-3 flex-1 bg-hover/60">
                <div className="absolute inset-y-0 left-1/2 w-px bg-border" />
                {valid(x) && <i className="absolute inset-y-0 rounded-sm" style={{ left: `${x < 0 ? 50 - w : 50}%`, width: `${w}%`, background: toneColor(x) }} />}
              </div>
              <span className="w-14 shrink-0 text-right tabular-nums"><Value v={x} sign suffix="%" /></span>
            </div>
          );
        })}
      </div>
      <p className="mt-3 text-[11px] text-tertiary-text">
        电子设备制造指计算机、通信和其他电子设备制造业。基建口径为{r.scope || '见当期主表'}。各分类有交叉，不能直接相加。
      </p>
    </Panel>
  );
};

const InvestmentView: React.FC<{
  rows: NbsFaiRelease[];
  disclosures: NbsDisclosure[];
  showDisclosures: boolean;
  onToggleDisclosures: () => void;
}> = ({ rows, disclosures, showDisclosures, onToggleDisclosures }) => {
  const [showTable, setShowTable] = useState(false);
  const last = rows[rows.length - 1];
  if (!last) return <div className="rounded-xl border border-border/50 bg-card/70 px-4 py-16 text-center text-sm text-tertiary-text">截至所选观察日，尚无可见的固定资产投资月度数据。</div>;

  const fields = INVESTMENT_FIELDS.slice(3);
  return (
    <div className="space-y-3">
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <KpiCard label="全国投资同比" value={last.all} unit="%" period={last.period} delta={deltaOf(rows, 'all')} deltaUnit=" 个百分点" history={rows.map((r) => r.all)} />
        <KpiCard label="民间投资同比" value={last.nonstate} unit="%" period={last.period} delta={deltaOf(rows, 'nonstate')} deltaUnit=" 个百分点" history={rows.map((r) => r.nonstate)} fixedColor={C.violet} />
        <KpiCard label="基建投资同比" value={last.infra} unit="%" period={last.period} delta={deltaOf(rows, 'infra')} deltaUnit=" 个百分点" history={rows.map((r) => r.infra)} fixedColor={C.gold} />
        <KpiCard label="设备购置同比" value={last.equipment} unit="%" period={last.period} delta={deltaOf(rows, 'equipment')} deltaUnit=" 个百分点" history={rows.map((r) => r.equipment)} fixedColor={C.amber} />
      </div>
      <div className="grid gap-3 lg:grid-cols-2">
        <CapitalPanel rows={rows} />
        <GroupsPanel rows={rows} />
      </div>
      <Panel title="投资分类走势" right={<Pill tone="blue">{last.period}</Pill>} subtitle="按统计期比较 · 累计同比，%" footer={industryFoot(last)}>
        <LinePlot
          periods={rows.map((r) => r.period)}
          zeroLine
          series={fields.map(([key, label], i) => ({ name: label, values: rows.map((r) => r[key]), color: [C.blue, C.violet, C.gold, C.amber, C.cyan][i], unit: '%' }))}
          height={245}
        />
      </Panel>
      <Panel
        title="各期投资增速"
        right={<Pill>{rows.length} 期</Pill>}
        subtitle="点击披露日查看当时公开的资料"
      >
        <button type="button" className="text-xs text-primary hover:underline" onClick={() => setShowTable((v) => !v)}>
          {showTable ? '收起各期明细' : '展开各期明细'}
        </button>
        {showTable && (
          <div className="mt-2 max-h-[420px] overflow-auto">
            <table className="w-full text-xs">
              <thead><tr className="border-b border-border/50 text-tertiary-text"><th className="py-1.5 text-left font-normal">统计月</th><th className="py-1.5 text-left font-normal">基建范围</th>{INVESTMENT_FIELDS.map(([, label]) => <th key={label} className="py-1.5 text-right font-normal">{label}</th>)}<th className="py-1.5 text-right font-normal">披露日</th></tr></thead>
              <tbody>
                {[...rows].reverse().map((r) => (
                  <tr key={r.period} className="border-b border-border/30">
                    <td className="py-1.5">{r.period}</td>
                    <td className="py-1.5 text-tertiary-text">{r.scope || '—'}</td>
                    {INVESTMENT_FIELDS.map(([key]) => <td key={key} className="py-1.5 text-right tabular-nums"><Value v={r[key]} sign suffix="%" /></td>)}
                    <td className="py-1.5 text-right text-tertiary-text">{r.available.slice(0, 10)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <p className="mt-2 text-[11px] text-tertiary-text">基础设施投资的行业范围随统计发布调整。比较历史数据时请留意表内的基建范围。</p>
      </Panel>
      <DisclosureTable disclosures={disclosures} expanded={showDisclosures} onToggle={onToggleDisclosures} />
    </div>
  );
};

/* ────────────────── 宏观统计月报总览（#statistics） ────────────────── */

const StatisticsView: React.FC<{
  fai: NbsFaiRelease[];
  industry: NbsIndustryRelease[];
  disclosures: NbsDisclosure[];
  showDisclosures: boolean;
  onToggleDisclosures: () => void;
}> = ({ fai, industry, disclosures, showDisclosures, onToggleDisclosures }) => {
  const lastFai = fai[fai.length - 1];
  const lastInd = industry[industry.length - 1];
  return (
    <div className="space-y-3">
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <KpiCard label="全国投资同比" value={lastFai?.all} unit="%" period={lastFai?.period ?? ''} delta={deltaOf(fai, 'all')} deltaUnit=" 个百分点" history={fai.map((r) => r.all)} />
        <KpiCard label="设备购置同比" value={lastFai?.equipment} unit="%" period={lastFai?.period ?? ''} delta={deltaOf(fai, 'equipment')} deltaUnit=" 个百分点" history={fai.map((r) => r.equipment)} fixedColor={C.gold} />
        <KpiCard label="工业利润同比" value={lastInd?.profitGrowth} unit="%" period={lastInd?.period ?? ''} delta={deltaOf(industry, 'profitGrowth')} deltaUnit=" 个百分点" history={industry.map((r) => r.profitGrowth)} />
        <KpiCard label="应收账款平均回收期" value={lastInd?.days} unit="天" period={lastInd?.period ?? ''} delta={deltaOf(industry, 'days')} deltaUnit=" 天" history={industry.map((r) => r.days)} fixedColor={C.gold} keepFixedColor />
      </div>
      <div className="grid gap-3 lg:grid-cols-2">
        <CapitalPanel rows={fai} />
        <ProfitPanel rows={industry} />
      </div>
      <div className="grid gap-3 lg:grid-cols-2">
        <GroupsPanel rows={fai} />
        <SpreadPanel rows={industry} />
      </div>
      <DisclosureTable disclosures={disclosures} showGroup expanded={showDisclosures} onToggle={onToggleDisclosures} />
    </div>
  );
};

/* ────────────────── 主页面 ────────────────── */

type TabKey = 'statistics' | 'investment' | 'industry';
const TABS: Array<[TabKey, string]> = [
  ['statistics', '宏观统计月报'],
  ['investment', '固定资产投资'],
  ['industry', '工业企业财务'],
];

const MacroPage: React.FC = () => {
  const [tab, setTab] = useState<TabKey>('statistics');
  const [data, setData] = useState<MacroOverview | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [span, setSpan] = useState<'all' | 'year' | 'quarter'>('all');
  const [asOf, setAsOf] = useState<string | null>(null);
  const [showDisclosures, setShowDisclosures] = useState(false);

  useEffect(() => {
    let alive = true;
    setLoading(true);
    fetchMacroOverview(asOf, span)
      .then((d) => {
        if (!alive) return;
        setData(d);
        setError(null);
      })
      .catch((e: unknown) => {
        if (!alive) return;
        const msg = (e as { response?: { data?: { detail?: { message?: string } } }; message?: string })?.response?.data?.detail?.message
          || (e as Error)?.message || '加载失败';
        setError(msg);
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [asOf, span]);

  const indRows = data?.industry.releases ?? [];
  const faiRows = data?.fai.releases ?? [];
  const mergedDisclosures = useMemo(() => {
    if (!data) return [];
    return [
      ...data.fai.disclosures.map((d) => ({ ...d, group: '固定资产投资' })),
      ...data.industry.disclosures.map((d) => ({ ...d, group: '规上工业财务' })),
    ].sort((a, b) => b.available.localeCompare(a.available));
  }, [data]);

  const spanOptions: Array<['all' | 'year' | 'quarter', string]> = [
    ['quarter', '近 3 期'],
    ['year', '近 12 期'],
    ['all', '全部'],
  ];

  return (
    <AppPage className="max-w-none px-3 pb-6 md:px-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold">宏观</h1>
          <p className="mt-1 text-xs text-tertiary-text">
            国家统计局月度数据 · 固定资产投资与规模以上工业企业财务 · 支持按观察日回放当时已披露版本
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <Pill tone="blue">{data?.source ?? '国家统计局'}</Pill>
          <span className="text-tertiary-text">截至 {data?.as_of ?? '—'} 的披露</span>
          {data?.observation_dates?.length ? (
            <Select<string>
              aria-label="选择观察日"
              value={data.as_of}
              onChange={setAsOf}
              options={[...data.observation_dates].reverse().map((d) => ({ value: d, label: `观察日 ${d}` }))}
              showSearch
              optionFilterProp="label"
              size="small"
              listHeight={280}
              style={{ minWidth: 168 }}
              popupMatchSelectWidth={200}
            />
          ) : null}
          <div className="inline-flex rounded-lg border border-border/60 bg-card p-0.5">
            {spanOptions.map(([k, label]) => (
              <button key={k} type="button" onClick={() => setSpan(k)} className={`rounded-md px-2.5 py-1 text-xs transition-colors ${span === k ? 'bg-primary/15 font-medium text-primary' : 'text-secondary-text hover:bg-hover'}`}>
                {label}
              </button>
            ))}
          </div>
        </div>
      </div>

      <div className="mt-3 flex gap-1 border-b border-border/50">
        {TABS.map(([k, label]) => (
          <button
            key={k}
            type="button"
            onClick={() => setTab(k)}
            className={`-mb-px border-b-2 px-3 py-2 text-xs transition-colors ${tab === k ? 'border-primary font-semibold text-primary' : 'border-transparent text-secondary-text hover:text-primary'}`}
          >
            {label}
          </button>
        ))}
      </div>

      {error ? (
        <div className="mt-4 rounded-xl border border-danger/30 bg-danger/10 px-4 py-3 text-sm text-danger">加载失败：{error}</div>
      ) : loading && !data ? (
        <div className="mt-4 flex items-center justify-center py-24 text-sm text-tertiary-text">加载统计局宏观月报…</div>
      ) : (
        <div className="mt-4">
          {tab === 'statistics' && (
            <StatisticsView
              fai={faiRows}
              industry={indRows}
              disclosures={mergedDisclosures}
              showDisclosures={showDisclosures}
              onToggleDisclosures={() => setShowDisclosures((v) => !v)}
            />
          )}
          {tab === 'investment' && (
            <InvestmentView
              rows={faiRows}
              disclosures={data?.fai.disclosures ?? []}
              showDisclosures={showDisclosures}
              onToggleDisclosures={() => setShowDisclosures((v) => !v)}
            />
          )}
          {tab === 'industry' && (
            <IndustryView
              rows={indRows}
              disclosures={data?.industry.disclosures ?? []}
              showDisclosures={showDisclosures}
              onToggleDisclosures={() => setShowDisclosures((v) => !v)}
            />
          )}
        </div>
      )}
    </AppPage>
  );
};

export default MacroPage;
