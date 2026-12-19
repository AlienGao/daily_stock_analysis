// 机会与风险分析面板：KDJ 全市场超买/超卖占比 vs 上证指数（复刻参考工具布局）
// 红线=风险值（超买占比 K>75 且 D>75）、绿线=机会值（超卖占比 K<15 且 D<15）、蓝线=上证（右轴）
import type React from 'react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { Card, Spin } from 'antd';
import { Loader2, TrendingDown, TrendingUp } from 'lucide-react';
import * as echarts from 'echarts/core';
import { LineChart } from 'echarts/charts';
import {
  GridComponent,
  DataZoomComponent,
  TooltipComponent,
  LegendComponent,
  MarkAreaComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import { fetchKdjBreadth, type KdjBoard, type KdjBreadthPoint, type KdjBreadthResponse } from '../../api/publicFund';

echarts.use([CanvasRenderer, LineChart, GridComponent, DataZoomComponent, TooltipComponent, LegendComponent, MarkAreaComponent]);

const UP = '#ef4444';
const DOWN = '#22c55e';
const RISK_COLOR = '#ef4444'; // 风险值（超买占比）红
const OPP_COLOR = '#22c55e'; // 机会值（超卖占比）绿
const SH_COLOR = '#6366f1'; // 上证蓝
const GOLD = '#eab308';

type RangeKey = '1m' | '3m' | '1y' | '3y';
const RANGE_DAYS: Record<RangeKey, number> = { '1m': 31, '3m': 92, '1y': 366, '3y': 1096 };

// 板块切换：全市场 / 创业板 / 科创板（cyb/star 为板块成分股实时计算）
const BOARD_META: Record<KdjBoard, { label: string; indexName: string; indexColor: string }> = {
  all: { label: '全市场', indexName: '上证指数', indexColor: SH_COLOR },
  cyb: { label: '创业板', indexName: '创业板指', indexColor: SH_COLOR },
  star: { label: '科创板', indexName: '科创50', indexColor: SH_COLOR },
};

const RangeBadge: React.FC<{ label: string; value: React.ReactNode; color?: string }> = ({ label, value, color }) => (
  <div className="min-w-[72px] rounded-md border border-white/10 bg-black/30 px-2.5 py-1 text-center">
    <div className="text-[10px] text-tertiary-text">{label}</div>
    <div className="text-sm font-bold" style={{ color: color ?? '#e2e8f0' }}>{value}</div>
  </div>
);

const StatCard: React.FC<{
  label: string; value: React.ReactNode; valueColor?: string; sub?: React.ReactNode; accent?: string;
}> = ({ label, value, valueColor, sub, accent }) => (
  <div className="min-w-[150px] flex-1 rounded-md border border-white/10 bg-black/20 px-3 py-2" style={accent ? { borderTop: `2px solid ${accent}` } : undefined}>
    <div className="text-[10px] text-tertiary-text">{label}</div>
    <div className="mt-0.5 font-mono text-xl font-bold" style={{ color: valueColor ?? '#e2e8f0' }}>{value}</div>
    {sub != null && <div className="mt-0.5 text-[10px] text-tertiary-text">{sub}</div>}
  </div>
);

const ScoreRing: React.FC<{ score: number }> = ({ score }) => (
  <div className="relative h-[92px] w-[92px] shrink-0">
    <div
      className="h-full w-full rounded-full"
      style={{ background: `conic-gradient(${GOLD} 0% ${score}%, rgba(255,255,255,0.08) ${score}% 100%)` }}
    />
    <div className="absolute inset-[9px] flex flex-col items-center justify-center rounded-full bg-[#12141c]">
      <div className="font-mono text-2xl font-bold text-foreground">{score}</div>
      <div className="text-[9px] text-tertiary-text">综合评分 /100</div>
    </div>
  </div>
);

const OpportunityRiskPanel: React.FC = () => {
  const containerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<echarts.ECharts | null>(null);
  const [data, setData] = useState<KdjBreadthResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [range, setRange] = useState<RangeKey>('1y');
  const [board, setBoard] = useState<KdjBoard>('all');
  const [legendSelected, setLegendSelected] = useState<Record<string, boolean>>({});
  // 各板块数据缓存（后端另有 30 分钟缓存，切换秒回）
  const boardCacheRef = useRef(new Map<KdjBoard, KdjBreadthResponse>());

  const load = async (b: KdjBoard = board) => {
    const cached = boardCacheRef.current.get(b);
    if (cached) {
      setData(cached);
      setError(null);
      return;
    }
    setLoading(true);
    try {
      const resp = await fetchKdjBreadth(b);
      boardCacheRef.current.set(b, resp);
      setData(resp);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载失败');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load('all');
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const switchBoard = (b: KdjBoard) => {
    if (b === board) return;
    setBoard(b);
    setLegendSelected({}); // 板块切换重置图例（指数系列名不同）
    void load(b);
  };

  const pts = data?.points ?? [];

  // 显示层平滑：3 日居中移动平均（tooltip/统计卡仍显示当日真实值）
  const smooth3 = (arr: (number | null)[]): (number | null)[] =>
    arr.map((v, i) => {
      const win = [arr[i - 1], v, arr[i + 1]].filter((x): x is number => x != null);
      return win.length ? win.reduce((a, b) => a + b, 0) / win.length : v;
    });

  const meta = BOARD_META[board];
  const option = useMemo(() => {
    if (!data || !pts.length) return null;
    const dates = pts.map((p) => p.date);
    const overSm = smooth3(pts.map((p) => p.over_pct));
    const underSm = smooth3(pts.map((p) => p.under_pct));
    const shSm = smooth3(pts.map((p) => p.sh_close));
    // 区间起点
    const lastDate = new Date(pts[pts.length - 1].date);
    const startFrom = new Date(lastDate.getTime() - RANGE_DAYS[range] * 86400_000).toISOString().slice(0, 10);
    let startIdx = pts.findIndex((p) => p.date >= startFrom);
    if (startIdx < 0) startIdx = 0;

    return {
      grid: { left: 56, right: 64, top: 30, bottom: 56 },
      legend: { top: 0, textStyle: { fontSize: 12 }, itemWidth: 14, selected: legendSelected },
      tooltip: {
        trigger: 'axis',
        confine: true,
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(255,255,255,0.15)',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        axisPointer: { type: 'cross', label: { backgroundColor: '#334155' } },
        formatter: (params: { axisValueLabel?: string }[]) => {
          const p = pts.find((x) => x.date === params[0]?.axisValueLabel);
          if (!p) return '';
          const sub = (html: string) => `<span style="color:#94a3b8;font-weight:400">${html}</span>`;
          const line = (name: string, color: string, v: number | null | undefined, unit = '%', extra = '') =>
            `<div style="display:flex;justify-content:space-between;gap:18px;font-family:monospace;font-size:11px;line-height:1.8"><span>${name}</span><span style="color:${color};font-weight:600">${v == null ? '--' : v.toFixed(2)}${unit}${extra}</span></div>`;
          const pctile = (v: number | null | undefined) =>
            v == null ? '' : ` ${sub(`(${v.toFixed(1)}%)`)}`;
          const shChg = p.sh_pct;
          const shChgHtml = shChg == null ? '' : ` <span style="color:${shChg >= 0 ? UP : DOWN}">（${shChg >= 0 ? '+' : ''}${shChg.toFixed(2)}%）</span>`;
          // 当日综合评分（与顶部口径一致）：50 + (超卖分位 − 超买分位)/2
          let scoreHtml = '';
          if (p.over_pctile_1y != null && p.under_pctile_1y != null) {
            const s = Math.max(0, Math.min(100, Math.round(50 + (p.under_pctile_1y - p.over_pctile_1y) / 2)));
            scoreHtml = `<span style="float:right;color:${GOLD};font-weight:600">${s}<span style="font-size:9px;font-weight:400;color:#94a3b8"> /100</span></span>`;
          }
          return `<div style="font-weight:600;margin-bottom:2px">${p.date}${scoreHtml}</div>`
            + line('风险值（超买占比）', RISK_COLOR, p.over_pct, '%', pctile(p.over_pctile_1y))
            + line('机会值（超卖占比）', OPP_COLOR, p.under_pct, '%', pctile(p.under_pctile_1y))
            + line(`${meta.indexName}收盘`, '#93c5fd', p.sh_close, '', shChgHtml);
        },
      },
      xAxis: { type: 'category', data: dates, boundaryGap: false, axisLabel: { fontSize: 11 } },
      yAxis: [
        {
          type: 'value', name: '占比 (%)', min: 0,
          max: (v: { max: number }) => Math.max(45, Math.ceil(v.max * 1.1)),
          axisLabel: { formatter: (v: number) => `${v}%` }, splitLine: { show: true, lineStyle: { opacity: 0.25 } },
        },
        {
          type: 'value', scale: true, name: meta.indexName, splitLine: { show: false },
          axisLabel: { formatter: (v: number) => v.toFixed(0) },
        },
      ],
      dataZoom: [
        { type: 'inside', startValue: startIdx, endValue: pts.length - 1 },
        { type: 'slider', startValue: startIdx, endValue: pts.length - 1, bottom: 8 },
      ],
      series: [
        {
          name: '风险值', type: 'line', data: overSm, showSymbol: false,
          smooth: 0.35, smoothMonotone: 'x',
          lineStyle: { width: 1.6, color: RISK_COLOR }, itemStyle: { color: RISK_COLOR }, yAxisIndex: 0,
        },
        {
          name: '机会值', type: 'line', data: underSm, showSymbol: false,
          smooth: 0.35, smoothMonotone: 'x',
          lineStyle: { width: 1.6, color: OPP_COLOR }, itemStyle: { color: OPP_COLOR }, yAxisIndex: 0,
          markArea: {
            silent: true,
            itemStyle: { color: 'rgba(148,163,184,0.10)' },
            data: [[{ yAxis: 3 }, { yAxis: 5 }]], // 常态波动区间 3%-5%
          },
        },
        // 板块指数线：all=上证指数，cyb=创业板指，star=科创50
        {
          name: meta.indexName, type: 'line', data: shSm, showSymbol: false,
          smooth: 0.35, smoothMonotone: 'x',
          lineStyle: { width: 1.1, color: SH_COLOR, opacity: 0.55 }, itemStyle: { color: SH_COLOR, opacity: 0.55 }, yAxisIndex: 1,
        },
      ],
    };
  }, [data, range, legendSelected, board]);

  useEffect(() => {
    if (!containerRef.current) return;
    const chart = echarts.getInstanceByDom(containerRef.current) || echarts.init(containerRef.current);
    chartRef.current = chart;
    // 跟踪图例开关状态（tooltip 跟随图例显隐）
    chart.on('legendselectchanged', (p) => setLegendSelected(p.selected as Record<string, boolean>));
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(containerRef.current);
    return () => {
      observer.disconnect();
      chartRef.current = null;
    };
  }, []);

  useEffect(() => {
    if (option) chartRef.current?.setOption(option, { notMerge: true });
  }, [option]);

  const last = pts[pts.length - 1] as KdjBreadthPoint | undefined;
  const prev = pts[pts.length - 2] as KdjBreadthPoint | undefined;
  const fmtPct = (v: number | null | undefined, digits = 2) => (v == null ? '--' : `${v.toFixed(digits)}%`);
  const chg = (a?: number | null, b?: number | null) => {
    if (a == null || b == null) return null;
    const d = a - b;
    return (
      <span style={{ color: d > 0 ? UP : d < 0 ? DOWN : undefined }}>
        {d > 0 ? '▲' : d < 0 ? '▼' : ''}{Math.abs(d).toFixed(2)}pct
      </span>
    );
  };

  // 策略解读文案
  const overPctile = last?.over_pctile_1y ?? null;
  const underPctile = last?.under_pctile_1y ?? null;
  let signalTitle = '趋势延续中';
  let signalText = '占比处于常态波动区间（3%-5%）附近，市场结构均衡，维持观望，等待占比跳出区间后的方向确认。';
  if (overPctile != null && overPctile >= 80) {
    signalTitle = '风险提示';
    signalText = `超买占比处于近一年 ${overPctile.toFixed(0)}% 分位高位，市场拥挤度过热，注意追涨回撤风险，控制仓位。`;
  } else if (underPctile != null && underPctile >= 60) {
    signalTitle = '机会信号';
    signalText = `超卖占比处于近一年 ${underPctile.toFixed(0)}% 分位，超卖压力持续释放，市场可能修复反弹，可适度关注超跌方向。`;
  } else if (underPctile != null && underPctile <= 15 && overPctile != null && overPctile <= 30) {
    signalTitle = '均衡运行';
    signalText = '超买与超卖占比均处于低位，市场情绪平稳，趋势行情中可持有观察。';
  }

  return (
    <Card
      title={<span>机会与风险分析<span className="ml-2 text-xs font-normal text-tertiary-text">KDJ {meta.label}超买/超卖占比监控 · 数据截至 {data?.latest_date ?? '--'}</span></span>}
      extra={
        <button
          type="button"
          onClick={() => void load(board)}
          className="flex items-center gap-1 text-xs text-secondary-text hover:text-foreground"
        >
          {loading ? <Loader2 className="h-3 w-3 animate-spin" /> : null}
          刷新
        </button>
      }
    >
      {error && <div className="py-3 text-sm" style={{ color: UP }}>{error}</div>}
      {!error && !data && (
        <div className="flex items-center justify-center py-16 text-secondary-text">
          <Spin size="small" className="mr-2" />
          {loading ? '计算中（首查可能触发增量统计，约 10-30 秒）…' : '加载中…'}
        </div>
      )}
      {data && (
        <>
          {/* 顶部徽章行 */}
          <div className="mb-2 flex flex-wrap justify-end gap-2">
            <RangeBadge label="市场状态" value={data.market_state} color={data.market_state === '偏热' ? UP : data.market_state === '偏冷' ? '#38bdf8' : '#e2e8f0'} />
            <RangeBadge label="操作评级" value={data.rating} color={GOLD} />
            <RangeBadge label="综合评价" value={<span>{data.score} <span className="text-[10px] text-tertiary-text">/ 100</span></span>} />
          </div>
          {/* 4 统计卡 */}
          <div className="grid grid-cols-2 gap-2 md:grid-cols-4">
            <StatCard
              label={`${meta.label}个股`}
              value={data.stock_n.toLocaleString('zh-CN')}
              sub={`参与统计个股 · ${data.latest_date}`}
            />
            <StatCard
              label="风险值（超买占比）"
              value={fmtPct(last?.over_pct)}
              valueColor={RISK_COLOR}
              accent={RISK_COLOR}
              sub={<>{chg(last?.over_pct, prev?.over_pct) ?? '--'} · 近一年分位 {overPctile == null ? '--' : `${overPctile.toFixed(1)}%`}</>}
            />
            <StatCard
              label="机会值（超卖占比）"
              value={fmtPct(last?.under_pct)}
              valueColor={OPP_COLOR}
              accent={OPP_COLOR}
              sub={<>{chg(last?.under_pct, prev?.under_pct) ?? '--'} · 近一年分位 {underPctile == null ? '--' : `${underPctile.toFixed(1)}%`}</>}
            />
            <StatCard
              label={meta.indexName}
              value={last?.sh_close?.toFixed(2) ?? '--'}
              valueColor={(last?.sh_pct ?? 0) >= 0 ? UP : DOWN}
              sub={
                last?.sh_pct == null ? last?.date : (
                  <span style={{ color: last.sh_pct >= 0 ? UP : DOWN }}>
                    {last.sh_pct >= 0 ? '▲' : '▼'} 当日 {last.sh_pct >= 0 ? '+' : ''}{last.sh_pct.toFixed(2)}% · {last.date}
                  </span>
                )
              }
            />
          </div>
          {/* 板块切换 + 区间切换 */}
          <div className="mt-2 flex items-center justify-between">
            <div className="flex items-center gap-3">
              <div className="text-sm font-medium text-foreground">机会风险 vs {meta.indexName}</div>
              <div className="flex items-center gap-1 rounded-md border border-white/10 bg-black/20 p-0.5 text-xs">
                {(Object.keys(BOARD_META) as KdjBoard[]).map((k) => (
                  <button
                    key={k}
                    type="button"
                    onClick={() => switchBoard(k)}
                    className={`rounded px-2 py-0.5 ${board === k ? 'bg-white/15 font-medium text-foreground' : 'text-secondary-text hover:text-foreground'}`}
                    title={k === 'all' ? '全部 A 股' : k === 'cyb' ? '创业板成分股（300/301/302 开头）' : '科创板成分股（688/689 开头）'}
                  >
                    {BOARD_META[k].label}
                  </button>
                ))}
              </div>
            </div>
            <div className="flex items-center gap-1 rounded-md border border-white/10 bg-black/20 p-0.5 text-xs">
              {(['1m', '3m', '1y', '3y'] as RangeKey[]).map((k) => (
                <button
                  key={k}
                  type="button"
                  onClick={() => setRange(k)}
                  className={`rounded px-2 py-0.5 ${range === k ? 'bg-white/15 font-medium text-foreground' : 'text-secondary-text hover:text-foreground'}`}
                >
                  {k === '1m' ? '1月' : k === '3m' ? '3月' : k === '1y' ? '1年' : '3年'}
                </button>
              ))}
            </div>
          </div>
        </>
      )}
      {/* 常驻挂载：init effect 只跑一次，条件渲染会让 ref 拿不到导致图表空白 */}
      <div ref={containerRef} className="mt-1 h-[420px] w-full" />
      {data && (
        <>
          <div className="mt-1 text-[10px] text-tertiary-text">
            {data.note} · 默认展示 1 年，可切换区间 · {meta.indexName}为右轴 · 曲线经 3 日移动平均平滑显示（悬浮数值为当日真实值）
          </div>
          {/* 智能策略解读 */}
          <div className="mt-3 rounded-lg border border-white/10 bg-black/20 p-3">
            <div className="mb-2 flex items-center justify-between">
              <div className="text-sm font-medium text-foreground">智能策略解读</div>
              <div className="text-[10px] text-tertiary-text">分析日期 {data.latest_date}</div>
            </div>
            <div className="flex flex-wrap items-start gap-4">
              <ScoreRing score={data.score} />
              <div className="min-w-[260px] flex-1">
                <div className="text-xs font-medium text-secondary-text">市场概览</div>
                <p className="mt-1 text-xs leading-5 text-secondary-text">
                  截至 {data.latest_date}，{meta.label} {data.stock_n.toLocaleString('zh-CN')} 只个股中，{' '}
                  <span style={{ color: RISK_COLOR }}>{(last?.over_n ?? 0).toLocaleString('zh-CN')} 只</span>处于 KDJ 超买区
                  （K、D 值同时高于 75），占比 <span style={{ color: RISK_COLOR }}>{fmtPct(last?.over_pct)}</span>，近一年分位 {overPctile == null ? '--' : `${overPctile.toFixed(1)}%`}；{' '}
                  <span style={{ color: OPP_COLOR }}>{(last?.under_n ?? 0).toLocaleString('zh-CN')} 只</span>处于超卖区
                  （K、D 值同时低于 15），占比 <span style={{ color: OPP_COLOR }}>{fmtPct(last?.under_pct)}</span>，近一年分位 {underPctile == null ? '--' : `${underPctile.toFixed(1)}%`}；{' '}
                  {meta.indexName}收于 <span className="font-mono">{last?.sh_close?.toFixed(2) ?? '--'}</span>
                  {last?.sh_pct != null && (
                    <span style={{ color: last.sh_pct >= 0 ? UP : DOWN }}>（{last.sh_pct >= 0 ? '+' : ''}{last.sh_pct.toFixed(2)}%）</span>
                  )}
                  。
                </p>
              </div>
              <div className="min-w-[220px] flex-1 rounded-md border border-white/10 bg-black/30 p-2.5">
                <div className="flex items-center gap-1.5 text-xs font-medium text-foreground">
                  {signalTitle === '风险提示'
                    ? <TrendingDown className="h-3.5 w-3.5" style={{ color: RISK_COLOR }} />
                    : <TrendingUp className="h-3.5 w-3.5" style={{ color: OPP_COLOR }} />}
                  {signalTitle}
                </div>
                <p className="mt-1 text-xs leading-5 text-secondary-text">{signalText}</p>
              </div>
            </div>
          </div>
        </>
      )}
    </Card>
  );
};

export default OpportunityRiskPanel;
