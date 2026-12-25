import React, { useEffect, useMemo, useRef, useState } from 'react';
import * as echarts from 'echarts/core';
import { BarChart } from 'echarts/charts';
import { GridComponent, TooltipComponent } from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import { Loader2, RefreshCw } from 'lucide-react';
import { DatePicker } from 'antd';
import dayjs, { type Dayjs } from 'dayjs';
import { fetchEtfFlowBoard, fetchEtfFlowRank, fetchEtfThemeBoard, fetchEtfThemeRank, type EtfFlowBoardResponse, type EtfFlowRankResponse } from '../../api/publicFund';
import { indicatorBg, indicatorDetailValues } from '../../utils/indicatorSignals';

echarts.use([BarChart, GridComponent, TooltipComponent, CanvasRenderer]);

// 时间范围 → 交易日天数
const RANGE_OPTIONS: { label: string; value: '1m' | '3m' | '1y' | '3y'; days: number }[] = [
  { label: '近一个月', value: '1m', days: 22 },
  { label: '近3个月', value: '3m', days: 66 },
  { label: '近一年', value: '1y', days: 250 },
  { label: '近3年', value: '3y', days: 730 },
];

// 单元格背景强度：|差值| 越大越深
const cellBg = (v: number | null): string => {
  if (v == null) return 'transparent';
  const a = Math.min(0.82, 0.08 + (Math.abs(v) / 140) * 0.74);
  return v > 0 ? `rgba(239,68,68,${a.toFixed(3)})` : `rgba(34,197,94,${a.toFixed(3)})`;
};

const fmt = (v: number | null): string =>
  v == null ? '--' : `${v > 0 ? '+' : ''}${v.toFixed(1)}`;

const textColor = (v: number | null): string => {
  if (v == null) return 'var(--text-tertiary, #64748b)';
  return v > 0 ? '#fecaca' : '#bbf7d0';
};

/** 资金看板：宽基 / 行业主题 ETF 按类型聚合的日规模差值热力表（红=净流入，绿=净流出） */
const FundFlowBoard: React.FC<{ kind?: 'base' | 'theme' }> = ({ kind = 'base' }) => {
  const isTheme = kind === 'theme';
  const fetchRank = isTheme ? fetchEtfThemeRank : fetchEtfFlowRank;
  const title = isTheme ? '行业主题 ETF 资金看板' : '资金看板';
  const rankTitle = isTheme ? '行业主题 ETF · 区间净流入排行' : '宽基 ETF · 区间净流入排行';
  const defaultNote = isTheme
    ? '行业主题 ETF 按类型聚合，单元格 = 当日总规模 − 前一交易日总规模（亿元）'
    : '宽基 ETF 按类型聚合，单元格 = 当日总规模 − 前一交易日总规模（亿元）';
  const [data, setData] = useState<EtfFlowBoardResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [err, setErr] = useState<string | null>(null);
  const [range, setRange] = useState<'1m' | '3m' | '1y' | '3y'>('1m');
  // 技术指标信号日期（null=最新交易日）；切换日期只刷新指标表，不重载看板
  const [indicatorDate, setIndicatorDate] = useState<string | null>(null);
  const [indicatorLoading, setIndicatorLoading] = useState(false);
  const [indicatorErr, setIndicatorErr] = useState<string | null>(null);
  const boardReqSeq = useRef(0);
  const indicatorReqSeq = useRef(0);
  const days = RANGE_OPTIONS.find((o) => o.value === range)?.days ?? 22;

  // 底部汇总行：当前时间范围内各分类累计净流入（列求和，口径与排行图逐日累加一致）
  const colSums = React.useMemo(() => {
    if (!data || data.rows.length === 0) return [];
    const n = data.rows[0].vals.length;
    return Array.from({ length: n }, (_, i) => {
      const vs = data.rows.map((r) => r.vals[i]).filter((v) => v != null) as number[];
      return vs.length ? Math.round(vs.reduce((a, v) => a + v, 0) * 10) / 10 : null;
    });
  }, [data]);

  // 汇总行背景：按汇总值自身量级归一化亮度（数值越大底色越深，整体比单元格柔和）
  const sumBg = React.useCallback(
    (v: number | null): string | undefined => {
      if (v == null) return undefined;
      const mags = colSums.filter((s) => s != null && s !== 0) as number[];
      const mx = mags.length ? Math.max(...mags.map(Math.abs)) : 0;
      // 归一化到 0.18~0.62 的透明度区间（比单元格 0.82 上限更柔和）
      const a = mx > 0 ? 0.18 + (Math.abs(v) / mx) * 0.44 : 0.18;
      return v > 0 ? `rgba(220,60,60,${a.toFixed(3)})` : `rgba(28,150,90,${a.toFixed(3)})`;
    },
    [colSums],
  );

  // 成本线/浮盈行（仅宽基）：后端返回 cost 字段时展示
  const hasCostRows = !!(data && !isTheme && data.cost && Object.keys(data.cost).length > 0);
  // 技术指标表（仅宽基）：横轴与热力图宽基列一致（去掉右端“汇总”列）
  const indicatorData = !isTheme && data?.indicators?.rows?.length ? data.indicators : null;
  const indicatorCats = useMemo(
    () => (data ? data.cols.filter((c) => c !== '汇总') : []),
    [data],
  );
  const indicatorLatestDate = indicatorData?.latest_date || indicatorData?.date || '';
  const indicatorAvailable = useMemo(
    () => new Set(indicatorData?.available_dates ?? []),
    [indicatorData],
  );
  const indicatorActiveDate = indicatorDate ?? indicatorData?.date ?? '';
  const disabledIndicatorDate = (current: Dayjs): boolean => {
    if (!current) return false;
    const ds = current.format('YYYY-MM-DD');
    if (indicatorLatestDate && ds > indicatorLatestDate) return true;
    if (indicatorAvailable.size > 0) return !indicatorAvailable.has(ds);
    return false;
  };
  // 底部固定行高（px），用于 sticky bottom 偏移：浮盈在最底(0)、成本线(38)、汇总(76)
  const FOOT_H = 38;

  const load = (d: number = days, date: string | null = indicatorDate) => {
    const seq = ++boardReqSeq.current;
    // 区间/刷新会重新拉取看板与指标，作废进行中的指标单项请求
    indicatorReqSeq.current += 1;
    setIndicatorLoading(false);
    setIndicatorErr(null);
    setLoading(true);
    setErr(null);
    const request = isTheme ? fetchEtfThemeBoard(d) : fetchEtfFlowBoard(d, date);
    request
      .then((resp) => {
        if (seq !== boardReqSeq.current) return;
        setData(resp);
      })
      .catch((e: unknown) => {
        if (seq !== boardReqSeq.current) return;
        setErr(e instanceof Error ? e.message : String(e));
      })
      .finally(() => {
        if (seq === boardReqSeq.current) setLoading(false);
      });
  };

  const loadIndicators = (date: string) => {
    const prevDate = indicatorDate;
    const seq = ++indicatorReqSeq.current;
    setIndicatorDate(date);
    setIndicatorLoading(true);
    setIndicatorErr(null);
    fetchEtfFlowBoard(days, date)
      .then((resp) => {
        if (seq !== indicatorReqSeq.current) return;
        // 输入非交易日/超范围日期时后端会落至最近可用交易日，选择器同步为实际生效日期
        setIndicatorDate(resp.indicators?.date ?? date);
        setData((cur) => (cur ? { ...cur, indicators: resp.indicators } : resp));
      })
      .catch((e: unknown) => {
        if (seq !== indicatorReqSeq.current) return;
        setIndicatorDate(prevDate);
        setIndicatorErr(e instanceof Error ? e.message : String(e));
      })
      .finally(() => {
        if (seq === indicatorReqSeq.current) setIndicatorLoading(false);
      });
  };

  useEffect(() => {
    load(days);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [range]);

  // 区间净流入排行
  const [rank, setRank] = useState<EtfFlowRankResponse | null>(null);
  const [rankLoading, setRankLoading] = useState(true);
  const [rankPeriod, setRankPeriod] = useState<'5d' | '21d' | 'ytd'>('21d');
  const chartRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    setRankLoading(true);
    fetchRank(rankPeriod)
      .then((r) => setRank(r))
      .catch(() => setRank(null))
      .finally(() => setRankLoading(false));
  }, [rankPeriod]);

  useEffect(() => {
    if (!chartRef.current || !rank || rank.items.length === 0) return;
    const chart = echarts.init(chartRef.current);
    // 升序渲染（值最大的显示在最上方）
    const asc = [...rank.items].reverse();
    chart.setOption({
      grid: { left: 88, right: 66, top: 8, bottom: 24 },
      xAxis: {
        type: 'value',
        axisLabel: { color: '#94a3b8', fontSize: 11, formatter: (v: number) => `${v}` },
        splitLine: { lineStyle: { color: 'rgba(255,255,255,0.06)' } },
      },
      yAxis: {
        type: 'category',
        data: asc.map((it) => it.name),
        axisLabel: { color: '#cbd5e1', fontSize: 12 },
        axisLine: { lineStyle: { color: 'rgba(255,255,255,0.15)' } },
        axisTick: { show: false },
      },
      tooltip: {
        trigger: 'item',
        backgroundColor: 'rgba(15,20,30,0.95)',
        borderColor: 'rgba(255,255,255,0.15)',
        textStyle: { color: '#e2e8f0', fontSize: 12 },
        formatter: (p: { name: string; value: number }) =>
          `${p.name}：${p.value > 0 ? '+' : ''}${p.value.toFixed(1)} 亿`,
      },
      series: [
        {
          type: 'bar',
          data: asc.map((it) => ({
            value: it.value,
            itemStyle: {
              color: it.value >= 0 ? '#ef4444' : '#22c55e',
              opacity: 0.85,
              borderRadius: 2,
            },
          })),
          barMaxWidth: 14,
          label: {
            show: true,
            position: 'right',
            color: '#e2e8f0',
            fontSize: 11,
            formatter: (p: { value: number }) => `${p.value > 0 ? '+' : ''}${p.value.toFixed(0)}`,
          },
        },
      ],
    });
    const onResize = () => chart.resize();
    window.addEventListener('resize', onResize);
    return () => {
      window.removeEventListener('resize', onResize);
      chart.dispose();
    };
  }, [rank]);

  return (
    <div className="flex flex-col gap-2">
      {indicatorData && (
        <div className="overflow-hidden rounded-lg border border-white/10 bg-black/20">
          <div className="flex flex-wrap items-center justify-between gap-2 px-3 py-2">
            <div>
              <h3 className="text-sm font-semibold text-foreground">宽基技术指标信号</h3>
              <p className="mt-0.5 text-[11px] text-tertiary-text">
                单元格为指标数值（顺序同条件） · 红底=满足，绿底=不满足，灰=数据不足
                {indicatorData.date ? ` · 指标日期 ${indicatorData.date}` : ''}
                {indicatorErr ? <span className="ml-2 text-red-400">指标加载失败：{indicatorErr}</span> : null}
              </p>
            </div>
            <div className="flex items-center gap-3 text-[11px] text-tertiary-text">
              <span className="flex items-center gap-1">
                <span className="inline-block h-2.5 w-2.5 rounded-sm bg-red-500/80" />
                满足
              </span>
              <span className="flex items-center gap-1">
                <span className="inline-block h-2.5 w-2.5 rounded-sm bg-green-500/80" />
                不满足
              </span>
              <span className="flex items-center gap-1.5">
                {indicatorLoading && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
                <DatePicker
                  size="small"
                  allowClear={false}
                  format="YYYY-MM-DD"
                  value={indicatorActiveDate ? dayjs(indicatorActiveDate) : null}
                  disabled={loading || indicatorLoading}
                  disabledDate={disabledIndicatorDate}
                  onChange={(d) => {
                    if (d) loadIndicators(d.format('YYYY-MM-DD'));
                  }}
                  style={{ width: 132 }}
                />
              </span>
            </div>
          </div>
          <div className="overflow-x-auto border-t border-white/10">
            <table className="w-full table-fixed text-[13px]">
              <thead>
                <tr>
                  <th className="w-[104px] border-b border-r border-white/10 bg-[#12141c] px-2 py-2 text-left font-medium text-secondary-text">
                    指标
                  </th>
                  {indicatorCats.map((c) => (
                    <th
                      key={c}
                      className="border-b border-white/10 bg-[#12141c] px-2 py-2 text-center font-medium whitespace-nowrap text-secondary-text"
                    >
                      {c}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {indicatorData.rows.map((row) => {
                  return (
                    <tr key={row.key} className="hover:bg-white/5">
                      <td
                        className="border-b border-r border-white/10 bg-[#12141c] px-2 py-2"
                        title={row.condition ? `${row.label}：${row.condition}` : row.label}
                      >
                        <div className="font-medium leading-tight text-foreground">{row.label}</div>
                        {row.condition && (
                          <div className="mt-0.5 truncate text-[10px] leading-tight text-tertiary-text">
                            {row.condition}
                          </div>
                        )}
                      </td>
                      {indicatorCats.map((c) => {
                        const v = row.values?.[c] ?? null;
                        const detail = row.details?.[c];
                        const detailValues = indicatorDetailValues(detail);
                        const status = v == null ? '数据不足' : v ? '满足' : '不满足';
                        const title = `${c} · ${row.label}：${status}（${row.condition || row.label}${
                          detail ? ` · ${detail}` : ''
                        }）`;
                        return (
                          <td
                            key={c}
                            className={`border-b border-white/5 px-1 py-1.5 text-center font-mono tabular-nums ${
                              v == null ? 'text-[11px] font-semibold' : 'text-[10px] font-medium'
                            }`}
                            style={{
                              background: indicatorBg(v),
                              color: v == null ? 'var(--text-tertiary, #64748b)' : '#ffffff',
                            }}
                            title={title}
                          >
                            {v == null || detailValues.length === 0 ? (
                              '--'
                            ) : (
                              <div className="flex flex-col items-center gap-0.5 leading-[1.25]">
                                {detailValues.map((value, i) => (
                                  <span key={`${value}-${i}`} className="whitespace-nowrap">
                                    {value}
                                  </span>
                                ))}
                              </div>
                            )}
                          </td>
                        );
                      })}
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
      )}
      <div className="flex items-center justify-between">
        <div>
          <h2 className="text-lg font-semibold text-foreground">{title}</h2>
          <p className="mt-0.5 text-xs text-tertiary-text">
            {data?.note ?? defaultNote}
            {data?.rows.length ? ` · 数据截至 ${data.rows[0].date}` : ''}
          </p>
        </div>
        <div className="flex items-center gap-2">
          <div className="flex overflow-hidden rounded-md border border-white/10">
            {RANGE_OPTIONS.map((o) => (
              <button
                key={o.value}
                onClick={() => setRange(o.value)}
                className="px-2.5 py-1 text-xs"
                style={{
                  color: range === o.value ? '#e2e8f0' : '#94a3b8',
                  background: range === o.value ? 'rgba(255,255,255,0.12)' : 'transparent',
                }}
              >
                {o.label}
              </button>
            ))}
          </div>
          <button
            onClick={() => load()}
            className="flex items-center gap-1 rounded-md border border-white/10 px-2 py-1 text-xs text-secondary-text hover:bg-white/5"
            disabled={loading}
          >
            <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
            刷新
          </button>
        </div>
      </div>

      {loading && !data ? (
        <div className="flex h-64 items-center justify-center text-secondary-text">
          <Loader2 className="mr-2 h-5 w-5 animate-spin" />
          资金看板数据加载中…
        </div>
      ) : err ? (
        <div className="rounded-lg border border-red-500/30 bg-red-500/10 px-3 py-2 text-sm text-red-400">
          加载失败：{err}
        </div>
      ) : data && data.rows.length > 0 ? (
        <div className="relative">
        <div className="max-h-[68vh] overflow-auto rounded-lg border border-white/10 bg-black/20">
          <table
            className="w-full table-fixed text-[13px]"
            style={{
              // separate：collapse 下折叠边框由表格层绘制，sticky 表头/表尾盖不住滚动内容会透色
              borderCollapse: 'separate',
              borderSpacing: 0,
              ...(isTheme ? { minWidth: data.cols.length * 78 + 112 } : {}),
            }}
          >
            <thead className="sticky top-0 z-20">
              <tr>
                <th className="sticky left-0 z-30 w-[104px] border-b border-r border-white/10 bg-[#12141c] px-2 py-2 text-left font-medium text-secondary-text">
                  日期
                </th>
                {data.cols.map((c, i) => {
                  const isSumCol = i === data.cols.length - 1;
                  return (
                    <th
                      key={c}
                      className={`border-b border-white/10 bg-[#12141c] px-2 py-2 text-center font-medium whitespace-nowrap ${
                        isSumCol ? 'sticky right-0 z-30 text-foreground' : 'text-secondary-text'
                      }`}
                      style={isSumCol ? { borderLeft: '2px solid rgba(255,255,255,0.18)' } : undefined}
                    >
                      {c}
                    </th>
                  );
                })}
              </tr>
            </thead>
            <tbody>
              {data.rows.map((r) => (
                <tr key={r.date} className="hover:bg-white/5">
                  <td className="sticky left-0 z-10 border-b border-r border-white/10 bg-[#12141c] px-2 py-2 font-mono tabular-nums text-secondary-text whitespace-nowrap">
                    {r.date}
                  </td>
                  {r.vals.map((v, i) => {
                    const isSum = i === r.vals.length - 1;
                    return (
                      <td
                        key={i}
                        className={`border-b border-white/5 px-2 py-2 text-center font-mono tabular-nums ${isSum ? 'font-semibold' : ''} ${isSum && isTheme ? 'sticky right-0 z-10' : ''}`}
                        style={{
                          background: isSum
                            ? `linear-gradient(0deg, ${cellBg(v) || 'rgba(255,255,255,0.06)'}, ${cellBg(v) || 'rgba(255,255,255,0.06)'}), #12141c`
                            : cellBg(v),
                          color: textColor(v),
                          borderLeft: isSum ? '2px solid rgba(255,255,255,0.18)' : undefined,
                        }}
                        title={`${data.cols[i]}：${v == null ? '无数据' : `${v > 0 ? '净流入' : '净流出'} ${Math.abs(v).toFixed(1)} 亿`}`}
                      >
                        {fmt(v)}
                      </td>
                    );
                  })}
                </tr>
              ))}
            </tbody>
            {colSums.length > 0 && (
              <tfoot>
                <tr>
                  <th
                    className="sticky left-0 z-30 h-[38px] border-r border-white/10 bg-[#12141c] px-2 py-2 text-left font-medium text-secondary-text"
                    style={{ bottom: hasCostRows ? FOOT_H * 2 : 0, borderTop: '2px solid rgba(255,255,255,0.18)' }}
                    title={`${RANGE_OPTIONS.find((o) => o.value === range)?.label}各分类累计净流入（亿元）`}
                  >
                    汇总
                  </th>
                  {colSums.map((v, i) => {
                    const isSum = i === colSums.length - 1;
                    // 汇总行：红绿背景区分正负，亮度按量级归一化，白字
                    const bg = sumBg(v);
                    return (
                      <th
                        key={i}
                        className={`sticky h-[38px] border-white/10 px-2 py-2 text-center font-mono tabular-nums font-semibold ${isSum && isTheme ? 'right-0 z-30' : 'z-20'}`}
                        style={{
                          bottom: hasCostRows ? FOOT_H * 2 : 0,
                          borderTop: '2px solid rgba(255,255,255,0.18)',
                          background: bg
                            ? `linear-gradient(0deg, ${bg}, ${bg}), #12141c`
                            : '#12141c',
                          color: v == null ? 'var(--text-tertiary, #64748b)' : '#ffffff',
                          borderLeft: isSum ? '2px solid rgba(255,255,255,0.18)' : undefined,
                        }}
                      >
                        {fmt(v)}
                      </th>
                    );
                  })}
                </tr>
                {hasCostRows && (
                <tr>
                  <th
                    className="sticky left-0 z-30 h-[38px] border-r border-white/10 bg-[#12141c] px-2 py-2 text-left font-medium text-secondary-text"
                    style={{ bottom: FOOT_H, borderTop: '1px solid rgba(255,255,255,0.10)' }}
                    title="区间买入成本（指数点位）：仅取净流入日，每日买入份额 = 当日净流入 ÷ 当日指数收盘价，成本 = 累计净买入 ÷ 累计份额（VWAP 口径）。悬浮各列查看现价与净流入"
                  >
                    成本线
                  </th>
                  {data.cols.map((c, i) => {
                    const isSum = i === data.cols.length - 1;
                    const it = data.cost?.[c];
                    // 成本值颜色跟随盈亏：浮盈红 / 浮亏绿（中国惯例）
                    const color =
                      it?.pl_pct == null
                        ? 'var(--text-tertiary, #64748b)'
                        : it.pl_pct > 0
                          ? '#f87171'
                          : it.pl_pct < 0
                            ? '#4ade80'
                            : '#e2e8f0';
                    const tip = it?.cost == null
                      ? undefined
                      : `成本 ${it.cost} · 现价 ${it.current ?? '--'} · 浮盈 ${it.pl_pct > 0 ? '+' : ''}${it.pl_pct ?? '--'}% · 区间净流入 ${it.inflow > 0 ? '+' : ''}${it.inflow ?? '--'} 亿 · ${it.days} 个净流入交易日`;
                    return (
                      <th
                        key={c}
                        title={tip}
                        className={`sticky h-[38px] border-white/10 bg-[#12141c] px-2 py-2 text-center font-mono tabular-nums text-[12px] font-semibold ${isSum && isTheme ? 'right-0 z-30' : 'z-20'}`}
                        style={{
                          bottom: FOOT_H,
                          borderTop: '1px solid rgba(255,255,255,0.10)',
                          color,
                          borderLeft: isSum ? '2px solid rgba(255,255,255,0.18)' : undefined,
                        }}
                      >
                        {it?.cost != null ? it.cost.toFixed(1) : '--'}
                      </th>
                    );
                  })}
                </tr>
                )}
                {hasCostRows && (
                <tr>
                  <th
                    className="sticky bottom-0 left-0 z-30 h-[38px] border-r border-white/10 bg-[#12141c] px-2 py-2 text-left font-medium text-secondary-text"
                    style={{ borderTop: '1px solid rgba(255,255,255,0.10)' }}
                    title="现价相对区间买入成本的涨跌幅：正为浮盈（红），负为浮亏（绿）"
                  >
                    浮盈
                  </th>
                  {data.cols.map((c, i) => {
                    const isSum = i === data.cols.length - 1;
                    const it = data.cost?.[c];
                    // 浮盈红 / 浮亏绿（中国惯例）
                    const color =
                      it?.pl_pct == null
                        ? 'var(--text-tertiary, #64748b)'
                        : it.pl_pct > 0
                          ? '#f87171'
                          : it.pl_pct < 0
                            ? '#4ade80'
                            : '#e2e8f0';
                    return (
                      <th
                        key={c}
                        title={it?.pl_pct == null ? undefined : `${c} 浮盈 ${it.pl_pct > 0 ? '+' : ''}${it.pl_pct}%（现价 ${it.current ?? '--'} vs 成本 ${it.cost ?? '--'}）`}
                        className={`sticky bottom-0 h-[38px] border-white/10 bg-[#12141c] px-2 py-2 text-center font-mono tabular-nums text-[12px] font-semibold ${isSum && isTheme ? 'right-0 z-30' : 'z-20'}`}
                        style={{
                          borderTop: '1px solid rgba(255,255,255,0.10)',
                          color,
                          borderLeft: isSum ? '2px solid rgba(255,255,255,0.18)' : undefined,
                        }}
                      >
                        {it?.pl_pct != null ? `${it.pl_pct > 0 ? '+' : ''}${it.pl_pct.toFixed(2)}%` : '--'}
                      </th>
                    );
                  })}
                </tr>
                )}
              </tfoot>
            )}
          </table>
        </div>
        {loading && (
          <div className="absolute inset-0 z-40 flex items-center justify-center rounded-lg bg-black/45">
            <Loader2 className="mr-2 h-5 w-5 animate-spin text-secondary-text" />
            <span className="text-sm text-secondary-text">数据加载中…</span>
          </div>
        )}
        </div>
      ) : (
        <div className="text-sm text-tertiary-text">暂无数据</div>
      )}

      <div className="rounded-lg border border-white/10 bg-black/20 p-3">
        <div className="mb-2 flex items-center justify-between">
          <div>
            <h3 className="text-sm font-semibold text-foreground">{rankTitle}</h3>
            <p className="mt-0.5 text-[11px] text-tertiary-text">
              {rank ? `区间累计净流入（亿元） · 数据截至 ${rank.end_date}` : '区间累计净流入（亿元）'}
            </p>
          </div>
          <div className="flex overflow-hidden rounded-md border border-white/10">
            {([['5d', '5天'], ['21d', '21天'], ['ytd', '今年以来']] as const).map(([v, label]) => (
              <button
                key={v}
                onClick={() => setRankPeriod(v)}
                className="px-2.5 py-1 text-xs"
                style={{
                  color: rankPeriod === v ? '#e2e8f0' : '#94a3b8',
                  background: rankPeriod === v ? 'rgba(255,255,255,0.12)' : 'transparent',
                }}
              >
                {label}
              </button>
            ))}
          </div>
        </div>
        {rankLoading && !rank ? (
          <div className="flex h-52 items-center justify-center text-secondary-text">
            <Loader2 className="mr-2 h-4 w-4 animate-spin" />
            排行数据计算中…
          </div>
        ) : rank && rank.items.length > 0 ? (
          <div ref={chartRef} style={{ height: Math.max(220, rank.items.length * 30 + 40) }} />
        ) : (
          <div className="py-8 text-center text-sm text-tertiary-text">暂无排行数据</div>
        )}
      </div>

      <div className="text-[11px] text-tertiary-text">
        颜色深浅代表变动幅度：正（净流入）红色越深、负（净流出）绿色越深。数据源 Tushare
        etf_share_size，交易所次日早上更新前一日数据。
      </div>
    </div>
  );
};

export default FundFlowBoard;
