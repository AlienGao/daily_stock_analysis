import type React from 'react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { Modal, Segmented, Select, Tooltip } from 'antd';
import { fetchLadder, type LadderHistoryItem, type LadderResponse } from '../../api/ladder';
import type { SectorLeader } from '../../api/sectorPhase';
import {
  C, HighlightChanges, MiniPlot, Panel, PlotLegend, STAGE_BG, STAGE_CHAR, STAGE_COLORS,
  StageTag, num, pctText, type MiniSeries,
} from './SectorPhasePanel';

type BoardFilter = 'all' | '1' | '2' | '3' | 'more';
type SortKey = 'boards' | 'first' | 'sealed' | 'amount' | 'turn' | 'floatValue' | 'openings';
type ChartMode = 'count' | 'rate' | 'cap';

const BOARD_OPTIONS: { label: string; value: BoardFilter }[] = [
  { label: '全部', value: 'all' },
  { label: '首板', value: '1' },
  { label: '二板', value: '2' },
  { label: '三板', value: '3' },
  { label: '三板+', value: 'more' },
];

const SORT_OPTIONS = [
  { label: '连板优先', value: 'boards' },
  { label: '首封最早', value: 'first' },
  { label: '封单最大', value: 'sealed' },
  { label: '成交最大', value: 'amount' },
  { label: '换手最高', value: 'turn' },
  { label: '流通市值最大', value: 'floatValue' },
  { label: '开板最多', value: 'openings' },
];

const CAP_OPTIONS = [
  { label: '全部流通市值', value: '' },
  { label: '≤ 50 亿元', value: '50' },
  { label: '≤ 100 亿元', value: '100' },
  { label: '≤ 200 亿元', value: '200' },
];

const shortDay = (v?: string | null) => (v ? v.slice(5) : '—');
const timeLabel = (v?: string | null) => v || '—';

const Sparkline: React.FC<{ values: (number | null)[]; color: string }> = ({ values, color }) => {
  const pts = values.filter((v): v is number => v != null && Number.isFinite(v));
  if (pts.length < 2) return null;
  const lo = Math.min(...pts);
  const hi = Math.max(...pts);
  const span = hi - lo || 1;
  const w = 72;
  const h = 28;
  const d = values.map((v, i) => {
    if (v == null || !Number.isFinite(v)) return null;
    const x = (i / Math.max(1, values.length - 1)) * w;
    const y = h - 3 - ((v - lo) / span) * (h - 6);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  }).filter(Boolean) as string[];
  return (
    <svg width={w} height={h} viewBox={`0 0 ${w} ${h}`} className="shrink-0 overflow-visible">
      <polyline fill="none" stroke={color} strokeWidth={1.6} strokeLinejoin="round" strokeLinecap="round" points={d.join(' ')} />
    </svg>
  );
};

const MetricCard: React.FC<{
  title: string;
  value: number | null | undefined;
  unit: string;
  sub: React.ReactNode;
  spark: (number | null)[];
  color: string;
}> = ({ title, value, unit, sub, spark, color }) => (
  <div className="rounded-xl border border-border/50 bg-card/70 p-4">
    <div className="flex items-start justify-between gap-2">
      <div className="text-xs font-medium text-secondary-text">{title}</div>
      <Sparkline values={spark} color={color} />
    </div>
    <div className="mt-1 flex items-baseline gap-1">
      <span className="font-mono text-[26px] font-semibold leading-none" style={{ color }}>
        {num(value, 0)}
      </span>
      <span className="text-xs text-secondary-text">{unit}</span>
    </div>
    <div className="mt-1.5 text-[11px] text-tertiary-text">{sub}</div>
  </div>
);

const BoardPill: React.FC<{ boards: number }> = ({ boards }) => (
  <span
    className="inline-block rounded px-1.5 py-0.5 font-mono text-[11px] font-semibold"
    style={{
      color: boards > 1 ? C.pos : C.flat,
      background: boards > 1 ? 'rgba(248,113,113,0.16)' : 'rgba(148,163,184,0.10)',
    }}
  >
    {boards} 板
  </span>
);

export const LadderPanel: React.FC<{ sectorFilter?: string }> = ({ sectorFilter = '' }) => {
  const [data, setData] = useState<LadderResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [activeDay, setActiveDay] = useState<string>('');
  const [board, setBoard] = useState<BoardFilter>('all');
  const [cap, setCap] = useState<string>('');
  const [industry, setIndustry] = useState<string>(sectorFilter);
  const [sort, setSort] = useState<SortKey>('boards');
  const [chartMode, setChartMode] = useState<ChartMode>('count');
  const [range, setRange] = useState<20 | 60>(20);
  const [detail, setDetail] = useState<SectorLeader | null>(null);
  const ladderRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!sectorFilter) return;
    setIndustry(sectorFilter);
    requestAnimationFrame(() => {
      ladderRef.current?.scrollIntoView({ behavior: 'smooth', block: 'start' });
    });
  }, [sectorFilter]);

  useEffect(() => {
    let alive = true;
    setLoading(true);
    fetchLadder(activeDay || undefined)
      .then((d) => {
        if (!alive) return;
        setData(d);
        setError(null);
        if (!activeDay && d.active_day) setActiveDay(d.active_day);
      })
      .catch((e: Error) => { if (alive) setError(e.message); })
      .finally(() => { if (alive) setLoading(false); });
    return () => { alive = false; };
  }, [activeDay]);

  const history = useMemo(() => data?.history ?? [], [data]);
  const windowHistory = useMemo(() => history.slice(-range), [history, range]);
  const chartHistory = useMemo(() => windowHistory.slice(-20), [windowHistory]);
  const activeStat: LadderHistoryItem | undefined = useMemo(
    () => history.find((h) => h.day === activeDay) ?? history[history.length - 1],
    [history, activeDay],
  );
  const rotation = data?.rotation ?? [];
  const activeRotation = rotation[rotation.length - 1];
  const activeDays = rotation.map((r) => r.day);
  const heatIndustries = data?.heat_industries ?? [];

  // 行业演化 · 涨停热度：按当日涨停家数降序
  const heatRows = useMemo(() => {
    if (!activeRotation) return [] as string[];
    return heatIndustries
      .filter((name) => (activeRotation.heat[name]?.n ?? 0) > 0)
      .sort((a, b) =>
        (activeRotation.heat[b]?.n ?? 0) - (activeRotation.heat[a]?.n ?? 0) ||
        (activeRotation.heat[b]?.repeat ?? 0) - (activeRotation.heat[a]?.repeat ?? 0) ||
        a.localeCompare(b, 'zh'),
      );
  }, [activeRotation, heatIndustries]);

  const allLeaders = useMemo(
    () => Object.values(data?.leaders ?? {}).sort(
      (a, b) => b.boards - a.boards || (a.first ?? '99').localeCompare(b.first ?? '99') || a.code.localeCompare(b.code),
    ),
    [data],
  );

  const leaderSectors = useMemo(
    () => [...new Set(allLeaders.map((v) => v.sector).filter(Boolean))].sort((a, b) => a.localeCompare(b, 'zh')),
    [allLeaders],
  );
  const parentSectors = useMemo(
    () => [...new Set(allLeaders.map((v) => v.related_name).filter(Boolean))].sort((a, b) => a.localeCompare(b, 'zh')),
    [allLeaders],
  );

  const activeLeaders = useMemo(() => {
    const capNum = cap ? Number(cap) : null;
    const list = allLeaders.filter((v) => {
      if (industry && v.sector !== industry && v.related_name !== industry) return false;
      if (capNum != null && (v.float_value == null || v.float_value > capNum)) return false;
      if (board === 'more') return v.boards >= 3;
      if (board !== 'all') return v.boards === Number(board);
      return true;
    });
    const numDesc = (a: SectorLeader, b: SectorLeader, key: keyof SectorLeader) =>
      ((b[key] as number | null | undefined) ?? -Infinity) - ((a[key] as number | null | undefined) ?? -Infinity);
    if (sort === 'first') {
      list.sort((a, b) => (a.first ?? '99').localeCompare(b.first ?? '99') || numDesc(a, b, 'boards'));
    } else if (sort !== 'boards') {
      list.sort((a, b) => numDesc(a, b, sort) || numDesc(a, b, 'boards') || (a.first ?? '99').localeCompare(b.first ?? '99'));
    }
    return list;
  }, [allLeaders, board, cap, industry, sort]);

  const secondBoardCount = useMemo(
    () => allLeaders.filter((v) => v.boards === 2).length,
    [allLeaders],
  );

  const chartSeries: MiniSeries[] = useMemo(() => {
    if (chartMode === 'count') {
      return [
        { name: '首板', values: chartHistory.map((h) => h.first), color: C.pos, unit: ' 家' },
        { name: '连板', values: chartHistory.map((h) => h.repeat), color: C.gold, unit: ' 家' },
        { name: '炸板', values: chartHistory.map((h) => h.broken), color: C.violet, unit: ' 家' },
      ];
    }
    if (chartMode === 'rate') {
      return [
        { name: '封板率', values: chartHistory.map((h) => h.seal), color: C.blue, unit: '%' },
        { name: '晋级率', values: chartHistory.map((h) => h.promotion), color: C.gold, unit: '%' },
        { name: '昨板上涨率', values: chartHistory.map((h) => h.wins), color: C.pos, unit: '%' },
      ];
    }
    return [
      { name: '涨停家数', values: chartHistory.map((h) => h.limits), color: C.pos, unit: ' 家' },
      { name: `流通市值 ≤ ${cap || '100'} 亿`, values: chartHistory.map((h) => h.caps?.[cap || '100'] ?? null), color: C.gold, unit: ' 家' },
    ];
  }, [chartMode, chartHistory, cap]);

  const chartFoot = useMemo(() => {
    if (!activeStat) return '';
    const dayCount = chartHistory.filter((h) => h.limits != null).length;
    if (chartMode === 'count') {
      return `三板及以上 ${num(activeStat.third, 0)} 家，最高 ${num(activeStat.height, 0)} 板。连板包含三板及以上。`;
    }
    if (chartMode === 'rate') {
      return `今日封板率 ${pctText(activeStat.seal)}，晋级率 ${pctText(activeStat.promotion)}，昨涨停样本上涨率 ${pctText(activeStat.wins)}。`;
    }
    const n = activeStat.caps?.[cap || '100'];
    const share = n != null && activeStat.limits ? (100 * n / activeStat.limits) : null;
    return `流通市值不超过 ${cap || '100'} 亿元的涨停股有 ${num(n, 0)} 家，占当日涨停池 ${pctText(share)}。`;
  }, [activeStat, chartHistory, chartMode, cap]);

  const selectDay = (day: string) => {
    setActiveDay(day);
    setIndustry('');
  };

  if (error) {
    return <div className="rounded-xl border border-border/50 bg-card/70 p-8 text-center text-sm text-red-400">{error}</div>;
  }

  return (
    <div className="flex flex-col gap-3">
      {/* 顶部四张 KPI */}
      <div className="grid grid-cols-2 gap-3 xl:grid-cols-4">
        <MetricCard
          title="涨停池"
          value={activeStat?.limits}
          unit="家"
          sub={`炸板 ${num(activeStat?.broken, 0)} 家 · 封板 ${pctText(activeStat?.seal)}`}
          spark={chartHistory.map((h) => h.limits)}
          color={C.pos}
        />
        <MetricCard
          title="首板"
          value={activeStat?.first}
          unit="家"
          sub={`二板 ${num(secondBoardCount, 0)} 家`}
          spark={chartHistory.map((h) => h.first)}
          color={C.blue}
        />
        <MetricCard
          title="连板"
          value={activeStat?.repeat}
          unit="家"
          sub={`三板及以上 ${num(activeStat?.third, 0)} 家`}
          spark={chartHistory.map((h) => h.repeat)}
          color={C.gold}
        />
        <MetricCard
          title="最高高度"
          value={activeStat?.height}
          unit="板"
          sub={`晋级率 ${pctText(activeStat?.promotion)}`}
          spark={chartHistory.map((h) => h.height)}
          color={C.pos}
        />
      </div>

      {/* 中部：行业演化 · 涨停热度 + 涨停梯队 */}
      <div className="grid grid-cols-1 gap-3 xl:grid-cols-2">
        <Panel
          title="行业演化 · 涨停热度"
          right={activeRotation ? <span className="text-[11px] text-tertiary-text">{shortDay(activeDays[0])} 至 {shortDay(activeRotation.day)}</span> : undefined}
          subtitle={`${heatRows.length} 个行业 · 点击行业筛选右侧梯队，再点清除`}
        >
          {loading && !activeRotation ? (
            <div className="py-8 text-center text-xs text-tertiary-text">加载中…</div>
          ) : (
            <div className="max-h-[420px] overflow-auto">
              <table className="w-full border-collapse text-[11px]">
                <thead className="sticky top-0 z-10 bg-card">
                  <tr className="text-tertiary-text">
                    <th className="sticky left-0 z-20 bg-card px-1 py-1 text-left font-medium">行业</th>
                    {activeDays.map((d, i) => (
                      <th key={d} className="px-0.5 py-1 text-center font-mono text-[9px] font-normal">
                        {i % 4 === 0 || i === activeDays.length - 1 ? d.slice(-2) : ''}
                      </th>
                    ))}
                    <th className="px-1 py-1 text-left font-medium">当日阶段</th>
                    <th className="px-1 py-1 text-right font-medium">涨停</th>
                  </tr>
                </thead>
                <tbody>
                  {heatRows.map((name) => {
                    const info = activeRotation?.heat[name];
                    const picked = industry === name;
                    return (
                      <tr
                        key={name}
                        onClick={() => setIndustry(picked ? '' : name)}
                        className={`cursor-pointer border-t border-border/20 hover:bg-muted/30 ${picked ? 'bg-primary/10' : ''}`}
                      >
                        <td className="sticky left-0 z-10 max-w-[100px] truncate bg-card px-1 py-1 font-medium text-foreground" title={name}>
                          {name}
                        </td>
                        {rotation.map((r) => {
                          const q = r.heat[name];
                          const col = STAGE_COLORS[q?.phase ?? '资料不足'] ?? C.flat;
                          const ch = q?.phase === '未上榜' ? '·' : (STAGE_CHAR[q?.phase ?? '资料不足'] ?? '?');
                          return (
                            <td key={r.day} className="px-0.5 py-0.5 text-center">
                              <Tooltip title={`${r.day}　${name}　${q?.phase ?? '缺记录'}${q?.n != null ? `　${q.n} 家` : ''}`}>
                                <span
                                  className="inline-flex h-[17px] w-[17px] items-center justify-center rounded-[3px] font-mono text-[9px]"
                                  style={{ color: col, background: STAGE_BG[q?.phase ?? '资料不足'] ?? 'transparent' }}
                                >
                                  {ch}
                                </span>
                              </Tooltip>
                            </td>
                          );
                        })}
                        <td className="px-1 py-1"><StageTag stage={info?.phase ?? '资料不足'} /></td>
                        <td className="px-1 py-1 text-right font-mono tabular-nums">{num(info?.n, 0)} 家</td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
              {!heatRows.length && !loading ? (
                <div className="py-6 text-center text-xs text-tertiary-text">暂无涨停热度记录</div>
              ) : null}
            </div>
          )}
          <div className="mt-2 text-[11px] text-tertiary-text">
            <HighlightChanges text={activeRotation?.heat[industry]?.reason || '启、续、高、退、观分别标记阶段，浅点表示未上榜，问号表示资料不足。'} />
          </div>
        </Panel>

        <div ref={ladderRef}>
        <Panel
          title="涨停梯队"
          right={
            <div className="flex items-center gap-1">
              <Segmented<BoardFilter> size="small" value={board} onChange={setBoard} options={BOARD_OPTIONS} />
            </div>
          }
          subtitle={`首板 ${num(activeStat?.first, 0)} 家 · 连板 ${num(activeStat?.repeat, 0)} 家 · 最高 ${num(activeStat?.height, 0)} 板`}
        >
          <div className="mb-2 flex flex-wrap items-center gap-2">
            <Select<string>
              size="small"
              value={industry}
              onChange={setIndustry}
              options={[
                { label: '全部行业', value: '' },
                ...(leaderSectors.length
                  ? [{ label: '二级行业', options: leaderSectors.map((k) => ({ label: k, value: k })) }]
                  : []),
                ...(parentSectors.length
                  ? [{ label: '一级行业', options: parentSectors.map((k) => ({ label: k, value: k })) }]
                  : []),
              ]}
              className="min-w-[130px]"
            />
            <Select<string> size="small" value={cap} onChange={setCap} options={CAP_OPTIONS} className="min-w-[130px]" />
            <Select<SortKey> size="small" value={sort} onChange={setSort} options={SORT_OPTIONS} className="min-w-[130px]" />
            <span className="ml-auto font-mono text-[11px] text-tertiary-text">{activeLeaders.length} / {allLeaders.length} 家</span>
          </div>
          <div className="max-h-[392px] overflow-auto">
            <table className="w-full border-collapse text-[11px]">
              <thead className="sticky top-0 z-10 bg-card text-tertiary-text">
                <tr>
                  <th className="px-1.5 py-1.5 text-left font-medium">股票</th>
                  <th className="px-1.5 py-1.5 text-left font-medium">所属行业</th>
                  <th className="px-1.5 py-1.5 text-left font-medium">连板</th>
                  <th className="px-1.5 py-1.5 text-left font-medium">首封</th>
                  <th className="px-1.5 py-1.5 text-left font-medium">末封</th>
                  <th className="px-1.5 py-1.5 text-right font-medium">开板</th>
                  <th className="px-1.5 py-1.5 text-right font-medium">换手率</th>
                  <th className="px-1.5 py-1.5 text-right font-medium">成交亿</th>
                  <th className="px-1.5 py-1.5 text-right font-medium">封单亿</th>
                  <th className="px-1.5 py-1.5 text-right font-medium">流通亿</th>
                </tr>
              </thead>
              <tbody>
                {activeLeaders.map((v) => (
                  <tr key={v.code} className="border-t border-border/20 hover:bg-muted/25">
                    <td className="px-1.5 py-1.5">
                      <button type="button" onClick={() => setDetail(v)} className="text-left text-foreground hover:text-primary" title={`${v.code} · 查看涨停信息`}>
                        <span className="block whitespace-nowrap font-medium">{v.name || v.code}</span>
                        <span className="block font-mono text-[10px] text-tertiary-text">{v.code}</span>
                      </button>
                    </td>
                    <td className="px-1.5 py-1.5 whitespace-nowrap text-secondary-text">{v.sector || '—'}</td>
                    <td className="px-1.5 py-1.5"><BoardPill boards={v.boards} /></td>
                    <td className="px-1.5 py-1.5 font-mono text-[10px] text-secondary-text">{timeLabel(v.first?.slice(0, 5))}</td>
                    <td className="px-1.5 py-1.5 font-mono text-[10px] text-secondary-text">{timeLabel(v.last?.slice(0, 5))}</td>
                    <td className="px-1.5 py-1.5 text-right font-mono tabular-nums">{num(v.openings, 0)}</td>
                    <td className="px-1.5 py-1.5 text-right font-mono tabular-nums">{pctText(v.turn, 1)}</td>
                    <td className="px-1.5 py-1.5 text-right font-mono tabular-nums">{num(v.amount, 2)}</td>
                    <td className="px-1.5 py-1.5 text-right font-mono tabular-nums">{num(v.seal_amount, 2)}</td>
                    <td className="px-1.5 py-1.5 text-right font-mono tabular-nums">{num(v.float_value, 1)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            {!activeLeaders.length && !loading ? (
              <div className="py-8 text-center text-xs text-tertiary-text">该条件下没有记录，请调整行业、板数或流通市值。</div>
            ) : null}
          </div>
          <div className="mt-2 text-[11px] text-tertiary-text">
            {sort === 'boards' ? '连板优先时，同高度按首封时间排序。' : ''}点击股名查看当日涨停信息。
          </div>
        </Panel>
        </div>
      </div>

      {/* 底部：涨停梯队演化 + 历史梯队 */}
      <div className="grid grid-cols-1 gap-3 xl:grid-cols-2">
        <Panel
          title="涨停梯队演化"
          right={<Segmented<ChartMode> size="small" value={chartMode} onChange={setChartMode} options={[
            { label: '家数', value: 'count' },
            { label: '接力', value: 'rate' },
            { label: '流通市值', value: 'cap' },
          ]} />}
          subtitle={chartMode === 'count' ? '涨停池与炸板池 · 首板和连板按当天连板数区分'
            : chartMode === 'rate' ? '晋级率为昨涨停池中今日再度涨停的比例'
              : '直接采用涨停池当日流通市值，可在上方梯队切换上限'}
        >
          <PlotLegend series={chartSeries} />
          <MiniPlot days={chartHistory.map((h) => h.day)} series={chartSeries} height={184} zero />
          <div className="mt-2 text-[11px] text-tertiary-text"><HighlightChanges text={chartFoot} /></div>
          <div className="mt-1 text-[11px] text-tertiary-text">
            近 {chartHistory.length} 个交易日有 {chartHistory.filter((h) => h.limits != null).length} 日涨停池，空档不补零。
          </div>
        </Panel>

        <Panel
          title="历史梯队"
          right={<Segmented<20 | 60> size="small" value={range} onChange={setRange} options={[
            { label: '20 日', value: 20 },
            { label: '60 日', value: 60 },
          ]} />}
          subtitle="点击交易日切换全页观测 · 家数和连板高度均为全市场口径"
        >
          <div className="max-h-[290px] overflow-auto">
            <table className="w-full border-collapse text-[11px]">
              <thead className="sticky top-0 z-10 bg-card text-tertiary-text">
                <tr>
                  {['日期', '涨停', '首板', '连板', '三板+', '最高', '晋级率', '封板率'].map((h, i) => (
                    <th key={h} className={`px-1.5 py-1.5 font-medium ${i === 0 ? 'text-left' : 'text-right'}`}>{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {windowHistory.slice().reverse().map((h) => {
                  const active = h.day === activeDay;
                  return (
                    <tr
                      key={h.day}
                      onClick={() => selectDay(h.day)}
                      className={`cursor-pointer border-t border-border/20 hover:bg-muted/25 ${active ? 'bg-primary/10' : ''}`}
                    >
                      <td className="px-1.5 py-1 font-mono" style={{ color: active ? C.gold : undefined }}>{h.day}</td>
                      <td className="px-1.5 py-1 text-right font-mono tabular-nums">{num(h.limits, 0)}</td>
                      <td className="px-1.5 py-1 text-right font-mono tabular-nums">{num(h.first, 0)}</td>
                      <td className="px-1.5 py-1 text-right font-mono tabular-nums">{num(h.repeat, 0)}</td>
                      <td className="px-1.5 py-1 text-right font-mono tabular-nums">{num(h.third, 0)}</td>
                      <td className="px-1.5 py-1 text-right font-mono tabular-nums">{num(h.height, 0)}</td>
                      <td className="px-1.5 py-1 text-right font-mono tabular-nums">{pctText(h.promotion, 1)}</td>
                      <td className="px-1.5 py-1 text-right font-mono tabular-nums">{pctText(h.seal, 1)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </Panel>
      </div>

      <Modal
        open={Boolean(detail)}
        onCancel={() => setDetail(null)}
        footer={null}
        title={detail ? `${detail.name || detail.code} ${detail.code} · 涨停信息` : ''}
        width={420}
      >
        {detail ? (
          <dl className="grid grid-cols-[90px_1fr] gap-y-2 text-xs">
            {[
              ['交易日期', activeDay],
              ['所属行业', detail.sector || '—'],
              ['细分行业', detail.sub_sector || '—'],
              ['连板高度', `${detail.boards} 板`],
              ['涨跌幅', `${detail.pct_chg != null ? `${detail.pct_chg.toFixed(2)}%` : '—'}`],
              ['首次封板', timeLabel(detail.first)],
              ['最后封板', timeLabel(detail.last)],
              ['开板次数', `${num(detail.openings, 0)} 次`],
              ['流通市值', `${num(detail.float_value, 3)} 亿元`],
              ['封单金额', `${num(detail.seal_amount, 3)} 亿元`],
              ['成交额', `${num(detail.amount, 3)} 亿元`],
              ['换手率', pctText(detail.turn, 2)],
            ].map(([k, v]) => (
              <React.Fragment key={k}>
                <dt className="text-tertiary-text">{k}</dt>
                <dd className="text-foreground">{v}</dd>
              </React.Fragment>
            ))}
          </dl>
        ) : null}
        <div className="mt-3 text-[11px] text-tertiary-text">仅列示所选交易日的涨停池信息。横线表示该项缺测。</div>
      </Modal>
    </div>
  );
};
