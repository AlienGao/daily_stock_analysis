// 机会与风险分析面板：KDJ 全市场超买/超卖占比 vs 上证指数（复刻参考工具布局）
// 红线=风险值（超买占比 K>75 且 D>75）、绿线=机会值（超卖占比 K<15 且 D<15）、蓝线=上证（右轴）
import type React from 'react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { AutoComplete, Button, Card, Drawer, Input, Segmented, Spin, Table, Tooltip } from 'antd';
import { ChevronDown, ChevronUp, Loader2, Search, Star, TrendingDown, TrendingUp, Trophy, X } from 'lucide-react';
import * as echarts from 'echarts/core';
import { LineChart, ScatterChart } from 'echarts/charts';
import {
  GridComponent,
  DataZoomComponent,
  TooltipComponent,
  LegendComponent,
  MarkAreaComponent,
  MarkPointComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import {
  fetchKdjBreadth,
  fetchOpriskScorePercentiles,
  fetchOpriskRiseRankings,
  fetchOpriskStrategySummaries,
  fetchStockKdjScoresLatest,
  fetchStockPeriodSeries,
  fetchTopMovers,
  searchOverlaySymbols,
  type KdjBoard,
  type KdjBreadthPoint,
  type KdjBreadthResponse,
  type OpriskRankItem,
  type OpriskRiseRankingsResponse,
  type OpriskStrategySummariesResponse,
  type OpriskStrategySegment,
  type OpriskStrategySummary,
  type StockPeriodSeriesResponse,
} from '../../api/publicFund';
import { hkStockApi } from '../../api/hkMonitor';
import {
  OPRISK_CAUSAL_WINDOW_DAYS,
  causalScoreDeclineDays,
  findCausalMedianEntrySegments,
  findRiseStartConfirmations,
  findScoreDeclineSegments,
  mergeCausalRiseSegments,
  refineCausalEntryStart,
} from '../../utils/opportunityRiskSegments';
import { compareLossRatio, favRowDefaultCmp } from '../../utils/opportunityRiskSort';
import { normalizeQuery } from '../../utils/normalizeQuery';
import { matchesPinyinKeyword } from '../../utils/pinyinSearch';
import {
  collectOpriskTopAppearances,
  collectOpriskTopProfitRatios,
  opriskRankViewData,
  pickHighestScoredProfitTop,
  type OpriskRankMode,
} from '../../utils/opportunityRiskAppearances';
import { TechnicalScoreBadge, TechnicalScorePartsTags, TechnicalScoreTooltipContent } from '../common';

echarts.use([CanvasRenderer, LineChart, ScatterChart, GridComponent, DataZoomComponent, TooltipComponent, LegendComponent, MarkAreaComponent, MarkPointComponent]);

const UP = '#ef4444';
const DOWN = '#22c55e';
const RISK_COLOR = '#ef4444'; // 风险值（超买占比）红
const OPP_COLOR = '#22c55e'; // 机会值（超卖占比）绿
const SH_COLOR = '#6366f1'; // 上证蓝
const STOCK_COLOR = '#f59e0b'; // 叠加个股期间涨跌幅（橙）
const GOLD = '#eab308';
const CAUSAL_START_DOT_COLOR = '#facc15'; // 因果上升段开始圆点（黄）
const CAUSAL_END_DOT_COLOR = '#38bdf8'; // 因果上升段结束圆点（蓝）

const SCORE_STRATEGY_CARDS = [
  { key: 'cyb-return', boardLabel: '创业板', modeLabel: '收益榜' },
  { key: 'cyb-win', boardLabel: '创业板', modeLabel: '胜率榜' },
  { key: 'star-return', boardLabel: '科创板', modeLabel: '收益榜' },
  { key: 'star-win', boardLabel: '科创板', modeLabel: '胜率榜' },
] as const;

type ScoreStrategyTab = 'segment' | 'latest';

type ScoreStrategyDisplayPick = {
  code: string;
  market: 'A' | 'HK';
  name: string | null;
  score: number | null;
  top5Rank: number | null;
  avgProfitPct: number | null;
  count: number | null;
  latest: boolean;
  segmentStart: string | null;
  segmentEnd: string | null;
};

const buildScoreStrategyDisplayPick = (
  tab: ScoreStrategyTab,
  strategy: OpriskStrategySummary | null,
  latestPick: ReturnType<typeof pickHighestScoredProfitTop>,
): ScoreStrategyDisplayPick | null => {
  if (tab === 'latest') {
    if (!latestPick) return null;
    return {
      code: latestPick.code,
      market: latestPick.market,
      name: latestPick.name ?? null,
      score: latestPick.score,
      top5Rank: latestPick.rank,
      avgProfitPct: latestPick.avgProfitPct,
      count: latestPick.count,
      latest: true,
      segmentStart: null,
      segmentEnd: null,
    };
  }
  const seg = strategy?.segments.length ? strategy.segments[strategy.segments.length - 1] : null;
  if (!seg || !seg.code || !seg.market) return null;
  return {
    code: seg.code,
    market: seg.market,
    name: seg.name ?? null,
    score: seg.score ?? null,
    top5Rank: seg.top5_rank ?? null,
    avgProfitPct: seg.avg_profit_ratio ?? null,
    count: null,
    latest: false,
    segmentStart: seg.start,
    segmentEnd: seg.end,
  };
};

const SCORE_RANK_BADGE_STYLES: Record<number, {
  color: string;
  backgroundColor: string;
  borderColor: string;
}> = {
  1: { color: '#facc15', backgroundColor: 'rgba(250,204,21,0.16)', borderColor: 'rgba(250,204,21,0.55)' },
  2: { color: '#e2e8f0', backgroundColor: 'rgba(226,232,240,0.14)', borderColor: 'rgba(226,232,240,0.45)' },
  3: { color: '#fb923c', backgroundColor: 'rgba(251,146,60,0.16)', borderColor: 'rgba(251,146,60,0.5)' },
  4: { color: '#60a5fa', backgroundColor: 'rgba(96,165,250,0.14)', borderColor: 'rgba(96,165,250,0.45)' },
};

const StrategySegmentsTooltipContent = ({ segments }: { segments: OpriskStrategySegment[] }) => (
  <div className="w-[340px] text-xs">
    <div className="mb-1 flex items-center justify-between gap-2 text-[11px] text-secondary-text">
      <span>近一年上升段选股明细</span>
      <span className="text-[10px] text-tertiary-text">近期在前 · 共 {segments.length} 段</span>
    </div>
    {[...segments].reverse().map((seg) => {
      const ret = seg.stage_return_pct;
      return (
        <div
          key={`${seg.start}|${seg.end}`}
          className="flex items-center justify-between gap-3 border-b border-white/5 py-1.5 last:border-0"
        >
          <div className="min-w-0">
            <div className="truncate text-xs font-medium text-foreground">
              {seg.name ?? seg.code ?? '未选出'}
              {seg.name && seg.code ? (
                <span className="ml-1 font-mono text-[10px] font-normal text-tertiary-text">{seg.code}</span>
              ) : null}
            </div>
            <div className="mt-0.5 font-mono text-[10px] text-tertiary-text">
              {seg.start} → {seg.end}
            </div>
          </div>
          <span
            className="shrink-0 font-mono text-xs font-medium"
            style={{ color: ret == null ? undefined : ret >= 0 ? UP : DOWN }}
          >
            {ret == null ? '--' : `${ret >= 0 ? '+' : ''}${ret.toFixed(2)}%`}
          </span>
        </div>
      );
    })}
  </div>
);

type RangeKey = '1m' | '3m' | '1y' | '3y' | '5y' | 'all';
const RANGE_KEYS: RangeKey[] = ['1m', '3m', '1y', '3y', '5y', 'all'];
const RANGE_DAYS: Record<Exclude<RangeKey, 'all'>, number> = { '1m': 31, '3m': 92, '1y': 366, '3y': 1096, '5y': 1826 };
const RANGE_LABEL: Record<RangeKey, string> = { '1m': '1月', '3m': '3月', '1y': '1年', '3y': '3年', '5y': '5年', all: '全量' };

type SegmentSource = 'history' | 'causal';
const SEGMENT_SOURCE_KEYS: SegmentSource[] = ['history', 'causal'];
const SEGMENT_SOURCE_LABEL: Record<SegmentSource, string> = {
  history: '历史回测时段',
  causal: '因果判断时段',
};

// 显示层平滑：3 日居中移动平均（tooltip/统计卡仍显示当日真实值）
// 末尾 2 点无法构成完整居中窗口，直接用真实值，避免截断窗口把最新一天的拐点抹平
const smooth3Values = (arr: (number | null)[]): (number | null)[] =>
  arr.map((v, i) => {
    if (i >= arr.length - 2) return v;
    const win = [arr[i - 1], v, arr[i + 1]].filter((x): x is number => x != null);
    return win.length ? win.reduce((a, b) => a + b, 0) / win.length : v;
  });

// 当日综合评分（与 tooltip/顶部口径一致）：50 + (超卖分位 − 超买分位)/2，clip 0-100
const compositeScoreOf = (p: KdjBreadthPoint): number =>
  Math.max(0, Math.min(100, Math.round(50 + ((p.under_pctile_1y ?? 0) - (p.over_pctile_1y ?? 0)) / 2)));

// 因果判断口径的上升段（返回索引基于入参 points）：逐日滚动截取一年历史启动点，
// 风险值低于风险中位数且机会值高于机会值中位数时作为候选起点，再按「下一交易日
// 评分下降且风险值上升」逐日后移；结束点沿用旧版综合评分分档连降（只按评分，
// 不要求风险值上升）分段的结束日，不再使用反向中位数条件。
// 历史启动点按完整点位序列识别（与卡片统计一致），当日状态只在有指数收盘的交易日判断。
const causalRiseSegsForPoints = (points: KdjBreadthPoint[]): { a: number; b: number }[] => {
  const tradeIdxs: number[] = [];
  const dates: string[] = [];
  const risks: number[] = [];
  const opportunities: number[] = [];
  const scores: (number | null)[] = [];
  for (let i = 0; i < points.length; i += 1) {
    const p = points[i];
    if (
      p.sh_close == null
      || p.over_pct == null
      || p.under_pct == null
    ) continue;
    tradeIdxs.push(i);
    dates.push(p.date);
    risks.push(p.over_pct);
    opportunities.push(p.under_pct);
    scores.push(
      p.over_pctile_1y != null && p.under_pctile_1y != null ? compositeScoreOf(p) : null,
    );
  }
  if (!dates.length) return [];
  const historicalOver = points.map((p) => p.over_pct);
  const historicalSmoothed = smooth3Values(historicalOver);
  const startIndices = findZigzagSegments(historicalSmoothed).rise.map((s) => s.a);
  const startSamples = findRiseStartConfirmations(historicalSmoothed, startIndices).map(
    ({ a, confirm }) => ({
      date: points[a].date,
      confirmDate: confirm < points.length ? points[confirm].date : '9999-12-31',
      risk: points[a].over_pct,
      opportunity: points[a].under_pct,
    }),
  );
  const entrySegments = findCausalMedianEntrySegments({
    dates,
    riskValues: risks,
    opportunityValues: opportunities,
    startSamples,
    windowDays: OPRISK_CAUSAL_WINDOW_DAYS,
  });
  // 只使用已结束的旧版分段结束日；仍延续到数据末尾的旧段没有确认结束事件。
  const oldEndIndices = findScoreDeclineSegments(scores, causalScoreDeclineDays)
    .map((s) => s.b)
    .filter((b) => b < dates.length - 1);
  return mergeCausalRiseSegments(
    entrySegments.map((s) => refineCausalEntryStart(s.a, s.b, risks, scores)),
    oldEndIndices,
    dates.length,
  )
    .map((s) => ({ a: tradeIdxs[s.a], b: tradeIdxs[s.b] }));
};

// 之字转折段识别：基于传入序列（平滑后），幅度 ≥2 个百分点才确认一段（过滤小幅抖动）。
// 返回上升段（低→高）与下降段（高→低）列表；末尾仍在延伸的趋势段框到最后一点
const RISE_TH = 2;
const findZigzagSegments = (vals: (number | null)[]): { rise: { a: number; b: number }[]; fall: { a: number; b: number }[] } => {
  const zig: { idx: number; kind: 'L' | 'H' }[] = [];
  let trend: 0 | 1 | -1 = 0; // 0=未定 1=上升找高点 -1=下降找低点
  let ext = 0; // 当前趋势的极值候选
  let minIdx = 0; // 未定阶段最低点候选（上升确认时作为起点低点）
  for (let i = 1; i < vals.length; i++) {
    const v = vals[i];
    if (v == null) continue;
    const ev = vals[ext];
    if (ev == null) { ext = i; minIdx = i; continue; }
    if (trend === 0) {
      if (v < vals[minIdx]) minIdx = i;
      if (v - vals[minIdx] >= RISE_TH) { zig.push({ idx: minIdx, kind: 'L' }); trend = 1; ext = i; }
    } else if (trend === 1) {
      if (v >= ev) ext = i;
      else if (ev - v >= RISE_TH) { zig.push({ idx: ext, kind: 'H' }); trend = -1; ext = i; }
    } else {
      if (v <= ev) ext = i;
      else if (v - ev >= RISE_TH) { zig.push({ idx: ext, kind: 'L' }); trend = 1; ext = i; }
    }
  }
  const rise: { a: number; b: number }[] = [];
  const fall: { a: number; b: number }[] = [];
  for (let k = 0; k + 1 < zig.length; k++) {
    if (zig[k].kind === 'L' && zig[k + 1].kind === 'H') rise.push({ a: zig[k].idx, b: zig[k + 1].idx });
    else if (zig[k].kind === 'H' && zig[k + 1].kind === 'L') fall.push({ a: zig[k].idx, b: zig[k + 1].idx });
  }
  if (trend === 1 && zig.length && zig[zig.length - 1].kind === 'L') rise.push({ a: zig[zig.length - 1].idx, b: ext });
  if (trend === -1 && zig.length && zig[zig.length - 1].kind === 'H') fall.push({ a: zig[zig.length - 1].idx, b: ext });
  return { rise, fall };
};

// 板块切换：全市场 / 创业板 / 科创板（cyb/star 为板块成分股实时计算）
const BOARD_META: Record<KdjBoard, { label: string; indexName: string; indexColor: string }> = {
  all: { label: '全市场', indexName: '上证指数', indexColor: SH_COLOR },
  cyb: { label: '创业板', indexName: '创业板指', indexColor: SH_COLOR },
  star: { label: '科创板', indexName: '科创50', indexColor: SH_COLOR },
};


// 收藏标的：本地 localStorage 持久化（机会风险面板专用）
type FavStock = { code: string; market: 'A' | 'HK'; name: string; addedAt: number };
const FAV_KEY = 'dsa-oprisk-favorite-stocks';
// 收藏表格覆盖的板块模式
const FAV_BOARDS: KdjBoard[] = ['all', 'cyb', 'star'];

// 段裁剪到 [iStart, iEnd] 窗口后，逐段计算段内首末收盘涨跌 %（口径与主图卡片一致）
const calcSegPcts = (
  closeByDate: Map<string, number>,
  bpts: KdjBreadthPoint[],
  segs: { a: number; b: number }[],
  iStart: number,
  iEnd: number,
): number[] => {
  const pcts: number[] = [];
  for (const s of segs) {
    const a = Math.max(s.a, iStart);
    const b = Math.min(s.b, iEnd);
    if (b < a) continue;
    let first: number | null = null;
    let last: number | null = null;
    for (let i = a; i <= b; i++) {
      const c = closeByDate.get(bpts[i].date);
      if (c != null && c > 0) {
        if (first == null) first = c;
        last = c;
      }
    }
    if (first != null && last != null) pcts.push((last / first - 1) * 100);
  }
  return pcts;
};
// 单段个股价格统计：段内首末有值收盘复利，并记录最低/最高收盘（labels 与 tooltip 共用）
type StockSegStats = { low: number; high: number; pct: number };
const calcStockSegStats = (
  closeByDate: Map<string, number | null>,
  pts: KdjBreadthPoint[],
  a: number,
  b: number,
): StockSegStats | null => {
  let first: number | null = null;
  let last: number | null = null;
  let low: number | null = null;
  let high: number | null = null;
  for (let i = a; i <= b; i++) {
    const c = closeByDate.get(pts[i].date);
    if (c != null && c > 0) {
      if (first == null) first = c;
      last = c;
      if (low == null || c < low) low = c;
      if (high == null || c > high) high = c;
    }
  }
  if (first == null || last == null || low == null || high == null || first <= 0) return null;
  return { low, high, pct: (last / first - 1) * 100 };
};
// 各段复利合成：∏(1 + 段涨幅) − 1；无有效段返回 null
const compoundPcts = (pcts: number[]): number | null =>
  pcts.length ? (pcts.reduce((acc, p) => acc * (1 + p / 100), 1) - 1) * 100 : null;

// 收藏表格行：一只个股 × 各板块模式下的 { 上升段, 下降段 } 复利收益
type FavScoreParts = {
  score?: number | null;
  trend_score?: number | null;
  opportunity_score?: number | null;
  overheat_score?: number | null;
};

interface FavRow extends FavScoreParts {
  fav: FavStock;
  cells: Partial<Record<KdjBoard, { rise: number | null; fall: number | null }>>;
  // 选定时间范围内个股「亏损时段」：各板块当前分段模式（上升段/下降段）中段收益 < 0 的时段数，跨板块合计
  lossTotal: number;
  segTotal: number;
  lossByBoard: Partial<Record<KdjBoard, { loss: number; total: number }>>;
  // 区间累计涨幅 %（Top 榜行用；收藏行为空）
  pct?: number | null;
}

interface OpriskScoreRankRow extends FavRow {
  score: number;
  previous_score?: number | null;
  score_change?: number | null;
}

type FavScoreSnapshot = {
  scores: Map<string, FavScoreParts>;
  dateA: string | null;
  dateHk: string | null;
};

// 评分接口与收藏/榜单行的代码格式统一为 A 股 6 位、港股 5 位数字
const favScoreKey = (market: 'A' | 'HK', code: string): string => {
  const digits = code.replace(/\D/g, '');
  const normalized = market === 'HK' ? digits.padStart(5, '0') : digits.padStart(6, '0');
  return `${market}:${normalized}`;
};

const formatScoreDate = (raw?: string | null): string | null => {
  if (!raw) return null;
  const digits = raw.replace(/\D/g, '').slice(0, 8);
  return digits.length === 8
    ? `${digits.slice(0, 4)}-${digits.slice(4, 6)}-${digits.slice(6, 8)}`
    : raw;
};

// 评分在所选区间内的百分位：样本为区间内全部有效评分，并列值取 mid-rank；
// 无有效样本或当前评分缺失返回 null。
const scorePercentileInRange = (
  scores: (number | null | undefined)[],
  value: number | null | undefined,
): number | null => {
  if (value == null || !Number.isFinite(value)) return null;
  let below = 0;
  let notAbove = 0;
  let count = 0;
  for (const v of scores) {
    if (v == null || !Number.isFinite(v)) continue;
    count += 1;
    if (v < value) below += 1;
    if (v <= value) notAbove += 1;
  }
  if (count === 0) return null;
  return Math.round((((below + notAbove) / 2) / count) * 1000) / 10;
};

type OpriskHistoryStartStats = {
  count: number;
  riskMedian: number | null;
  riskMedianPct: number | null;
  oppMedian: number | null;
  oppMedianPct: number | null;
  scoreMedian: number | null;
};

// 历史回测上升段起点统计：仅统计启动日落在 [iStart, iEnd] 的段（启动日=平滑后之字低点），
// 取起点当日风险值/机会值的中位数、这些起点值的综合评分中位数，
// 及风险/机会起点值在区间全部有效值中的 mid-rank 分位的中位数。
const opriskHistoryStartStatsForPoints = (
  points: KdjBreadthPoint[],
  iStart: number,
  iEnd: number,
): OpriskHistoryStartStats | null => {
  if (!points.length || iStart < 0 || iEnd < iStart) return null;
  const starts = findZigzagSegments(smooth3Values(points.map((p) => p.over_pct))).rise
    .filter((s) => s.a >= iStart && s.a <= iEnd);
  const riskRange = points.slice(iStart, iEnd + 1).map((p) => p.over_pct);
  const oppRange = points.slice(iStart, iEnd + 1).map((p) => p.under_pct);
  const riskStarts = starts
    .map((s) => points[s.a]?.over_pct)
    .filter((v): v is number => v != null && Number.isFinite(v));
  const oppStarts = starts
    .map((s) => points[s.a]?.under_pct)
    .filter((v): v is number => v != null && Number.isFinite(v));
  const scoreStarts = starts
    .map((s) => points[s.a])
    .filter((p) => p.over_pctile_1y != null && p.under_pctile_1y != null)
    .map((p) => compositeScoreOf(p));
  const median = (values: number[]) => {
    if (!values.length) return null;
    const sorted = [...values].sort((a, b) => a - b);
    const mid = Math.floor(sorted.length / 2);
    return sorted.length % 2 === 1
      ? sorted[mid]
      : (sorted[mid - 1] + sorted[mid]) / 2;
  };
  const medianPercentile = (values: number[], range: (number | null)[]) => {
    const percentiles = values
      .map((v) => scorePercentileInRange(range, v))
      .filter((v): v is number => v != null);
    return median(percentiles);
  };
  return {
    count: starts.length,
    riskMedian: median(riskStarts),
    riskMedianPct: medianPercentile(riskStarts, riskRange),
    oppMedian: median(oppStarts),
    oppMedianPct: medianPercentile(oppStarts, oppRange),
    scoreMedian: median(scoreStarts),
  };
};

// 各板块在窗口内的之字分段（上升段 + 下降段），只随窗口变化，不随个股重复计算
type BoardSegInfo = {
  bpts: KdjBreadthPoint[]; iStart: number; iEnd: number;
  rise: { a: number; b: number }[]; fall: { a: number; b: number }[];
};

// 单只个股在三种板块模式下的分段收益 + 亏损时段（与主图卡片同算法，窗口已裁剪）
const buildFavRow = (
  f: FavStock,
  boardSegs: Map<KdjBoard, BoardSegInfo>,
  getSeries: (key: string) => StockPeriodSeriesResponse | undefined,
  segMode: 'rise' | 'fall',
): FavRow => {
  const series = getSeries(`${f.market}:${f.code}`);
  const cells: FavRow['cells'] = {};
  const lossByBoard: FavRow['lossByBoard'] = {};
  let lossTotal = 0;
  let segTotal = 0;
  if (series?.points?.length) {
    const closeByDate = new Map(series.points.map((p) => [p.date, p.close]));
    for (const [b, bs] of boardSegs) {
      const risePcts = calcSegPcts(closeByDate, bs.bpts, bs.rise, bs.iStart, bs.iEnd);
      const fallPcts = calcSegPcts(closeByDate, bs.bpts, bs.fall, bs.iStart, bs.iEnd);
      cells[b] = { rise: compoundPcts(risePcts), fall: compoundPcts(fallPcts) };
      // 亏损时段：跟随主图当前分段模式（上升段/下降段），与主图卡片 tooltip 口径一致
      const activePcts = segMode === 'rise' ? risePcts : fallPcts;
      const loss = activePcts.filter((p) => p < 0).length;
      lossByBoard[b] = { loss, total: activePcts.length };
      lossTotal += loss;
      segTotal += activePcts.length;
    }
  }
  return { fav: f, cells, lossTotal, segTotal, lossByBoard };
};

// 该个股当前分段模式下收益最高的板块模式（无数据返回 null）
const bestFavBoard = (r: FavRow, mode: 'rise' | 'fall'): KdjBoard | null => {
  let best: KdjBoard | null = null;
  for (const b of FAV_BOARDS) {
    const v = r.cells[b]?.[mode];
    if (v == null) continue;
    if (best == null || v > (r.cells[best]?.[mode] ?? -Infinity)) best = b;
  }
  return best;
};
const loadFavorites = (): FavStock[] => {
  try {
    const arr = JSON.parse(localStorage.getItem(FAV_KEY) ?? '[]');
    return Array.isArray(arr)
      ? arr.filter((x) => x && typeof x.code === 'string' && (x.market === 'A' || x.market === 'HK'))
      : [];
  } catch { return []; }
};

// ── 收藏/Top 榜共用列定义（评分分项、板块收益、亏损时段、个股） ──
type FavTableColumn = {
  title: React.ReactNode;
  width?: number;
  align?: 'left' | 'right' | 'center';
  sorter?: (a: FavRow, b: FavRow) => number;
  showSorterTooltip?: boolean;
  defaultSortOrder?: 'ascend' | 'descend' | null;
  render: (_: unknown, r: FavRow) => React.ReactNode;
};

// 评分排行、收藏标的、上升段累计涨幅榜共用评分分项列
const SCORE_PARTS_COLUMN: FavTableColumn = {
  title: <span className="whitespace-nowrap">趋势/机会/过热</span>,
  width: 138,
  render: (_, r) => <TechnicalScorePartsTags parts={r} />,
};

// 板块收益列（跟随当前分段模式：上升只显示上升段收益，下降只显示下降段收益）
const boardColumns = (mode: 'rise' | 'fall'): FavTableColumn[] => FAV_BOARDS.map((b) => ({
  title: BOARD_META[b].label,
  align: 'right',
  width: 104,
  // 按当前分段模式收益排序，无数据排最后
  sorter: (a: FavRow, b2: FavRow) => {
    const av = a.cells[b]?.[mode];
    const bv = b2.cells[b]?.[mode];
    if (av == null && bv == null) return 0;
    if (av == null) return -1;
    if (bv == null) return 1;
    return av - bv;
  },
  showSorterTooltip: false,
  render: (_, r: FavRow) => {
    const c = r.cells[b];
    if (!c) return <span className="text-tertiary-text">--</span>;
    const v = c[mode];
    const fmt = (x: number | null) => (x == null ? '--' : `${x >= 0 ? '+' : ''}${x.toFixed(2)}%`);
    const isBest = bestFavBoard(r, mode) === b && v != null;
    return (
      <div
        className={`inline-flex min-h-[2em] flex-col items-end justify-center rounded px-1 font-mono leading-4 ${isBest ? 'bg-amber-500/15 ring-1 ring-amber-500/40' : ''}`}
        title={isBest ? `该个股在此板块模式下的${mode === 'rise' ? '上升' : '下降'}段收益最高` : undefined}
      >
        <div className="flex items-center gap-1">
          {isBest && <span className="text-[10px]" style={{ color: GOLD }}>★</span>}
          <div style={v == null ? undefined : { color: v >= 0 ? UP : DOWN }}>{fmt(v)}</div>
        </div>
      </div>
    );
  },
}));

// 盈利时段占比越高红色越深：0% 浅红 #fca5a5 → 100% 深红 #dc2626
const profitPctColor = (pct: number): string => {
  const t = Math.max(0, Math.min(100, pct)) / 100;
  const from = [252, 165, 165];
  const to = [220, 38, 38];
  const rgb = from.map((v, i) => Math.round(v + (to[i] - v) * t));
  return `rgb(${rgb[0]}, ${rgb[1]}, ${rgb[2]})`;
};

const LOSS_COLUMN: FavTableColumn = {
  title: '亏损时段',
  align: 'right',
  width: 108,
  // 亏损时段占比低者靠前；无数据（时段总数为 0）排最后
  sorter: compareLossRatio,
  showSorterTooltip: false,
  render: (_, r: FavRow) => {
    if (r.segTotal === 0) return <span className="text-tertiary-text">--</span>;
    const detail = FAV_BOARDS
      .filter((b) => r.lossByBoard[b])
      .map((b) => `${BOARD_META[b].label} ${r.lossByBoard[b]!.loss}/${r.lossByBoard[b]!.total}`)
      .join(' · ');
    const ratio = r.lossTotal / r.segTotal;
    const profitPct = ((r.segTotal - r.lossTotal) / r.segTotal) * 100;
    return (
      <div
        className="inline-flex flex-col items-end font-mono leading-4"
        title={`各板块亏损时段：${detail} · 盈利时段占比 ${profitPct.toFixed(1)}%`}
      >
        <span>
          <span className="text-sm font-bold" style={{ color: ratio >= 0.5 ? DOWN : undefined }}>
            {r.lossTotal}
          </span>
          <span className="text-[10px] text-tertiary-text"> / {r.segTotal} 时段</span>
        </span>
        <span className="text-[10px]" style={{ color: profitPctColor(profitPct) }}>
          盈利 {profitPct.toFixed(1)}%
        </span>
      </div>
    );
  },
};

// 与港股/公募评分徽标同源的分档配色
const favScoreColor = (v: number): string => (
  v >= 70 ? '#22c55e' : v >= 50 ? '#eab308' : v >= 30 ? '#f97316' : '#ef4444'
);

// 个股列：名称+最新评分+代码两行左对齐，点击切换叠加；isCur 返回该行是否为当前叠加标的
const stockColumn = (
  isCur: (r: FavRow) => boolean,
  onPick: (f: FavStock) => void,
  pickTitle = '点击切换叠加该标的',
): FavTableColumn => ({
  title: '个股',
  width: 176,
  render: (_, r) => {
    const cur = isCur(r);
    return (
      <button
        type="button"
        className={`w-full rounded px-1 py-0.5 text-left text-[11px] hover:underline ${cur ? 'bg-amber-500/15' : ''}`}
        onClick={() => onPick(r.fav)}
        title={pickTitle}
      >
        <span className="flex items-center gap-1">
          <span className="min-w-0 truncate text-secondary-text">{r.fav.name}</span>
          {r.score != null ? (
            <span onClick={(e) => e.stopPropagation()} className="shrink-0">
              <TechnicalScoreBadge
                score={r.score}
                parts={{
                  trend_score: r.trend_score,
                  opportunity_score: r.opportunity_score,
                  overheat_score: r.overheat_score,
                }}
                color={favScoreColor(r.score)}
                className="!px-1 !py-0 !text-[10px] !font-medium"
              />
            </span>
          ) : null}
          {cur && <span className="shrink-0 rounded bg-amber-500/25 px-1 text-[10px] text-amber-300">当前</span>}
        </span>
        <span className="flex items-center gap-1.5">
          <span className="font-mono text-tertiary-text">{r.fav.code}</span>
          <span className={`rounded px-1 text-[10px] ${r.fav.market === 'HK' ? 'bg-purple-500/20 text-purple-300' : 'bg-sky-500/20 text-sky-300'}`}>
            {r.fav.market === 'HK' ? '港股' : 'A股'}
          </span>
        </span>
      </button>
    );
  },
});

// Top 榜收藏按钮列：点击加入收藏（已收藏个股不会出现在 Top 榜中）
const favAddColumn = (onAdd: (f: FavStock) => void): FavTableColumn => ({
  title: '',
  width: 32,
  render: (_, r) => (
    <button
      type="button"
      onClick={() => onAdd(r.fav)}
      title="加入收藏"
      className="text-tertiary-text hover:text-foreground"
    >
      <Star className="h-3.5 w-3.5" />
    </button>
  ),
});

const RangeBadge: React.FC<{ label: string; value: React.ReactNode; color?: string }> = ({ label, value, color }) => (
  <div className="min-w-[72px] rounded-md border border-white/10 bg-black/30 px-2.5 py-1 text-center">
    <div className="text-[10px] text-tertiary-text">{label}</div>
    <div className="text-sm font-bold" style={{ color: color ?? '#e2e8f0' }}>{value}</div>
  </div>
);

const StatCard: React.FC<{
  label: string; value: React.ReactNode; valueColor?: string; sub?: React.ReactNode; accent?: string;
}> = ({ label, value, valueColor, sub, accent }) => (
  <div
    className="flex h-full min-w-[150px] flex-1 flex-col justify-center rounded-md border border-white/10 bg-black/20 px-3 py-2"
    style={accent ? { borderTop: `2px solid ${accent}` } : undefined}
  >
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

type OpriskScoreAlert = {
  board: KdjBoard;
  label: string;
  score: number;
  riskDelta: number | null;
  riskUp: boolean;
};

const OpriskScoreAlertBanner: React.FC<{ alerts: OpriskScoreAlert[] }> = ({ alerts }) => {
  const [active, setActive] = useState(0);
  const [paused, setPaused] = useState(false);

  useEffect(() => {
    if (paused || alerts.length <= 1) return;
    const timer = window.setInterval(() => {
      setActive((i) => (i + 1) % alerts.length);
    }, 4000);
    return () => window.clearInterval(timer);
  }, [alerts.length, paused]);

  if (!alerts.length) return null;
  const current = alerts[active % alerts.length];
  return (
    <div
      role="status"
      aria-live="polite"
      onMouseEnter={() => setPaused(true)}
      onMouseLeave={() => setPaused(false)}
      className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-0.5 rounded-md border px-2.5 py-1 text-xs font-medium"
      style={current.riskUp
        ? { backgroundColor: '#dc2626', borderColor: '#f87171', color: '#fff' }
        : { backgroundColor: '#facc15', borderColor: '#fde047', color: '#1f2937' }}
    >
      <span key={`${current.board}-${current.score}-${current.riskUp ? 'up' : 'flat'}`}>
        {current.label} 综合评价 {current.score} / 100
        {current.riskUp && current.riskDelta != null
          ? ` · 风险值较上一交易日上升 +${current.riskDelta.toFixed(2)}pct`
          : ''}
      </span>
      {alerts.length > 1 && (
        <span className="ml-auto shrink-0 font-mono text-[10px] opacity-70">
          {(active % alerts.length) + 1}/{alerts.length}
        </span>
      )}
    </div>
  );
};

// 上升段累计收益排行：个股悬停时展示各上升段（复利前分项）的收益阶段详情。
const OpriskRankTooltip: React.FC<{
  item: OpriskRankItem;
  windowLabel: string;
  appearance?: { rank: number; count: number };
  profitTop?: { rank: number; count: number; avgProfitPct: number };
}> = ({ item, windowLabel, appearance, profitTop }) => {
  const segTotal = item.segments.length;
  const profitSegs = item.segments.filter((s) => s.pct >= 0).length;
  const profitPct = segTotal ? (profitSegs / segTotal) * 100 : null;
  const scoreColor =
    item.score == null
      ? '#94a3b8'
      : item.score >= 70
        ? '#22c55e'
        : item.score >= 50
          ? '#eab308'
          : item.score >= 30
            ? '#f97316'
            : '#ef4444';
  return (
    <div className="text-[11px] leading-5">
      <div className="mb-1 flex items-start justify-between gap-4">
        <div className="min-w-0 font-medium text-white/85">
          {item.name ?? item.code}
          <span className="ml-1 font-mono text-white/50">{item.code}</span>
          <span className="ml-1 text-white/50">· {windowLabel}</span>
        </div>
        <div className="shrink-0 rounded border border-white/10 bg-white/[0.06] px-1.5 py-0.5 text-right leading-none">
          <div className="text-[9px] text-white/45">当前评分</div>
          <div className="mt-0.5 font-mono text-sm font-semibold" style={{ color: scoreColor }}>
            {item.score != null ? Math.round(item.score) : '--'}
          </div>
        </div>
      </div>
      {(item.trend_score != null || item.opportunity_score != null || item.overheat_score != null) && (
        <div className="mb-1 text-[10px] text-white/55">
          评分构成：趋势确认{' '}
          <span className="font-mono" style={{ color: '#60a5fa' }}>{item.trend_score ?? '--'}</span>
          {' '}· 机会{' '}
          <span className="font-mono" style={{ color: '#22c55e' }}>{item.opportunity_score ?? '--'}</span>
          {' '}· 过热{' '}
          <span className="font-mono" style={{ color: '#f97316' }}>{item.overheat_score ?? '--'}</span>
        </div>
      )}
      <div className="mb-1 text-white/65">
        上升段累计收益{' '}
        <span className="font-mono" style={{ color: item.pct >= 0 ? UP : DOWN }}>
          {item.pct >= 0 ? '+' : ''}{item.pct.toFixed(2)}%
        </span>
        {' '}· 有效覆盖 {item.days}/{item.segs_total} 个上升段
      </div>
      {appearance && (
        <div className="mb-1 text-white/65">
          全榜出现 <span className="font-mono">{appearance.count}</span> 次
          <span className="ml-1 text-white/45">· 出现次数第 {appearance.rank} 名</span>
        </div>
      )}
      {profitPct != null && (
        <div className="mb-1">
          时段内盈利时段占比{' '}
          <span className="font-mono" style={{ color: UP }}>{profitPct.toFixed(1)}%</span>
          <span className="ml-1">（盈利 {profitSegs}/{segTotal} 段）</span>
        </div>
      )}
      {profitTop && (
        <div className="mb-1 text-white/65">
          全榜平均盈利时段占比{' '}
          <span className="font-mono" style={{ color: UP }}>{profitTop.avgProfitPct.toFixed(1)}%</span>
          <span className="ml-1 text-white/45">· 第 {profitTop.rank} 名（{profitTop.count} 次上榜）</span>
        </div>
      )}
      {item.segments.length ? (
        <>
          <div className="mb-1 font-medium text-white/85">收益阶段详情（各上升段收益，复利前分项 · 近期在前）</div>
          <div className="max-h-64 overflow-y-auto">
            {[...item.segments].reverse().map((s, i) => (
              <div key={`${s.start}-${s.end}-${i}`} className="flex items-center justify-between gap-5">
                <span className="whitespace-nowrap font-mono text-white/55">{s.start} ~ {s.end}</span>
                <span className="font-mono" style={{ color: s.pct >= 0 ? UP : DOWN }}>
                  {s.pct >= 0 ? '+' : ''}{s.pct.toFixed(2)}%
                </span>
              </div>
            ))}
          </div>
        </>
      ) : (
        <div className="text-white/55">当前窗口内无有效上升段</div>
      )}
    </div>
  );
};

// 出现次数前五名：同一色系不同深浅，第 1 名最深
const OPRISK_TOP_APPEARANCE_STYLES: React.CSSProperties[] = [
  { backgroundColor: 'rgba(234, 179, 8, 0.30)', borderColor: 'rgba(234, 179, 8, 0.70)' },
  { backgroundColor: 'rgba(234, 179, 8, 0.235)', borderColor: 'rgba(234, 179, 8, 0.57)' },
  { backgroundColor: 'rgba(234, 179, 8, 0.17)', borderColor: 'rgba(234, 179, 8, 0.45)' },
  { backgroundColor: 'rgba(234, 179, 8, 0.105)', borderColor: 'rgba(234, 179, 8, 0.33)' },
  { backgroundColor: 'rgba(234, 179, 8, 0.05)', borderColor: 'rgba(234, 179, 8, 0.23)' },
];

type ScoreStrategyCardData = {
  key: string;
  boardLabel: string;
  modeLabel: string;
  strategy: OpriskStrategySummary | null;
  displayPick: ScoreStrategyDisplayPick | null;
};

/** 四套固定策略的「最新最高分 / 上升段选股」卡片，供评分排行抽屉与上升段排行收起态共用 */
const ScoreStrategyCards: React.FC<{
  cards: readonly ScoreStrategyCardData[];
  strategyTab: ScoreStrategyTab;
  scoreDateA?: string | null;
  scoreDateHk?: string | null;
  strategiesLoading?: boolean;
  loading?: boolean;
  error?: string | null;
  onPick: (code: string, market: 'A' | 'HK') => void;
}> = ({
  cards, strategyTab, scoreDateA, scoreDateHk, strategiesLoading, loading, error, onPick,
}) => (
  <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
    {cards.map(({ key, boardLabel, modeLabel, strategy, displayPick }) => {
      const year = strategy?.year;
      const rankStyle = year?.rank ? SCORE_RANK_BADGE_STYLES[year.rank] : undefined;
      const hasPick = Boolean(displayPick);
      return (
        <Tooltip
          key={key}
          placement="bottomLeft"
          mouseEnterDelay={0.2}
          styles={{ root: { maxWidth: 'none' } }}
          title={strategy?.segments.length ? (
            <StrategySegmentsTooltipContent segments={strategy.segments} />
          ) : undefined}
        >
          <button
            type="button"
            disabled={!hasPick}
            aria-label={displayPick
              ? `叠加 ${boardLabel} ${modeLabel} ${displayPick.name ?? displayPick.code} 到机会风险曲线`
              : undefined}
            onClick={() => {
              if (!displayPick) return;
              onPick(displayPick.code, displayPick.market);
            }}
            className={`w-full rounded-lg border border-white/10 bg-white/[0.03] px-2.5 py-2 text-left transition-colors ${hasPick ? 'cursor-pointer hover:bg-white/[0.06]' : ''}`}
          >
            <div className="flex items-start justify-between gap-2 text-[10px] text-tertiary-text">
              <span className="flex min-w-0 items-center gap-1.5">
                <span
                  className={`inline-flex h-4 min-w-4 shrink-0 items-center justify-center rounded border px-1 font-mono text-[10px] font-semibold ${rankStyle ? '' : 'border-white/10 bg-white/[0.08] text-foreground'}`}
                  style={rankStyle}
                  aria-label={year?.rank ? `四卡排名第 ${year.rank} 名` : undefined}
                >
                  {year?.rank ? `#${year.rank}` : (strategiesLoading ? '…' : '—')}
                </span>
                <span className="truncate">{boardLabel} · {modeLabel} · 平均盈利时段占比 TOP5</span>
              </span>
              {displayPick?.top5Rank != null ? (
                <span className="shrink-0 font-mono">榜内第 {displayPick.top5Rank} 名</span>
              ) : null}
            </div>
            {hasPick && displayPick ? (
              <>
                <div className="mt-1 flex items-center justify-between gap-2">
                  <span className="truncate text-sm font-medium text-foreground">{displayPick.name ?? displayPick.code}</span>
                  {displayPick.score != null ? (
                    <span
                      className="shrink-0 rounded px-1.5 py-0.5 font-mono text-xs font-semibold"
                      style={{ color: GOLD, backgroundColor: 'rgba(234,179,8,0.14)' }}
                    >
                      {displayPick.score}分
                    </span>
                  ) : null}
                </div>
                <div className="mt-0.5 flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[10px] text-secondary-text">
                  <span className="font-mono">{displayPick.code}</span>
                  {displayPick.avgProfitPct != null ? (
                    <span>平均盈利时段占比 {displayPick.avgProfitPct.toFixed(1)}%</span>
                  ) : null}
                  {displayPick.count != null ? <span>上榜 {displayPick.count} 次</span> : null}
                </div>
                <div className="mt-0.5 text-[10px] text-tertiary-text">
                  {displayPick.latest
                    ? `最新最高分 · 当前评分（评分日 ${displayPick.market === 'HK' ? (scoreDateHk ?? '--') : (scoreDateA ?? '--')}）`
                    : `最近上升段 ${displayPick.segmentStart} → ${displayPick.segmentEnd}`}
                </div>
                <div className="mt-1 flex flex-wrap items-center gap-x-2 gap-y-0.5 border-t border-white/5 pt-1 text-[10px] text-secondary-text">
                  {year && year.return_pct != null && year.win_rate != null ? (
                    <>
                      <span>
                        近一年收益{' '}
                        <span style={{ color: year.return_pct >= 0 ? UP : DOWN }}>
                          {year.return_pct >= 0 ? '+' : ''}{year.return_pct.toFixed(2)}%
                        </span>
                      </span>
                      <span>胜率 {year.win_rate.toFixed(1)}%</span>
                      {year.product != null ? <span>收益×胜率 {year.product.toFixed(2)}</span> : null}
                      {year.weight_pct != null ? (
                        <span style={{ color: year.return_pct >= 0 ? UP : DOWN }}>
                          比重 {year.weight_pct.toFixed(1)}%
                        </span>
                      ) : null}
                      <span className="text-tertiary-text">
                        {year.valid_segments_count}/{year.segments_count} 段
                      </span>
                    </>
                  ) : (
                    <span className="text-tertiary-text">
                      {strategiesLoading
                        ? '策略近一年业绩计算中…'
                        : error
                          ? '策略近一年业绩加载失败'
                          : '近一年数据不足'}
                    </span>
                  )}
                </div>
              </>
            ) : (
              <div className="mt-1 text-xs text-tertiary-text">
                {loading
                  ? (strategyTab === 'latest' ? '最新最高分加载中…' : '策略选股与近一年业绩计算中…')
                  : error
                    ? (strategyTab === 'latest'
                      ? `最新排行加载失败：${error}`
                      : `策略数据加载失败：${error}`)
                    : (strategyTab === 'latest' ? '暂无可用高分' : '暂无可用选股')}
              </div>
            )}
          </button>
        </Tooltip>
      );
    })}
  </div>
);

const OpriskRiseRankingsSection: React.FC<{
  data: OpriskRiseRankingsResponse | null;
  segmentSource: SegmentSource;
  loading: boolean;
  error: string | null;
  onPick: (item: OpriskRankItem) => void;
  scoreTopKeys: ReadonlySet<string>;
  summary?: React.ReactNode;
}> = ({ data, segmentSource, loading, error, onPick, scoreTopKeys, summary }) => {
  const [expanded, setExpanded] = useState(false);
  const [rankMode, setRankMode] = useState<OpriskRankMode>('return');
  const [rankSort, setRankSort] = useState<OpriskRankMode>('return');
  const viewData = useMemo(() => opriskRankViewData(data, rankMode), [data, rankMode]);
  const topAppearances = useMemo(() => collectOpriskTopAppearances(viewData), [viewData]);
  const topAppearanceByKey = useMemo(
    () => new Map(topAppearances.map((a) => [a.key, a])),
    [topAppearances],
  );
  const topProfitRatios = useMemo(() => collectOpriskTopProfitRatios(viewData), [viewData]);
  const topProfitByKey = useMemo(
    () => new Map(topProfitRatios.map((a) => [a.key, a])),
    [topProfitRatios],
  );
  return (
    <div className="mt-3 rounded-lg border border-white/10 bg-black/20 p-3">
    <div className="mb-2 flex flex-wrap items-baseline justify-between gap-2">
      <div className="flex items-center gap-2">
        <div className="text-sm font-medium text-foreground">上升段累计收益排行</div>
        {data && (
          <span className="text-[10px] text-tertiary-text">
            数据截至 {data.latest_date} · {segmentSource === 'causal' ? '因果判断' : '历史回测'}口径 · A 股前 {data.limit_a}（不含北交所）+ 港股通前 {data.limit_hk} · 段覆盖 ≥80%
          </span>
        )}
      </div>
      <div className="flex items-center gap-2">
        {!expanded && (
          <span className="text-[10px] text-tertiary-text">默认展示四套策略最新最高分 · 点击展开查看完整排行</span>
        )}
        <button
          type="button"
          onClick={() => setExpanded((v) => !v)}
          className="inline-flex items-center gap-1 rounded border border-white/10 bg-white/[0.04] px-2 py-0.5 text-[10px] text-secondary-text hover:bg-white/[0.08] hover:text-foreground"
        >
          {expanded ? <>收起排行 <ChevronUp className="h-3 w-3" /></> : <>展开排行 <ChevronDown className="h-3 w-3" /></>}
        </button>
      </div>
    </div>
    {expanded ? (
      <>
    <div className="mb-2 flex flex-wrap items-center gap-1.5 text-[10px] text-tertiary-text">
      <span>榜单：</span>
      <div className="inline-flex items-center rounded-md border border-white/10 bg-black/20 p-0.5">
        {([['return', '收益'], ['win_rate', '胜率']] as const).map(([k, label]) => (
          <button
            key={k}
            type="button"
            onClick={() => { setRankMode(k); setRankSort(k); }}
            className={`rounded px-2 py-0.5 ${rankMode === k ? 'bg-white/15 font-medium text-foreground' : 'text-secondary-text hover:text-foreground'}`}
          >
            {label}
          </button>
        ))}
      </div>
      <span className="ml-1">排序：</span>
      <div className="inline-flex items-center rounded-md border border-white/10 bg-black/20 p-0.5">
        {([['return', '按收益'], ['win_rate', '按胜率']] as const).map(([k, label]) => (
          <button
            key={k}
            type="button"
            onClick={() => setRankSort(k)}
            className={`rounded px-2 py-0.5 ${rankSort === k ? 'bg-white/15 font-medium text-foreground' : 'text-secondary-text hover:text-foreground'}`}
          >
            {label}
          </button>
        ))}
      </div>
      <span>
        {rankMode === 'win_rate'
          ? '胜率榜：有效上升段中段收益 ≥0 的占比最高；可切换排序'
          : '收益榜：上升段累计收益最高；可切换排序'}
      </span>
    </div>
    {data && topAppearances.length > 0 && (
      <div className="mb-2 flex flex-wrap items-center gap-1.5 text-[10px] text-tertiary-text">
        <span>全榜出现次数 TOP5：</span>
        {topAppearances.map((a) => (
          <Tooltip
            key={a.key}
            title={`${a.name ?? a.code} · 全榜出现 ${a.count} 次 · 出现次数第 ${a.rank} 名`}
          >
            <span
              className="inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-foreground"
              style={OPRISK_TOP_APPEARANCE_STYLES[a.rank - 1]}
            >
              <span className="font-mono">{a.rank}</span>
              <span>{a.name ?? a.code}</span>
              <span className="font-mono">×{a.count}</span>
            </span>
          </Tooltip>
        ))}
        <span>（3 板块 × 6 时段全榜统计 · 同次数按平均收益/胜率综合分排序）</span>
      </div>
    )}
    {data && topProfitRatios.length > 0 && (
      <div className="mb-2 flex flex-wrap items-center gap-1.5 text-[10px] text-tertiary-text">
        <span>全榜平均盈利时段占比 TOP5：</span>
        {topProfitRatios.map((a) => (
          <Tooltip
            key={a.key}
            title={`${a.name ?? a.code} · 全榜平均盈利时段占比 ${a.avgProfitPct.toFixed(1)}% · 第 ${a.rank} 名（${a.count} 次上榜）`}
          >
            <span
              className="inline-flex items-center gap-1 rounded border border-red-400/40 bg-red-500/10 px-1.5 py-0.5 text-foreground"
            >
              <span className="font-mono">{a.rank}</span>
              <span>{a.name ?? a.code}</span>
              <span className="font-mono" style={{ color: UP }}>{a.avgProfitPct.toFixed(1)}%</span>
              <span className="font-mono text-white/45">×{a.count}</span>
            </span>
          </Tooltip>
        ))}
        <span>（3 板块 × 6 时段全榜统计 · 已剔除 1月/3月/1年 维度 · 平均盈利时段占比，同均值按平均收益排序）</span>
      </div>
    )}
    {loading ? (
      <div className="flex items-center justify-center gap-2 py-6 text-xs text-secondary-text">
        <Spin size="small" />计算排行中（首次约 1 分钟）…
      </div>
    ) : error ? (
      <div className="py-3 text-xs" style={{ color: UP }}>{error}</div>
    ) : data ? (
      <div className="flex flex-col gap-3">
        {data.boards.map((b) => (
          <div key={b.board}>
            <div className="mb-1 text-xs font-medium text-foreground">{b.label}</div>
            <div className="overflow-x-auto">
              <table className="w-full border-collapse text-[10px]">
                <thead>
                  <tr className="text-tertiary-text">
                    <th className="w-[86px] whitespace-nowrap px-1 pb-1 text-left font-normal">时段</th>
                    <th className="px-1 pb-1 text-left font-normal">
                      {`${rankMode === 'win_rate' ? '胜率榜' : '收益榜'} · 按${rankSort === 'win_rate' ? '胜率' : '累计收益'}排行（高 → 低）`}
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {b.windows.map((w) => {
                    const windowItems = rankMode === 'win_rate' ? (w.win_rate_items ?? []) : w.items;
                    const sortedItems = rankSort === rankMode
                      ? windowItems
                      : [...windowItems].sort((a, b) => (
                          rankSort === 'win_rate'
                            ? b.win_rate - a.win_rate || b.pct - a.pct || b.days - a.days || a.code.localeCompare(b.code)
                            : b.pct - a.pct || b.win_rate - a.win_rate || b.days - a.days || a.code.localeCompare(b.code)
                        ));
                    return (
                    <tr key={w.key} className="border-t border-white/5">
                      <td className="whitespace-nowrap px-1 py-1 align-top text-tertiary-text">
                        <div className="text-[11px] font-medium text-secondary-text">{w.label}</div>
                        <div className="text-[9px]">{w.start} ~ {w.end}</div>
                      </td>
                      <td className="px-1 py-1 align-top">
                        {sortedItems.length ? (
                          <div className="flex w-max items-center gap-1">
                            {sortedItems.map((it, i) => {
                              const itemKey = `${it.market}:${it.code}`;
                              const appearance = topAppearanceByKey.get(itemKey);
                              const profitTop = topProfitByKey.get(itemKey);
                              const scoreTop = scoreTopKeys.has(itemKey);
                              return (
                              <Tooltip
                                key={`${w.key}-${it.market}-${it.code}`}
                                placement="top"
                                title={<OpriskRankTooltip item={it} windowLabel={w.label} appearance={appearance} profitTop={profitTop} />}
                              >
                                <button
                                  type="button"
                                  onClick={() => onPick(it)}
                                  className="relative flex shrink-0 cursor-pointer items-center gap-1 rounded border border-white/10 bg-black/30 px-1.5 py-0.5 text-left"
                                  style={{
                                    ...(appearance ? OPRISK_TOP_APPEARANCE_STYLES[appearance.rank - 1] : {}),
                                    ...(profitTop ? { boxShadow: 'inset 0 0 0 1px rgba(248, 113, 113, 0.8)' } : {}),
                                  }}
                                >
                                  {scoreTop && (
                                    <span
                                      className="pointer-events-none absolute -right-1 -top-1.5 text-amber-300"
                                      title="评分榜上榜"
                                      aria-label="评分榜上榜"
                                    >
                                      <Trophy className="h-3 w-3" />
                                    </span>
                                  )}
                                  <span className="font-mono text-[9px] text-tertiary-text">{i + 1}</span>
                                  <span className="max-w-[104px] truncate text-foreground">{it.name ?? it.code}</span>
                                  <span
                                    className="font-mono text-[10px]"
                                    style={{
                                      color: rankSort === 'win_rate'
                                        ? (it.win_rate >= 50 ? UP : DOWN)
                                        : (it.pct >= 0 ? UP : DOWN),
                                    }}
                                  >
                                    {rankSort === 'win_rate'
                                      ? `${it.win_rate.toFixed(1)}%`
                                      : `${it.pct >= 0 ? '+' : ''}${it.pct.toFixed(2)}%`}
                                  </span>
                                  <span className={`rounded px-0.5 text-[9px] ${it.market === 'HK' ? 'bg-purple-500/20 text-purple-300' : 'bg-sky-500/20 text-sky-300'}`}>
                                    {it.market === 'HK' ? '港' : 'A'}
                                  </span>
                                </button>
                              </Tooltip>
                              );
                            })}
                          </div>
                        ) : (
                          <span className="text-tertiary-text">当前窗口无上升段数据</span>
                        )}
                      </td>
                    </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </div>
        ))}
      </div>
    ) : null}
      </>
    ) : (
      <div>
        {summary}
        <div className="mt-2 text-[10px] text-tertiary-text">
          点击卡片叠加到机会风险曲线 · 点击右上角「展开排行」查看 3 板块 × 6 时段上升段累计收益完整排行（鼠标移入查看收益阶段详情）
        </div>
      </div>
    )}
    </div>
  );
};

const OpportunityRiskPanel: React.FC<{
  onJumpToStock?: (code: string) => void;
  onJumpToHk?: (code: string) => void;
}> = ({ onJumpToStock, onJumpToHk }) => {
  const containerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<echarts.ECharts | null>(null);
  const [data, setData] = useState<KdjBreadthResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [range, setRange] = useState<RangeKey>('1y');
  const [board, setBoard] = useState<KdjBoard>('all');
  const [legendSelected, setLegendSelected] = useState<Record<string, boolean>>({});
  // 只展示风险上升段（风险下降切换已移除）
  const [segMode] = useState<'rise' | 'fall'>('rise');
  // 主图背景分段口径：历史回测（之字上升段）/ 因果判断（滚动一年历史启动点中位数门槛）
  const [segmentSource, setSegmentSource] = useState<SegmentSource>('causal');
  // 手动拖动 dataZoom 后的实际显示窗口（按日期保存，切换板块时保持同一时间范围；null=跟随预设 range）
  const [zoomRange, setZoomRange] = useState<{ start: string; end: string } | null>(null);
  // 各板块数据缓存（后端另有 30 分钟缓存，切换秒回）
  const boardCacheRef = useRef(new Map<KdjBoard, KdjBreadthResponse>());
  // 三板块最新响应（用于综合评价 >=80 的跨板块提示；不依赖当前正在查看的板块）
  const [boardSnapshots, setBoardSnapshots] = useState<Partial<Record<KdjBoard, KdjBreadthResponse>>>({});
  // 叠加标的：支持 A 股 / 港股代码或名称，按当前展示窗口起点归一化显示期间涨跌幅
  const [stockInput, setStockInput] = useState('');
  const [stockSeries, setStockSeries] = useState<StockPeriodSeriesResponse | null>(null);
  const [stockLoading, setStockLoading] = useState(false);
  const [stockError, setStockError] = useState<string | null>(null);
  type SymbolOption = {
    key: string;
    value: string;
    label: React.ReactNode;
    market: 'A' | 'HK';
    code: string;
    name: string;
  };
  const [symbolOptions, setSymbolOptions] = useState<SymbolOption[]>([]);
  const symbolSearchSeq = useRef(0);
  const stockLoadSeq = useRef(0);
  // 上升段累计收益排行（3 板块 × 6 时段，独立于主图当前板块/时间范围）
  const [opriskRankings, setOpriskRankings] = useState<OpriskRiseRankingsResponse | null>(null);
  const [opriskRankingsLoading, setOpriskRankingsLoading] = useState(true);
  const [opriskRankingsError, setOpriskRankingsError] = useState<string | null>(null);
  // 个股评分排行抽屉：范围为上升段排行（收益榜 + 胜率榜）全部个股
  const [scoreDrawerOpen, setScoreDrawerOpen] = useState(false);
  const [scoreSearch, setScoreSearch] = useState('');
  const [scorePercentiles, setScorePercentiles] = useState<Record<string, number | null>>({});
  const [scorePercentilesLoading, setScorePercentilesLoading] = useState(false);
  const [scorePercentilesError, setScorePercentilesError] = useState<string | null>(null);
  // 四套固定筛选策略：最近上升段选股 + 策略级近一年收益/胜率/乘积排名
  const [opriskStrategies, setOpriskStrategies] = useState<OpriskStrategySummariesResponse | null>(null);
  const [opriskStrategiesLoading, setOpriskStrategiesLoading] = useState(false);
  const [opriskStrategiesError, setOpriskStrategiesError] = useState<string | null>(null);
  const [strategyTabChoice, setStrategyTabChoice] = useState<ScoreStrategyTab | null>(null);

  // 按主图当前时段口径选择排行结果；旧接口没有 causal_boards 时退回历史排行并如实标注口径
  const rankingCausalAvailable = Array.isArray(opriskRankings?.causal_boards);
  const rankingSegmentSource: SegmentSource = (
    segmentSource === 'causal' && rankingCausalAvailable ? 'causal' : 'history'
  );
  const opriskRankingsView = useMemo(() => {
    if (!opriskRankings) return null;
    const boards = rankingSegmentSource === 'causal'
      ? (opriskRankings.causal_boards ?? [])
      : opriskRankings.boards;
    return { ...opriskRankings, boards };
  }, [opriskRankings, rankingSegmentSource]);

  // 评分抽屉另需因果评分排行字段；旧接口缺少时退回历史口径，避免把历史评分标成因果
  const scoreCausalAvailable = Array.isArray(opriskRankings?.causal_score_ranking_all)
    || Array.isArray(opriskRankings?.causal_score_ranking);
  const scoreSegmentSource: SegmentSource = (
    rankingSegmentSource === 'causal' && scoreCausalAvailable ? 'causal' : 'history'
  );
  const opriskScoreRankingsView = useMemo(() => {
    if (!opriskRankings) return null;
    const boards = scoreSegmentSource === 'causal'
      ? (opriskRankings.causal_boards ?? [])
      : opriskRankings.boards;
    return { ...opriskRankings, boards };
  }, [opriskRankings, scoreSegmentSource]);

  const scorePercentileCacheRef = useRef(new Map<string, Record<string, number | null>>());
  const scorePercentileSeqRef = useRef(0);
  const opriskStrategySeqRef = useRef(0);

  // 全量评分排行已随排行榜快照每日更新；奖杯标记仍只取 A 股前 5 + 港股前 3
  const opriskScoreDrawerStocks = useMemo<{
    stock: FavStock;
    score: number;
    previous_score?: number | null;
    score_change?: number | null;
    trend_score?: number | null;
    opportunity_score?: number | null;
    overheat_score?: number | null;
  }[]>(() => (
    (scoreSegmentSource === 'causal'
      ? (opriskRankings?.causal_score_ranking_all ?? opriskRankings?.causal_score_ranking ?? [])
      : (opriskRankings?.score_ranking_all ?? opriskRankings?.score_ranking ?? [])
    ).map((it) => ({
      stock: { code: it.code, market: it.market, name: it.name ?? it.code, addedAt: 0 },
      score: it.score,
      previous_score: it.previous_score,
      score_change: it.score_change,
      trend_score: it.trend_score,
      opportunity_score: it.opportunity_score,
      overheat_score: it.overheat_score,
    }))
  ), [opriskRankings, scoreSegmentSource]);

  const opriskScoreByKey = useMemo(
    () => new Map(opriskScoreDrawerStocks.map((item) => [
      `${item.stock.market}:${item.stock.code}`,
      item.score,
    ] as const)),
    [opriskScoreDrawerStocks],
  );

  const scoreDrawerLatestPicks = useMemo(() => {
    const winRateRankings = opriskRankViewData(opriskScoreRankingsView, 'win_rate');
    const pickFor = (view: OpriskRiseRankingsResponse | null, board: 'cyb' | 'star') => (
      pickHighestScoredProfitTop(collectOpriskTopProfitRatios(view, board), opriskScoreByKey)
    );
    return {
      'cyb-return': pickFor(opriskScoreRankingsView, 'cyb'),
      'cyb-win': pickFor(winRateRankings, 'cyb'),
      'star-return': pickFor(opriskScoreRankingsView, 'star'),
      'star-win': pickFor(winRateRankings, 'star'),
    };
  }, [opriskScoreRankingsView, opriskScoreByKey]);

  const autoStrategyTab: ScoreStrategyTab = opriskStrategies?.any_board_rising ? 'segment' : 'latest';
  const strategyTab = strategyTabChoice ?? autoStrategyTab;
  const strategyPickLoading = strategyTab === 'latest'
    ? opriskRankingsLoading
    : opriskStrategiesLoading;
  const strategyPickError = strategyTab === 'latest'
    ? opriskRankingsError
    : opriskStrategiesError;

  const scoreDrawerStrategyCards = useMemo(() => {
    const byKey = new Map(
      (opriskStrategies?.strategies ?? []).map((strategy) => [strategy.key, strategy] as const),
    );
    return SCORE_STRATEGY_CARDS.map((card) => {
      const strategy = byKey.get(card.key) ?? null;
      return {
        ...card,
        strategy,
        displayPick: buildScoreStrategyDisplayPick(
          strategyTab,
          strategy,
          scoreDrawerLatestPicks[card.key] ?? null,
        ),
      };
    });
  }, [opriskStrategies, scoreDrawerLatestPicks, strategyTab]);

  const loadOpriskStrategies = (mode: SegmentSource = scoreSegmentSource) => {
    const seq = opriskStrategySeqRef.current + 1;
    opriskStrategySeqRef.current = seq;
    setStrategyTabChoice(null);
    setOpriskStrategiesLoading(true);
    setOpriskStrategiesError(null);
    setOpriskStrategies((prev) => (
      prev && prev.segment_mode && prev.segment_mode !== mode ? null : prev
    ));
    void fetchOpriskStrategySummaries(mode)
      .then((resp) => {
        if (seq !== opriskStrategySeqRef.current) return;
        if (mode === 'causal' && resp.segment_mode !== 'causal') {
          setOpriskStrategies(null);
          setOpriskStrategiesError('策略接口尚未支持因果判断口径，请重启后端服务');
          return;
        }
        setOpriskStrategies(resp);
      })
      .catch((err) => {
        if (seq !== opriskStrategySeqRef.current) return;
        setOpriskStrategies(null);
        setOpriskStrategiesError(err instanceof Error ? err.message : '策略数据加载失败');
      })
      .finally(() => {
        if (seq === opriskStrategySeqRef.current) setOpriskStrategiesLoading(false);
      });
  };

  // 排行区收起状态也展示四张策略卡片，排行数据完成后即自动按当前口径加载策略业绩；
  // 评分抽屉打开用于补拉/重试，已按当前口径加载过则直接复用，避免重复请求。
  useEffect(() => {
    if (opriskRankingsLoading) return;
    const loadedMode = opriskStrategies?.segment_mode ?? 'history';
    if (opriskStrategies && loadedMode === scoreSegmentSource) return;
    // 策略数据来自外部接口，需在口径切换或抽屉打开时重新拉取
    // eslint-disable-next-line react-hooks/set-state-in-effect
    loadOpriskStrategies(scoreSegmentSource);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [opriskRankingsLoading, scoreSegmentSource, scoreDrawerOpen, opriskStrategies]);

  const opriskScoreTopKeys = useMemo(
    () => new Set((
      scoreSegmentSource === 'causal'
        ? (opriskRankings?.causal_score_ranking ?? [])
        : (opriskRankings?.score_ranking ?? [])
    ).map((it) => `${it.market}:${it.code}`)),
    [opriskRankings, scoreSegmentSource],
  );

  // 板块 breadth 请求序号：切换板块时旧请求可能后返回，不能把旧板块数据写回 data
  const boardLoadSeq = useRef(0);
  const boardInflightRef = useRef(new Map<KdjBoard, Promise<KdjBreadthResponse>>());

  const rememberBoardData = (b: KdjBoard, resp: KdjBreadthResponse) => {
    boardCacheRef.current.set(b, resp);
    setBoardSnapshots((prev) => (prev[b] === resp ? prev : { ...prev, [b]: resp }));
  };

  const fetchBoardOnce = (b: KdjBoard): Promise<KdjBreadthResponse> => {
    const cached = boardCacheRef.current.get(b);
    if (cached) return Promise.resolve(cached);
    const inflight = boardInflightRef.current.get(b);
    if (inflight) return inflight;
    const pending = fetchKdjBreadth(b)
      .then((resp) => {
        rememberBoardData(b, resp);
        return resp;
      })
      .finally(() => {
        boardInflightRef.current.delete(b);
      });
    boardInflightRef.current.set(b, pending);
    return pending;
  };

  const load = async (b: KdjBoard = board) => {
    const seq = ++boardLoadSeq.current;
    const cached = boardCacheRef.current.get(b);
    if (cached) {
      rememberBoardData(b, cached);
      setData(cached);
      setError(null);
      setLoading(false);
      return;
    }
    setLoading(true);
    try {
      const resp = await fetchBoardOnce(b);
      if (seq !== boardLoadSeq.current) return;
      setData(resp);
      setError(null);
    } catch (err) {
      if (seq !== boardLoadSeq.current) return;
      setError(err instanceof Error ? err.message : '加载失败');
    } finally {
      if (seq === boardLoadSeq.current) setLoading(false);
    }
  };

  useEffect(() => {
    void load('all');
    // 后台补齐三板块数据，用于「综合评价 >=80」跨模式提示；复用进行中的请求，不重复拉取
    for (const b of FAV_BOARDS) void fetchBoardOnce(b).catch(() => {});
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    let cancelled = false;
    fetchOpriskRiseRankings()
      .then((resp) => {
        if (cancelled) return;
        setOpriskRankings(resp);
        setOpriskRankingsError(null);
      })
      .catch((err) => {
        if (!cancelled) setOpriskRankingsError(err instanceof Error ? err.message : '排行加载失败');
      })
      .finally(() => {
        if (!cancelled) setOpriskRankingsLoading(false);
      });
    return () => { cancelled = true; };
  }, []);

  const switchBoard = (b: KdjBoard) => {
    if (b === board) return;
    setBoard(b);
    setLegendSelected({}); // 板块切换重置图例（指数系列名不同）
    // 新板块无缓存时先清空旧板块 data：加载完成前统计卡/叠加个股不能继续按旧板块分段口径计算
    if (!boardCacheRef.current.has(b)) setData(null);
    // 保留手动选定的时间范围（按日期映射到新板块），不随板块切换重置
    void load(b);
  };

  const pts = data?.points ?? [];

  const smooth3 = smooth3Values;

  const meta = BOARD_META[board];
  // 当日综合评分（与 tooltip/顶部口径一致）：50 + (超卖分位 − 超买分位)/2，clip 0-100
  const scoreOf = compositeScoreOf;

  // 主图当前时段口径下的风险上升段。
  // 因果口径：起点按每个交易日向前滚动截取一年已确认的历史上升段启动点，
  // 风险值低于启动点风险中位数且机会值高于启动点机会值中位数；结束沿用旧版
  // 综合评分分档连降（只看评分，不要求风险值上升）分段的结束日；按交易日计算并映射回主图索引。
  const activeRiseSegs = useMemo(() => {
    const rows = data?.points ?? [];
    if (!rows.length) return [];
    if (segmentSource === 'causal') {
      return causalRiseSegsForPoints(rows);
    }
    return findZigzagSegments(smooth3Values(rows.map((p) => p.over_pct))).rise;
  }, [data, segmentSource]);

  // 当前时间范围的起始序号（统计看板与图表 dataZoom 共用）；全量 = 数据最早一天
  const rangeStartIdx = useMemo(() => {
    if (!pts.length || range === 'all') return 0;
    const lastDate = new Date(pts[pts.length - 1].date);
    const startFrom = new Date(lastDate.getTime() - RANGE_DAYS[range] * 86400_000).toISOString().slice(0, 10);
    const si = pts.findIndex((p) => p.date >= startFrom);
    return si < 0 ? 0 : si;
  }, [pts, range]);

  // 统计看板实际窗口：手动拖动 dataZoom 后按日期映射到当前板块序列，否则跟随预设 range
  let effStart = rangeStartIdx;
  let effEnd = pts.length - 1;
  if (zoomRange && pts.length) {
    const si = pts.findIndex((p) => p.date >= zoomRange.start);
    effStart = si < 0 ? pts.length - 1 : si;
    let ei = -1;
    for (let i = 0; i < pts.length; i += 1) {
      if (pts[i].date <= zoomRange.end) ei = i;
      else break;
    }
    effEnd = Math.max(effStart, ei < 0 ? 0 : ei);
  }
  // 评分百分位跟随当前所选区间；手动缩放后按实际可视窗口计算
  const scorePctLabel = effStart === rangeStartIdx && effEnd === pts.length - 1
    ? (range === 'all' ? '全量分位' : `近${RANGE_LABEL[range]}分位`)
    : '区间分位';

  // 评分排行的分位跟随外部主图当前生效的时间范围（含手动缩放后的可视区间）
  const scorePercentileStart = pts[effStart]?.date ?? null;
  const scorePercentileEnd = pts[effEnd]?.date ?? null;

  useEffect(() => {
    if (!scoreDrawerOpen || !opriskRankings || !scorePercentileStart || !scorePercentileEnd) return;
    const key = `${opriskRankings.latest_date}|${scorePercentileStart}|${scorePercentileEnd}|${scoreSegmentSource}`;
    const seq = ++scorePercentileSeqRef.current;
    const cached = scorePercentileCacheRef.current.get(key);
    if (cached) {
      setScorePercentiles(cached);
      setScorePercentilesLoading(false);
      setScorePercentilesError(null);
      return;
    }
    let cancelled = false;
    setScorePercentiles({});
    setScorePercentilesLoading(true);
    setScorePercentilesError(null);
    fetchOpriskScorePercentiles(scorePercentileStart, scorePercentileEnd, scoreSegmentSource)
      .then((resp) => {
        if (cancelled || seq !== scorePercentileSeqRef.current) return;
        if (opriskRankings.latest_date && resp.latest_date !== opriskRankings.latest_date) {
          setScorePercentilesError('评分排行已更新，请刷新页面后查看分位');
          return;
        }
        const next: Record<string, number | null> = {};
        for (const item of resp.items ?? []) {
          next[`${item.market}:${item.code}`] = item.score_percentile ?? null;
        }
        scorePercentileCacheRef.current.set(key, next);
        setScorePercentiles(next);
      })
      .catch((err) => {
        if (!cancelled && seq === scorePercentileSeqRef.current) {
          setScorePercentilesError(err instanceof Error ? err.message : '分位加载失败');
        }
      })
      .finally(() => {
        if (!cancelled && seq === scorePercentileSeqRef.current) setScorePercentilesLoading(false);
      });
    return () => { cancelled = true; };
  }, [scoreDrawerOpen, opriskRankings, scorePercentileStart, scorePercentileEnd, scoreSegmentSource]);

  const searchSymbols = async (q: string) => {
    const seq = ++symbolSearchSeq.current;
    const kw = q.trim();
    if (!kw) {
      setSymbolOptions([]);
      return;
    }
    try {
      const items = await searchOverlaySymbols(kw);
      if (seq !== symbolSearchSeq.current) return;
      setSymbolOptions(items.map((x) => ({
        key: `${x.market}:${x.code}`,
        value: x.name,
        label: (
          <span className="flex items-center justify-between gap-2">
            <span>
              <span className={`mr-1 rounded px-1 text-[10px] ${x.market === 'HK' ? 'bg-purple-500/20 text-purple-300' : 'bg-sky-500/20 text-sky-300'}`}>
                {x.market === 'HK' ? '港股' : 'A股'}
              </span>
              {x.name}
            </span>
            <span className="font-mono text-[10px] text-tertiary-text">{x.code}</span>
          </span>
        ),
        market: x.market,
        code: x.code,
        name: x.name,
      })));
    } catch {
      if (seq === symbolSearchSeq.current) setSymbolOptions([]);
    }
  };

  const loadStock = async (raw?: string, market?: 'A' | 'HK') => {
    const q = (raw ?? stockInput).trim();
    if (!q) {
      setStockError('请输入代码或股票名称（支持 A 股 / 港股）');
      return;
    }
    if (!pts.length) return;
    const seq = ++stockLoadSeq.current;
    setStockLoading(true);
    setStockError(null);
    try {
      const resp = await fetchStockPeriodSeries(q, pts[0].date, pts[pts.length - 1].date, market, true);
      if (seq !== stockLoadSeq.current) return; // 已有更新的请求，丢弃过期响应
      if (!resp.points.length) {
        setStockError(`未找到 ${q} 的日线数据`);
        setStockSeries(null);
        return;
      }
      setStockSeries(resp);
      setStockInput(resp.name ?? resp.code);
      setSymbolOptions([]);
    } catch (e) {
      setStockError(e instanceof Error ? e.message : '标的日线加载失败');
      setStockSeries(null);
    } finally {
      setStockLoading(false);
    }
  };

  // 按当前展示窗口 [effStart, effEnd] 的首个有值日归一化，拖动 dataZoom 时同步重算
  const stockOverlay = useMemo(() => {
    if (!stockSeries || !pts.length) return null;
    const closeByDate = new Map(stockSeries.points.map((p) => [p.date, p.close]));
    let baseIdx = -1;
    let base = 0;
    for (let i = effStart; i <= effEnd; i++) {
      const c = closeByDate.get(pts[i].date);
      if (c != null && c > 0) {
        baseIdx = i;
        base = c;
        break;
      }
    }
    if (baseIdx < 0) return null;
    // 港股休市日（A 股开市）沿用前收盘价，使期间涨跌曲线连续；当日涨跌仍只在真实交易日算
    let carry = base;
    const cum: (number | null)[] = pts.map((p, i) => {
      if (i < baseIdx || i > effEnd) return null;
      const c = closeByDate.get(p.date);
      if (c != null && c > 0) carry = c;
      return (carry / base - 1) * 100;
    });
    const day: (number | null)[] = pts.map((p, i) => {
      const c = closeByDate.get(p.date);
      if (c == null) return null;
      for (let j = i - 1; j >= 0; j--) {
        const prev = closeByDate.get(pts[j].date);
        if (prev != null && prev > 0) return (c / prev - 1) * 100;
      }
      return null;
    });
    let lastIdx = effEnd;
    while (lastIdx >= baseIdx && !closeByDate.has(pts[lastIdx].date)) lastIdx--;
    return {
      label: stockSeries.name ? `${stockSeries.code} ${stockSeries.name}` : stockSeries.code,
      cum,
      day,
      periodPct: cum[effEnd],
      baseDate: pts[baseIdx].date,
      endDate: pts[lastIdx].date,
    };
  }, [stockSeries, pts, effStart, effEnd]);

  // 风险波动统计看板：实际窗口内段交易日占比 + 段内指数累计涨幅（复利），跟随当前时段口径
  const riseStats = useMemo(() => {
    if (!pts.length) return null;
    const segs = activeRiseSegs;
    let days = 0;
    let compound = 1;
    let segCount = 0;
    // 各有效段明细（供卡片 tooltip 展示）：段起止收盘价直接取窗口端点（与累计复利同口径）
    const segList: { aDate: string; bDate: string; pct: number }[] = [];
    for (const s of segs) {
      const a = Math.max(s.a, effStart);
      const b = Math.min(s.b, effEnd);
      if (b < a) continue;
      const va = pts[a].sh_close;
      const vb = pts[b].sh_close;
      days += segmentSource === 'causal'
        ? pts.slice(a, b + 1).filter((p) => p.sh_close != null).length
        : b - a + 1;
      segCount += 1;
      if (va != null && vb != null && va > 0) {
        compound *= vb / va; // 段内指数涨幅逐段复利
        segList.push({ aDate: pts[a].date, bDate: pts[b].date, pct: (vb / va - 1) * 100 });
      }
    }
    const total = segmentSource === 'causal'
      ? pts.slice(effStart, effEnd + 1).filter((p) => p.sh_close != null).length
      : effEnd - effStart + 1;
    return { pct: total > 0 ? days / total : 0, cum: (compound - 1) * 100, segCount, segs: segList };
  }, [pts, effStart, effEnd, activeRiseSegs, segmentSource]);

  // 叠加个股的上升段累计涨幅：与 riseStats 共用当前时段口径的分段，
  // 用段内首末有值的后复权收盘价逐段复利，跟随时段 Tab 与展示窗口
  const stockSegStats = useMemo(() => {
    if (!stockSeries || !pts.length) return null;
    const closeByDate = new Map(stockSeries.points.map((p) => [p.date, p.close]));
    const segs = activeRiseSegs;
    let compound = 1;
    let validSegCount = 0;
    // 各有效段明细（供卡片 tooltip 展示）：日期区间为指数时间轴窗口，涨幅为段内首末有值收盘复利前分项
    const segList: { aDate: string; bDate: string; pct: number }[] = [];
    for (const s of segs) {
      const a = Math.max(s.a, effStart);
      const b = Math.min(s.b, effEnd);
      if (b < a) continue;
      let first: number | null = null;
      let last: number | null = null;
      for (let i = a; i <= b; i++) {
        const c = closeByDate.get(pts[i].date);
        if (c != null && c > 0) {
          if (first == null) first = c;
          last = c;
        }
      }
      if (first != null && last != null) {
        compound *= last / first;
        validSegCount += 1;
        segList.push({ aDate: pts[a].date, bDate: pts[b].date, pct: (last / first - 1) * 100 });
      }
    }
    return { cum: validSegCount > 0 ? (compound - 1) * 100 : null, segCount: validSegCount, segs: segList };
  }, [stockSeries, pts, effStart, effEnd, activeRiseSegs]);

  // 段收益分项 tooltip 内容：指数与个股段涨幅卡片共用
  const renderSegTooltip = (list: { aDate: string; bDate: string; pct: number }[] | undefined | null) =>
    list?.length ? (
      <div className="text-[11px] leading-5">
        <div className="mb-1 font-medium text-white/85">各{segmentSource === 'causal' ? '因果判断' : '历史回测'}上升段收益（复利前分项 · 近期在前）</div>
        {[...list].reverse().map((s, i) => (
          <div key={`${s.aDate}-${s.bDate}-${i}`} className="flex items-center justify-between gap-5">
            <span className="whitespace-nowrap font-mono text-white/55">{s.aDate} ~ {s.bDate}</span>
            <span className="font-mono" style={{ color: s.pct >= 0 ? UP : DOWN }}>
              {s.pct >= 0 ? '+' : ''}{s.pct.toFixed(2)}%
            </span>
          </div>
        ))}
      </div>
    ) : '当前窗口内无有效分段';

  // 收藏抽屉：由屏幕右侧固定悬浮图标打开
  const [favDrawerOpen, setFavDrawerOpen] = useState(false);

  // 收藏标的：当前叠加标的是否已收藏 + 增删（localStorage 持久化）
  const [favorites, setFavorites] = useState<FavStock[]>(loadFavorites);
  // 收藏抽屉两个表格的评分标签（取 A 股 / 港股最新交易日技术评分分项）
  const [favScoreSnapshot, setFavScoreSnapshot] = useState<FavScoreSnapshot | null>(null);
  const favScoreLoading = favDrawerOpen && favScoreSnapshot === null;
  const curFavKey = stockSeries ? `${stockSeries.market ?? 'A'}:${stockSeries.code}` : null;
  const isFav = curFavKey != null && favorites.some((f) => `${f.market}:${f.code}` === curFavKey);

  const persistFavorites = (next: FavStock[]) => {
    setFavorites(next);
    try { localStorage.setItem(FAV_KEY, JSON.stringify(next)); } catch { /* 存储失败时仅保留内存态 */ }
  };
  const toggleFavorite = () => {
    if (!stockSeries) return;
    if (isFav) {
      persistFavorites(favorites.filter((f) => `${f.market}:${f.code}` !== curFavKey));
      return;
    }
    persistFavorites([
      ...favorites,
      { code: stockSeries.code, market: stockSeries.market ?? 'A', name: stockSeries.name ?? stockSeries.code, addedAt: Date.now() },
    ]);
  };
  const removeFavorite = (f: FavStock) => {
    persistFavorites(favorites.filter((x) => `${x.market}:${x.code}` !== `${f.market}:${f.code}`));
  };

  // 收藏表格：个股序列缓存（全区间）+ 加载触发 + 计算结果
  const favSeriesCacheRef = useRef(new Map<string, StockPeriodSeriesResponse>());
  const [favTableTick, setFavTableTick] = useState(0);
  const [favTableLoading, setFavTableLoading] = useState(false);

  // 打开抽屉或有新收藏时：补齐三板块 breadth（复用主面板缓存）+ 缺失的个股序列（全区间，展示时按窗口裁剪）。
  // 板块与序列并行拉取，每块数据到达即刷新（板块 breadth 冷缓存重算需数分钟，不能互相阻塞）。
  // 全部命中缓存时不置 loading / 不触发 tick，避免每次打开抽屉重复刷新。
  useEffect(() => {
    if (!favDrawerOpen || !favorites.length) return;
    if (!pts.length) return;
    let cancelled = false;
    const fullStart = pts[0]?.date;
    const fullEnd = pts[pts.length - 1]?.date;
    const jobs: Promise<void>[] = [];
    for (const b of FAV_BOARDS) {
      if (boardCacheRef.current.has(b)) continue;
      jobs.push(
        fetchBoardOnce(b)
          .then(() => undefined)
          .catch(() => { /* 静默：缺板块显示 -- */ }),
      );
    }
    if (fullStart && fullEnd) {
      for (const f of favorites) {
        const key = `${f.market}:${f.code}`;
        if (favSeriesCacheRef.current.has(key)) continue;
        jobs.push(
          fetchStockPeriodSeries(f.code, fullStart, fullEnd, f.market)
            .then((d) => { favSeriesCacheRef.current.set(key, d); })
            .catch(() => { /* 静默 */ }),
        );
      }
    }
    if (!jobs.length) {
      // 全部命中缓存：无需进入 loading；异步置 false 兜底上一批请求被取消后遗留的状态
      void Promise.resolve().then(() => setFavTableLoading(false));
      return;
    }
    setFavTableLoading(true);
    void Promise.all(jobs).then(() => {
      if (!cancelled) setFavTableLoading(false);
      // 即使请求在抽屉关闭后才完成，也刷新缓存版本，保证下次打开时分段结果已是最新
      setFavTableTick((t) => t + 1);
    });
    return () => { cancelled = true; };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [favDrawerOpen, favorites, pts]);

  // 收藏抽屉打开时懒加载最新评分映射；一次取全量后复用于收藏表和上升段涨幅榜
  useEffect(() => {
    if (!favDrawerOpen || favScoreSnapshot) return;
    let cancelled = false;
    void Promise.allSettled([
      fetchStockKdjScoresLatest(),
      hkStockApi.list(),
    ]).then(([aRes, hkRes]) => {
      if (cancelled) return;
      const scores = new Map<string, FavScoreParts>();
      let dateA: string | null = null;
      let dateHk: string | null = null;
      if (aRes.status === 'fulfilled') {
        dateA = formatScoreDate(aRes.value.latest_date);
        for (const it of aRes.value.items) {
          if (it.code) {
            scores.set(favScoreKey('A', it.code), {
              score: it.score,
              trend_score: it.trend_score,
              opportunity_score: it.opportunity_score,
              overheat_score: it.overheat_score,
            });
          }
        }
      }
      if (hkRes.status === 'fulfilled') {
        dateHk = formatScoreDate(hkRes.value.trade_date);
        for (const it of hkRes.value.items) {
          if (it.hk_code) {
            scores.set(favScoreKey('HK', it.hk_code), {
              score: it.kdj_score,
              trend_score: it.trend_score,
              opportunity_score: it.opportunity_score,
              overheat_score: it.overheat_score,
            });
          }
        }
      }
      setFavScoreSnapshot({ scores, dateA, dateHk });
    });
    return () => { cancelled = true; };
  }, [favDrawerOpen, favScoreSnapshot]);

  // 各板块在窗口内的分段：收藏表与 Top 榜共用；上升段跟随主图当前时段口径
  const boardSegsMemo = useMemo<Map<KdjBoard, BoardSegInfo>>(() => {
    const out = new Map<KdjBoard, BoardSegInfo>();
    const winStart = pts[effStart]?.date;
    const winEnd = pts[effEnd]?.date;
    if (!winStart || !winEnd) return out;
    for (const b of FAV_BOARDS) {
      const bd = boardCacheRef.current.get(b);
      if (!bd?.points?.length) continue;
      const bpts = bd.points;
      const iStart = bpts.findIndex((p) => p.date >= winStart);
      const iEnd = bpts.reduce((acc, p, i) => (p.date <= winEnd ? i : acc), -1);
      if (iStart < 0 || iEnd < iStart) continue;
      const { rise: historyRise, fall } = findZigzagSegments(smooth3(bpts.map((p) => p.over_pct)));
      const rise = segmentSource === 'causal' ? causalRiseSegsForPoints(bpts) : historyRise;
      out.set(b, { bpts, iStart, iEnd, rise, fall });
    }
    return out;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [pts, effStart, effEnd, favTableTick, boardSnapshots, segmentSource]);

  // 每只收藏股在三种板块模式下的期间分段收益：窗口与主图当前展示区间同步（含底部滚动条拖动），与主图卡片同算法
  const favRows = useMemo<FavRow[]>(() => {
    const rows = favorites.map((f) => {
      const row = buildFavRow(f, boardSegsMemo, (k) => favSeriesCacheRef.current.get(k), segMode);
      const parts = favScoreSnapshot?.scores.get(favScoreKey(f.market, f.code));
      return parts ? { ...row, ...parts } : row;
    });
    // 默认排序：亏损时段占比低者优先（无数据排最后）；占比相同再按三板块当前分段模式收益均值降序。
    // 点击列头仍可按单列排序
    return rows.sort((a, b) => favRowDefaultCmp(a, b, segMode));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [favorites, favTableTick, boardSegsMemo, segMode, favScoreSnapshot]);

  // ── 区间涨幅 Top 榜（跟随板块开关的分段口径 · A 股前 7 + 港股通前 3 · 已收藏剔除后剩几只展示几只）──
  const [topStocks, setTopStocks] = useState<FavStock[]>([]);
  const [topHkStocks, setTopHkStocks] = useState<FavStock[]>([]);
  const [topPctMap, setTopPctMap] = useState<Record<string, number>>({});
  const [topLoading, setTopLoading] = useState(false);

  type TopMoversEntry = { stocks: FavStock[]; hkStocks: FavStock[]; pctMap: Record<string, number> };
  const topMoversCacheRef = useRef(new Map<string, TopMoversEntry>());
  const topMoversInflightRef = useRef(new Map<string, Promise<TopMoversEntry>>());

  // 打开抽屉且展示窗口变化（防抖 800ms）时拉取区间涨幅 Top 榜（A 股 + 港股通），并补拉缺失的个股序列。
  // 结果按 板块 + 展示窗口 缓存；条件不变时再次打开抽屉直接复用，不重复请求后端计算。
  useEffect(() => {
    if (!favDrawerOpen || !pts.length) return;
    const winStart = pts[effStart]?.date;
    const winEnd = pts[effEnd]?.date;
    if (!winStart || !winEnd) return;
    const fullStart = pts[0]?.date;
    const fullEnd = pts[pts.length - 1]?.date;
    if (!fullStart || !fullEnd) return;
    const cacheKey = `${board}|${winStart}|${winEnd}|${segmentSource}`;
    let cancelled = false;
    const ensureSeries = (entry: TopMoversEntry) => {
      const missing = [...entry.stocks, ...entry.hkStocks]
        .filter((s) => !favSeriesCacheRef.current.has(`${s.market}:${s.code}`));
      if (!missing.length) return;
      void Promise.all(missing.map(async (s) => {
        const key = `${s.market}:${s.code}`;
        try { favSeriesCacheRef.current.set(key, await fetchStockPeriodSeries(s.code, fullStart, fullEnd, s.market)); } catch { /* 静默 */ }
      })).then(() => setFavTableTick((t) => t + 1));
    };
    const applyEntry = (entry: TopMoversEntry) => {
      setTopPctMap(entry.pctMap);
      setTopStocks(entry.stocks);
      setTopHkStocks(entry.hkStocks);
      ensureSeries(entry);
    };
    const cached = topMoversCacheRef.current.get(cacheKey);
    if (cached) {
      applyEntry(cached);
      setTopLoading(false);
      return;
    }
    const timer = setTimeout(() => {
      setTopLoading(true);
      let req = topMoversInflightRef.current.get(cacheKey);
      if (!req) {
        req = fetchTopMovers(winStart, winEnd, 7, 3, board, segmentSource === 'causal' ? 'causal' : 'history')
          .then(({ items, hkItems }) => {
            const pctMap: Record<string, number> = {};
            const stocks: FavStock[] = [];
            const hkStocks: FavStock[] = [];
            for (const it of items) {
              pctMap[`A:${it.code}`] = it.pct;
              stocks.push({ code: it.code, market: 'A', name: it.name ?? it.code, addedAt: 0 });
            }
            for (const it of hkItems) {
              pctMap[`HK:${it.code}`] = it.pct;
              hkStocks.push({ code: it.code, market: 'HK', name: it.name ?? it.code, addedAt: 0 });
            }
            const entry: TopMoversEntry = { stocks, hkStocks, pctMap };
            topMoversCacheRef.current.set(cacheKey, entry);
            return entry;
          })
          .finally(() => { topMoversInflightRef.current.delete(cacheKey); });
        topMoversInflightRef.current.set(cacheKey, req);
      }
      void req.then((entry) => {
        if (cancelled) return;
        applyEntry(entry);
        setTopLoading(false);
      }).catch(() => {
        if (!cancelled) setTopLoading(false);
      });
    }, 800);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [favDrawerOpen, pts, effStart, effEnd, board, segmentSource]);

  // Top 榜行：A 股前 7 + 港股通前 3，已收藏剔除后展示剩余，默认排序与收藏列表一致（亏损时段占比低者优先）
  const topRows = useMemo<FavRow[]>(() => {
    const favKeys = new Set(favorites.map((f) => `${f.market}:${f.code}`));
    const build = (s: FavStock) => {
      const r = buildFavRow(s, boardSegsMemo, (k) => favSeriesCacheRef.current.get(k), segMode);
      r.pct = topPctMap[`${s.market}:${s.code}`] ?? null;
      const parts = favScoreSnapshot?.scores.get(favScoreKey(s.market, s.code));
      return parts ? { ...r, ...parts } : r;
    };
    // A 股前 7 + 港股通前 3，已收藏的剔除后剩几只展示几只（不补位）
    const aRows = topStocks.filter((s) => !favKeys.has(`A:${s.code}`)).map(build);
    const hkRows = topHkStocks.filter((s) => !favKeys.has(`HK:${s.code}`)).map(build);
    return [...aRows, ...hkRows].sort((a, b) => favRowDefaultCmp(a, b, segMode));
  }, [topStocks, topHkStocks, topPctMap, favorites, boardSegsMemo, segMode, favTableTick, favScoreSnapshot]);

  // 评分抽屉行：仅保留评分、评分分项与相邻交易日变化
  const scoreRankRows = useMemo<OpriskScoreRankRow[]>(() => {
    const rows = opriskScoreDrawerStocks.map(({
      stock, score, previous_score, score_change, trend_score, opportunity_score, overheat_score,
    }) => ({
      fav: stock,
      cells: {},
      lossTotal: 0,
      segTotal: 0,
      lossByBoard: {},
      score,
      previous_score,
      score_change,
      trend_score,
      opportunity_score,
      overheat_score,
    }));
    return rows.sort((a, b) => b.score - a.score || a.fav.code.localeCompare(b.fav.code));
  }, [opriskScoreDrawerStocks]);

  const scoreSearchKeyword = normalizeQuery(scoreSearch);
  const {
    scoreUpRows,
    scoreDownRows,
    scoreFlatRows,
    scoreUpTotal,
    scoreDownTotal,
    scoreFlatTotal,
  } = useMemo(() => {
    const scoreUpRows: OpriskScoreRankRow[] = [];
    const scoreDownRows: OpriskScoreRankRow[] = [];
    const scoreFlatRows: OpriskScoreRankRow[] = [];
    let scoreUpTotal = 0;
    let scoreDownTotal = 0;
    let scoreFlatTotal = 0;
    for (const row of scoreRankRows) {
      const change = row.score_change;
      if (change == null) continue;
      const isUp = change > 0;
      const isFlat = change === 0;
      if (isUp) scoreUpTotal += 1;
      else if (isFlat) scoreFlatTotal += 1;
      else scoreDownTotal += 1;
      // 评分持平默认不进入升降两张表，只在搜索命中时单独展示。
      if (isFlat && !scoreSearchKeyword) continue;
      if (scoreSearchKeyword) {
        const codeMatched = row.fav.code.toLowerCase().includes(scoreSearchKeyword);
        const name = normalizeQuery(row.fav.name);
        if (!codeMatched && !matchesPinyinKeyword(scoreSearchKeyword, name)) continue;
      }
      if (isUp) scoreUpRows.push(row);
      else if (isFlat) scoreFlatRows.push(row);
      else scoreDownRows.push(row);
    }
    return { scoreUpRows, scoreDownRows, scoreFlatRows, scoreUpTotal, scoreDownTotal, scoreFlatTotal };
  }, [scoreRankRows, scoreSearchKeyword]);
  const scoreSearchActive = scoreSearchKeyword.length > 0;
  const scoreSearchNoResult = scoreSearchActive
    && !opriskRankingsLoading
    && scoreUpRows.length + scoreDownRows.length + scoreFlatRows.length === 0;
  const scorePercentileOf = (row: OpriskScoreRankRow): number | null => (
    scorePercentiles[`${row.fav.market}:${row.fav.code}`] ?? null
  );
  const scoreDateA = formatScoreDate(opriskRankings?.score_date_a);
  const scoreDateHk = formatScoreDate(opriskRankings?.score_date_hk);

  const scoreDrawerColumns = [
    stockColumn(
      (r) => `${r.fav.market}:${r.fav.code}` === curFavKey,
      // eslint-disable-next-line react-hooks/refs
      (f) => {
        setScoreDrawerOpen(false);
        void loadStock(f.code, f.market);
        containerRef.current?.scrollIntoView?.({ behavior: 'smooth', block: 'center' });
      },
      '点击叠加该个股并定位到机会风险曲线',
    ),
    SCORE_PARTS_COLUMN,
    {
      title: '上一交易日评分',
      align: 'center' as const,
      width: 112,
      render: (_: unknown, r: OpriskScoreRankRow) => (
        <span className="font-mono">{r.previous_score ?? '--'}</span>
      ),
    },
    {
      title: '评分变化',
      align: 'center' as const,
      width: 86,
      render: (_: unknown, r: OpriskScoreRankRow) => {
        const v = r.score_change;
        if (v == null) return <span className="text-tertiary-text">--</span>;
        return (
          <span className="font-mono font-semibold" style={{ color: v > 0 ? UP : v < 0 ? DOWN : '#94a3b8' }}>
            {v > 0 ? '+' : ''}{v}
          </span>
        );
      },
    },
    {
      title: (
        <div
          className="flex flex-col items-center leading-tight"
          title={`评分日期：A 股 ${scoreDateA ?? '--'} · 港股 ${scoreDateHk ?? '--'}`}
        >
          <span className="whitespace-nowrap">评分</span>
          <span className="mt-0.5 whitespace-nowrap font-mono text-[10px] font-normal leading-none text-tertiary-text">
            A股 {scoreDateA ?? '--'}
          </span>
          <span className="mt-0.5 whitespace-nowrap font-mono text-[10px] font-normal leading-none text-tertiary-text">
            港股 {scoreDateHk ?? '--'}
          </span>
        </div>
      ),
      dataIndex: 'score',
      align: 'center' as const,
      width: 112,
      sorter: (a: OpriskScoreRankRow, b: OpriskScoreRankRow) => a.score - b.score,
      defaultSortOrder: 'descend' as const,
      showSorterTooltip: false,
      render: (_: unknown, row: OpriskScoreRankRow) => {
        const v = row.score;
        const color = v >= 70 ? '#22c55e' : v >= 50 ? '#eab308' : v >= 30 ? '#f97316' : '#ef4444';
        return (
          <Tooltip
            mouseEnterDelay={0.05}
            styles={{ root: { maxWidth: 'none' } }}
            title={(
              <div>
                <TechnicalScoreTooltipContent
                  score={v}
                  parts={{
                    trend_score: row.trend_score,
                    opportunity_score: row.opportunity_score,
                    overheat_score: row.overheat_score,
                  }}
                />
                <div className="mt-1 text-[10px] opacity-60">
                  {row.fav.market === 'A' ? '点击前往个股全量' : '点击前往港股通监控'}
                </div>
              </div>
            )}
          >
            <button
              type="button"
              aria-label={row.fav.market === 'A' ? '点击前往个股全量' : '点击前往港股通监控'}
              onClick={() => {
                setScoreDrawerOpen(false);
                if (row.fav.market === 'A') onJumpToStock?.(row.fav.code);
                else onJumpToHk?.(row.fav.code);
              }}
              className="cursor-pointer rounded px-1.5 py-0.5 font-mono text-sm font-semibold hover:opacity-80"
              style={{ color, background: 'rgba(255,255,255,0.06)' }}
            >
              {v}
            </button>
          </Tooltip>
        );
      },
    },
    {
      title: (
        <div
          className="flex flex-col items-center leading-tight"
          title={`当前评分在 ${scorePercentileStart ?? '--'} 至 ${scorePercentileEnd ?? '--'} 该股全部有效历史评分中的分位（并列取中位秩）；点击表头可排序`}
        >
          <span className="whitespace-nowrap">分数分位</span>
          <span className="mt-0.5 whitespace-nowrap font-mono text-[10px] font-normal leading-none text-tertiary-text">
            {scorePctLabel}
          </span>
        </div>
      ),
      align: 'center' as const,
      width: 100,
      sorter: (a: OpriskScoreRankRow, b: OpriskScoreRankRow) => {
        const av = scorePercentileOf(a);
        const bv = scorePercentileOf(b);
        if (av == null && bv == null) return 0;
        if (av == null) return -1;
        if (bv == null) return 1;
        return av - bv;
      },
      // 首次点击优先查看高分位（降序），再切换升序
      sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
      showSorterTooltip: false,
      render: (_: unknown, row: OpriskScoreRankRow) => {
        if (scorePercentilesLoading) {
          return <span className="text-tertiary-text" title="按所选区间加载分位数据中">…</span>;
        }
        const percentile = scorePercentileOf(row);
        if (percentile == null) return <span className="text-tertiary-text">--</span>;
        return <span className="font-mono">{percentile.toFixed(1)}%</span>;
      },
    },
  ];

  const option = useMemo(() => {
    if (!data || !pts.length) return null;
    // 图例开关联动右侧坐标轴：取消指数/个股曲线时对应 Y 轴同步隐藏，grid 右边距随之收窄
    const indexVisible = legendSelected[meta.indexName] !== false;
    const stockSeriesName = stockOverlay ? `${stockOverlay.label} 期间涨跌` : '';
    const stockVisible = !!stockOverlay && legendSelected[stockSeriesName] !== false;
    const dates = pts.map((p) => p.date);
    const overSm = smooth3(pts.map((p) => p.over_pct));
    const underSm = smooth3(pts.map((p) => p.under_pct));
    const shSm = smooth3(pts.map((p) => p.sh_close));
    // 综合评分（口径同 tooltip/顶部：50 + (超卖分位 − 超买分位)/2）>80 的交易日，
    // 在风险值曲线上用金钉标注；相邻连续的评分日只标评分最高的一日
    const scoreMarks: { coord: [string, number]; value: number }[] = [];
    {
      let run: number[] = [];
      const flush = () => {
        if (!run.length) return;
        let best = run[0];
        for (const i of run) {
          if ((pts[i].over_pctile_1y != null && pts[i].under_pctile_1y != null) &&
            scoreOf(pts[i]) > scoreOf(pts[best])) best = i;
        }
        const y = overSm[best];
        if (y != null) scoreMarks.push({ coord: [pts[best].date, y], value: scoreOf(pts[best]) });
        run = [];
      };
      for (let i = 0; i < pts.length; i++) {
        const o = pts[i].over_pctile_1y;
        const u = pts[i].under_pctile_1y;
        if (o != null && u != null && scoreOf(pts[i]) > 80) run.push(i);
        else flush();
      }
      flush();
    }

    // 风险上升时段 → 背景框：随「历史回测时段 / 因果判断时段」切换；
    // 每段按段内指数涨跌分色（涨红 / 跌绿）
    const activeSegs = activeRiseSegs;
    // 叠加个股时用于 tooltip 段内个股涨幅（段内首末有值收盘复利，与统计卡片口径一致）
    const stockCloseByDate = stockSeries
      ? new Map(stockSeries.points.map((p) => [p.date, p.close]))
      : null;
    const stockScoreByDate = stockSeries
      ? new Map(stockSeries.points.map((p) => [p.date, p.score]))
      : null;
    // 评分百分位样本 = 当前所选/缩放区间内的全部有效评分
    const indexScoreSeries = pts.map((pt) => (
      pt.over_pctile_1y != null && pt.under_pctile_1y != null ? scoreOf(pt) : null
    ));
    const indexScoresInRange = indexScoreSeries.slice(effStart, effEnd + 1);
    const rangeStartDate = pts[effStart]?.date;
    const rangeEndDate = pts[effEnd]?.date;
    const stockScoresInRange = stockSeries && rangeStartDate && rangeEndDate
      ? stockSeries.points
        .filter((pt) => pt.date >= rangeStartDate && pt.date <= rangeEndDate)
        .map((pt) => pt.score ?? null)
      : [];
    const riskAreas = activeSegs.map((s) => {
      const c0 = pts[s.a].sh_close;
      const c1 = pts[s.b].sh_close;
      const chgPct = c0 != null && c1 != null && c0 > 0 ? (c1 / c0 - 1) * 100 : null;
      const down = chgPct != null && chgPct < 0;
      const indexText = chgPct == null ? '' : `${chgPct >= 0 ? '+' : ''}${chgPct.toFixed(1)}%`;
      // 叠加个股时，在指数段涨幅下方换行显示该段个股涨跌幅（同段内首末有值收盘复利）
      const stockSeg = stockOverlay && stockCloseByDate
        ? calcStockSegStats(stockCloseByDate, pts, s.a, s.b)
        : null;
      const stockPct = stockSeg?.pct ?? null;
      const stockText = stockPct == null ? '' : `${stockPct >= 0 ? '+' : ''}${stockPct.toFixed(1)}%`;
      const twoLine = chgPct != null && stockPct != null;
      return [
        {
          xAxis: dates[s.a],
          itemStyle: { color: down ? 'rgba(34,197,94,0.09)' : 'rgba(239,68,68,0.09)' },
          // 框顶标注：段内指数涨跌幅（涨红/跌绿）；叠加个股时第二行为个股段内涨跌幅
          label: {
            show: chgPct != null,
            formatter: twoLine ? `{index|${indexText}}\n{stock|${stockText}}` : indexText,
            color: chgPct != null && chgPct >= 0 ? UP : DOWN,
            rich: twoLine
              ? {
                index: { color: chgPct >= 0 ? UP : DOWN, fontSize: 10 },
                stock: { color: stockPct >= 0 ? UP : DOWN, fontSize: 9 },
              }
              : undefined,
            fontSize: 10,
            position: 'insideTop' as const,
            distance: 3,
          },
        },
        { xAxis: dates[s.b] },
      ];
    });

    // 因果判断模式：在风险值曲线上标注各上升段的开始/结束日期。
    // 单日段起止同日，两点重合（结束点较小，叠在开始点中心）。
    const causalStartDots: Array<{ name: string; value: [string, number] }> = [];
    const causalEndDots: Array<{ name: string; value: [string, number] }> = [];
    if (segmentSource === 'causal' && legendSelected['风险值'] !== false) {
      for (const s of activeSegs) {
        const startY = overSm[s.a];
        if (startY != null) {
          causalStartDots.push({ name: '因果上升段开始', value: [dates[s.a], startY] });
        }
        const endY = overSm[s.b];
        if (endY != null) {
          causalEndDots.push({ name: '因果上升段结束', value: [dates[s.b], endY] });
        }
      }
    }

    return {
      grid: { left: 56, right: indexVisible && stockVisible ? 136 : indexVisible ? 64 : stockVisible ? 76 : 44, top: 30, bottom: 56 },
      legend: {
        top: 0,
        textStyle: { fontSize: 12 },
        itemWidth: 14,
        selected: legendSelected,
        // 因果起止圆点只作为图形标注，不进入图例（图下说明里给出黄/蓝点含义）
        data: ['风险值', '机会值', meta.indexName, ...(stockOverlay ? [stockSeriesName] : [])],
      },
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
          const hoverIdx = pts.findIndex((x) => x.date === p.date);
          // 当日指数综合评分（与顶部「综合评价」口径一致）：50 + (超卖分位 − 超买分位)/2
          const indexScore = hoverIdx >= 0 ? (indexScoreSeries[hoverIdx] ?? null) : null;
          const indexScorePct = scorePercentileInRange(indexScoresInRange, indexScore);
          const scoreRow = (name: string, value: number | null, color: string, percentile: number | null) =>
            `<div style="display:flex;justify-content:space-between;gap:18px;font-family:monospace;font-size:11px;line-height:1.8"><span>${name}</span><span style="color:${color};font-weight:600">${value == null ? '--' : `${value}<span style="font-size:9px;font-weight:400;color:#94a3b8"> /100</span><span style="font-size:9px;font-weight:400;color:#94a3b8">（${scorePctLabel} ${percentile == null ? '--' : `${percentile.toFixed(1)}%`}）</span>`}</span></div>`;
          // 悬停点落在展示中的波动段内时，附本段指数涨跌统计（上升段：低→高；下降段：高→低）；
          // 叠加个股时在其下附本段个股涨幅 + 段内价格区间（最低~最高收盘；首末有值收盘复利，与统计卡片口径一致）
          let segHtml = '';
          const segHit = hoverIdx >= 0
            ? activeSegs.find((s) => hoverIdx >= s.a && hoverIdx <= s.b)
            : undefined;
          if (segHit) {
            const segLabel = segmentSource === 'causal' ? '本因果上升段' : '本上升段';
            const range = `（${pts[segHit.a].date.slice(5)} → ${pts[segHit.b].date.slice(5)}）`;
            let segFirstRow = true;
            const segRow = (name: string, pct: number, suffix = '') => {
              const head = segFirstRow
                ? 'border-top:1px solid rgba(255,255,255,0.12);margin-top:2px;padding-top:3px'
                : '';
              const showRange = segFirstRow;
              segFirstRow = false;
              return `<div style="display:flex;justify-content:space-between;gap:18px;font-family:monospace;font-size:11px;line-height:1.8;${head}"><span>${sub(name)}</span><span style="color:${pct >= 0 ? UP : DOWN};font-weight:600">${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%${showRange ? sub(range) : sub(suffix)}</span></div>`;
            };
            const c0 = pts[segHit.a].sh_close;
            const c1 = pts[segHit.b].sh_close;
            if (indexVisible && c0 != null && c1 != null && c0 > 0) {
              segHtml += segRow(`${segLabel}${meta.indexName}`, (c1 / c0 - 1) * 100);
            }
            if (stockVisible && stockCloseByDate && stockOverlay) {
              const stockSeg = calcStockSegStats(stockCloseByDate, pts, segHit.a, segHit.b);
              if (stockSeg) {
                const priceRange = `（${stockSeg.low.toFixed(2)} ~ ${stockSeg.high.toFixed(2)}）`;
                segHtml += segRow(`${stockOverlay.label} ${segLabel}`, stockSeg.pct, priceRange);
              }
            }
          }
          const stockCum = stockOverlay && hoverIdx >= 0 ? stockOverlay.cum[hoverIdx] : null;
          const stockDay = stockOverlay && hoverIdx >= 0 ? stockOverlay.day[hoverIdx] : null;
          const stockScore = stockOverlay && stockScoreByDate ? (stockScoreByDate.get(p.date) ?? null) : null;
          const stockScorePct = scorePercentileInRange(stockScoresInRange, stockScore);
          const stockScoreColor = stockScore == null ? '#94a3b8' : stockScore >= 70 ? '#22c55e' : stockScore >= 50 ? GOLD : stockScore >= 30 ? '#f97316' : UP;
          const stockHtml = stockVisible && stockOverlay && stockCum != null
            ? line(
              `${stockOverlay.label} 期间涨跌`,
              STOCK_COLOR,
              stockCum,
              '%',
              stockDay == null ? '' : ` <span style="color:${stockDay >= 0 ? UP : DOWN}">（当日${stockDay >= 0 ? '+' : ''}${stockDay.toFixed(2)}%）</span>`,
            )
            : '';
          return `<div style="font-weight:600;margin-bottom:2px">${p.date}</div>`
            + (indexVisible ? scoreRow('指数综合评分', indexScore, GOLD, indexScorePct) : '')
            + (stockVisible ? scoreRow('个股技术评分', stockScore, stockScoreColor, stockScorePct) : '')
            + line('风险值（超买占比）', RISK_COLOR, p.over_pct, '%', pctile(p.over_pctile_1y))
            + line('机会值（超卖占比）', OPP_COLOR, p.under_pct, '%', pctile(p.under_pctile_1y))
            + (indexVisible ? line(`${meta.indexName}收盘`, '#93c5fd', p.sh_close, '', shChgHtml) : '')
            + stockHtml
            + segHtml;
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
          show: indexVisible,
          position: 'right', offset: indexVisible && stockVisible ? 66 : 0,
          axisLabel: { formatter: (v: number) => v.toFixed(0) },
          // 叠加个股时指数轴外移，轴名与个股轴名同行对齐（offset 拉开水平距离）
          nameGap: 15,
        },
        {
          type: 'value', scale: true, name: '个股涨跌 %', show: stockVisible,
          position: 'right', offset: 0, splitLine: { show: false },
          axisLabel: { formatter: (v: number) => `${v.toFixed(0)}%`, color: STOCK_COLOR },
          nameTextStyle: { color: STOCK_COLOR },
        },
      ],
      // dataZoom 用当前生效窗口（手动拖动后按日期映射，否则 = 预设 range）。
      // 不能写死 rangeStartIdx：setOption notMerge 重建会把用户刚拖动的滚动条弹回原位
      dataZoom: [
        { type: 'inside', startValue: effStart, endValue: effEnd },
        { type: 'slider', startValue: effStart, endValue: effEnd, bottom: 8 },
      ],
      series: [
        {
          name: '风险值', type: 'line', data: overSm, showSymbol: false,
          smooth: 0.35, smoothMonotone: 'x',
          lineStyle: { width: 1.6, color: RISK_COLOR }, itemStyle: { color: RISK_COLOR }, yAxisIndex: 0,
          markPoint: {
            silent: true,
            symbol: 'pin',
            symbolSize: 30,
            itemStyle: { color: GOLD, opacity: 0.9, borderColor: 'rgba(255,255,255,0.35)', borderWidth: 1 },
            label: {
              show: true, position: 'inside', fontSize: 10, fontWeight: 700, color: '#1c1917',
              formatter: (p: { value?: number }) => (p.value == null ? '' : `${Math.round(p.value)}`),
            },
            data: scoreMarks, // 综合评分 >80 的交易日（相邻连续段取评分最高一日）
          },
          markArea: {
            silent: true,
            itemStyle: { color: 'rgba(239,68,68,0.09)' }, // 默认红色；每段按指数涨跌覆盖（跌=绿）
            data: riskAreas, // 当前时段口径（历史回测 / 因果判断）的风险上升段；段内指数跌为绿框
          },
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
        // 叠加个股：按当前展示窗口起点归一化的期间涨跌幅（右二轴）
        ...(stockOverlay ? [{
          name: `${stockOverlay.label} 期间涨跌`, type: 'line', data: stockOverlay.cum, showSymbol: false,
          connectNulls: true, smooth: 0.3, smoothMonotone: 'x',
          lineStyle: { width: 2, color: STOCK_COLOR }, itemStyle: { color: STOCK_COLOR }, yAxisIndex: 2, z: 8,
        }] : []),
        // 因果判断模式：风险值曲线上的上升段起止圆点（不进入图例）
        ...(segmentSource === 'causal' ? [
          {
            name: '因果上升段开始',
            type: 'scatter',
            yAxisIndex: 0,
            symbol: 'circle',
            symbolSize: 8,
            silent: true,
            tooltip: { show: false },
            itemStyle: { color: CAUSAL_START_DOT_COLOR, borderColor: '#0f172a', borderWidth: 1 },
            z: 9,
            data: causalStartDots,
          },
          {
            name: '因果上升段结束',
            type: 'scatter',
            yAxisIndex: 0,
            symbol: 'circle',
            symbolSize: 4,
            silent: true,
            tooltip: { show: false },
            itemStyle: { color: CAUSAL_END_DOT_COLOR, borderColor: '#0f172a', borderWidth: 1 },
            z: 10,
            data: causalEndDots,
          },
        ] : []),
      ],
    };
  }, [data, scorePctLabel, legendSelected, board, segmentSource, activeRiseSegs, effStart, effEnd, stockOverlay, stockSeries]);

  useEffect(() => {
    if (!containerRef.current) return;
    const chart = echarts.getInstanceByDom(containerRef.current) || echarts.init(containerRef.current);
    chartRef.current = chart;
    // dev 环境暴露实例，便于自动化测试触发图例开关（生产不受影响）
    if (import.meta.env.DEV) {
      (window as unknown as { __opriskChart?: typeof chart }).__opriskChart = chart;
    }
    // 跟踪图例开关状态（tooltip 跟随图例显隐）
    chart.on('legendselectchanged', (p) => setLegendSelected(p.selected as Record<string, boolean>));
    // 跟踪手动拖动 dataZoom 后的显示窗口（统计卡同步）；存起止日期，切板块后仍能对齐同一时间范围
    chart.on('datazoom', () => {
      const opt = chart.getOption();
      const dz = (opt.dataZoom?.[0] ?? {}) as { startValue?: number; endValue?: number };
      const xAxis = opt.xAxis as unknown as Array<{ data?: string[] }> | undefined;
      const dates = xAxis?.[0]?.data ?? [];
      if (typeof dz.startValue === 'number' && typeof dz.endValue === 'number' && dates.length) {
        const a = Math.max(0, Math.min(dates.length - 1, Math.round(dz.startValue)));
        const b = Math.max(a, Math.min(dates.length - 1, Math.round(dz.endValue)));
        setZoomRange({ start: dates[a], end: dates[b] });
      }
    });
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
  const historyWindowStart = pts[effStart]?.date;
  const historyWindowEnd = pts[effEnd]?.date;
  const opriskScoreAlerts = useMemo<OpriskScoreAlert[]>(() => {
    const alerts: OpriskScoreAlert[] = [];
    for (const b of FAV_BOARDS) {
      const boardData = boardSnapshots[b] ?? (b === board ? data : undefined);
      if (!boardData?.points?.length) continue;
      const boardPoints = boardData.points;
      const lastPoint = boardPoints[boardPoints.length - 1];
      const prevPoint = boardPoints[boardPoints.length - 2];
      const riskDelta = lastPoint?.over_pct != null && prevPoint?.over_pct != null
        ? lastPoint.over_pct - prevPoint.over_pct
        : null;
      let belowRiskAboveOppMedian = false;
      if (historyWindowStart && historyWindowEnd) {
        const iStart = boardPoints.findIndex((p) => p.date >= historyWindowStart);
        let iEnd = -1;
        for (let i = 0; i < boardPoints.length; i += 1) {
          if (boardPoints[i].date <= historyWindowEnd) iEnd = i;
          else break;
        }
        const stats = iStart >= 0 && iEnd >= iStart
          ? opriskHistoryStartStatsForPoints(boardPoints, iStart, iEnd)
          : null;
        belowRiskAboveOppMedian = stats?.riskMedian != null && stats.oppMedian != null
          && lastPoint?.over_pct != null && lastPoint?.under_pct != null
          && lastPoint.over_pct < stats.riskMedian
          && lastPoint.under_pct > stats.oppMedian;
      }
      // 原有条件（因果口径风险上升）之外，新增「当前风险值低于所选区间历史回测启动点中位数
      // 且机会值高于该中位数」的并列显示条件；满足任一即进入轮播。
      if (!boardData.causal_rising && !belowRiskAboveOppMedian) continue;
      alerts.push({
        board: b,
        label: BOARD_META[b].label,
        score: boardData.score,
        riskDelta,
        riskUp: riskDelta != null && riskDelta > 0,
      });
    }
    return alerts;
  }, [boardSnapshots, data, board, historyWindowStart, historyWindowEnd]);
  // 风险值/机会值卡片补充：所选区间内历史回测上升段起点的中位数与中位数分位。
  // 统计始终使用历史回测之字分段，不随「历史回测/因果判断」Tab 改变；
  // 只统计启动日（低点）落在当前生效区间内的上升段，区间可来自预设范围或手动缩放。
  const historyStartStats = useMemo(() => {
    const points = data?.points ?? [];
    if (!points.length) return null;
    return opriskHistoryStartStatsForPoints(points, effStart, effEnd);
  }, [data, effStart, effEnd]);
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
  const gap = (a?: number | null, b?: number | null) => {
    if (a == null || b == null) return '--';
    const d = a - b;
    return (
      <span style={{ color: d > 0 ? UP : d < 0 ? DOWN : undefined }}>
        {d > 0 ? '+' : d < 0 ? '-' : ''}{Math.abs(d).toFixed(2)}pct
      </span>
    );
  };
  const fmtScore = (v?: number | null) => {
    if (v == null) return '--';
    return `${v.toFixed(Number.isInteger(v) ? 0 : 1)}分`;
  };
  const gapScore = (a?: number | null, b?: number | null) => {
    if (a == null || b == null) return '--';
    const d = a - b;
    return (
      <span style={{ color: d > 0 ? UP : d < 0 ? DOWN : undefined }}>
        {d > 0 ? '+' : d < 0 ? '-' : ''}{fmtScore(Math.abs(d))}
      </span>
    );
  };
  const historyStatsTitle = historyStartStats
    ? `所选区间 ${pts[effStart]?.date ?? '--'} ~ ${pts[effEnd]?.date ?? '--'} 内、启动日落在区间内的历史回测上升段共 ${historyStartStats.count} 个；启动点中位数为起点风险值/机会值的中位数，中位数分位为各起点值在区间全部有效值中的 mid-rank 分位的中位数；当前值取最新交易日，差距为当前值减启动点中位数（百分点）。`
    : '所选区间内暂无历史回测上升段起点';
  const historyScoreStatsTitle = historyStartStats
    ? `所选区间 ${pts[effStart]?.date ?? '--'} ~ ${pts[effEnd]?.date ?? '--'} 内、启动日落在区间内的历史回测上升段共 ${historyStartStats.count} 个；历史启动点中位数评分为这些启动日综合评分的中位数（仅统计超买/超卖分位均有效的起点）；当前评分取最新交易日综合评分，差距为当前评分减启动点中位数（分）。`
    : '所选区间内暂无历史回测上升段起点';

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
          {/* 顶部徽章行：三板块轮播提示（因果口径风险上升，或风险低于/机会高于所选区间历史启动点中位数） */}
          <div className="mb-2 flex flex-wrap items-center gap-2">
            {opriskScoreAlerts.length > 0 && (
              <div className="min-w-0 flex-1">
                <OpriskScoreAlertBanner alerts={opriskScoreAlerts} />
              </div>
            )}
            <div className="ml-auto flex flex-wrap justify-end gap-2">
              <RangeBadge label="市场状态" value={data.market_state} color={data.market_state === '偏热' ? UP : data.market_state === '偏冷' ? '#38bdf8' : '#e2e8f0'} />
              <RangeBadge label="操作评级" value={data.rating} color={GOLD} />
              <RangeBadge label="综合评价" value={<span>{data.score} <span className="text-[10px] text-tertiary-text">/ 100</span></span>} />
            </div>
          </div>
          {/* 统计卡（叠加个股时增加一张期间涨跌幅卡） */}
          <div className={`grid grid-cols-2 gap-2 ${stockOverlay ? 'md:grid-cols-4 xl:grid-cols-7' : 'md:grid-cols-3 xl:grid-cols-6'}`}>
            <StatCard
              label={`${meta.label}个股`}
              value={data.stock_n.toLocaleString('zh-CN')}
              sub={`参与统计个股 · ${data.latest_date}`}
            />
            <StatCard
              label={meta.indexName}
              value={last?.sh_close?.toFixed(2) ?? '--'}
              valueColor={(last?.sh_pct ?? 0) >= 0 ? UP : DOWN}
              sub={
                (
                  <div className="space-y-0.5">
                    <div>
                      {last?.sh_pct == null ? last?.date : (
                        <span style={{ color: last.sh_pct >= 0 ? UP : DOWN }}>
                          {last.sh_pct >= 0 ? '▲' : '▼'} 当日 {last.sh_pct >= 0 ? '+' : ''}{last.sh_pct.toFixed(2)}% · {last.date}
                        </span>
                      )}
                    </div>
                    <div title={historyScoreStatsTitle} className="space-y-0.5">
                      <div>历史启动点中位数评分 {fmtScore(historyStartStats?.scoreMedian)}</div>
                      <div>当前评分距中位数 {gapScore(data?.score, historyStartStats?.scoreMedian)}</div>
                    </div>
                  </div>
                )
              }
            />
            <StatCard
              label="风险值（超买占比）"
              value={fmtPct(last?.over_pct)}
              valueColor={RISK_COLOR}
              accent={RISK_COLOR}
              sub={(
                <div className="space-y-0.5">
                  <div>{chg(last?.over_pct, prev?.over_pct) ?? '--'} · 近一年分位 {overPctile == null ? '--' : `${overPctile.toFixed(1)}%`}</div>
                  <div title={historyStatsTitle} className="space-y-0.5">
                    <div>历史启动点中位数 {fmtPct(historyStartStats?.riskMedian)} · 中位数分位 {fmtPct(historyStartStats?.riskMedianPct, 1)}</div>
                    <div>当前值距中位数 {gap(last?.over_pct, historyStartStats?.riskMedian)}</div>
                  </div>
                </div>
              )}
            />
            <StatCard
              label="机会值（超卖占比）"
              value={fmtPct(last?.under_pct)}
              valueColor={OPP_COLOR}
              accent={OPP_COLOR}
              sub={(
                <div className="space-y-0.5">
                  <div>{chg(last?.under_pct, prev?.under_pct) ?? '--'} · 近一年分位 {underPctile == null ? '--' : `${underPctile.toFixed(1)}%`}</div>
                  <div title={historyStatsTitle} className="space-y-0.5">
                    <div>历史启动点中位数 {fmtPct(historyStartStats?.oppMedian)} · 中位数分位 {fmtPct(historyStartStats?.oppMedianPct, 1)}</div>
                    <div>当前值距中位数 {gap(last?.under_pct, historyStartStats?.oppMedian)}</div>
                  </div>
                </div>
              )}
            />
            <StatCard
              label="风险上升时段占比"
              value={riseStats ? `${(riseStats.pct * 100).toFixed(1)}%` : '--'}
              valueColor={RISK_COLOR}
              sub={`${pts[effStart]?.date ?? '--'} ~ ${pts[effEnd]?.date ?? '--'} · ${segmentSource === 'causal' ? '因果中位数起点·旧版结束' : '历史回测'} · ${riseStats?.segCount ?? 0} 个上升段交易日`}
            />
            <Tooltip
              placement="bottom"
              title={renderSegTooltip(riseStats?.segs)}
              overlayInnerStyle={{ maxHeight: 280, overflowY: 'auto' }}
            >
              <div className="flex min-w-[150px] flex-1 cursor-default">
                <StatCard
                  label="上升段指数累计涨幅"
                  value={riseStats ? `${riseStats.cum >= 0 ? '+' : ''}${riseStats.cum.toFixed(2)}%` : '--'}
                  valueColor={riseStats && riseStats.cum >= 0 ? UP : DOWN}
                  sub={`${pts[effStart]?.date ?? '--'} ~ ${pts[effEnd]?.date ?? '--'} · 各${segmentSource === 'causal' ? '因果判断' : '历史回测'}上升段指数收益（复利）`}
                />
              </div>
            </Tooltip>
            {stockOverlay && (
              <Tooltip
                placement="bottom"
                title={renderSegTooltip(stockSegStats?.segs)}
                overlayInnerStyle={{ maxHeight: 280, overflowY: 'auto' }}
              >
                <div className="flex min-w-[150px] flex-1 cursor-default">
                  <StatCard
                    label={`${stockOverlay.label} 上升段累计涨幅`}
                    value={stockSegStats?.cum == null ? '--' : `${stockSegStats.cum >= 0 ? '+' : ''}${stockSegStats.cum.toFixed(2)}%`}
                    valueColor={stockSegStats?.cum == null ? undefined : stockSegStats.cum >= 0 ? UP : DOWN}
                    accent={STOCK_COLOR}
                    sub={`${pts[effStart]?.date ?? '--'} ~ ${pts[effEnd]?.date ?? '--'} · ${stockSegStats?.segCount ?? 0} 个${segmentSource === 'causal' ? '因果判断' : '历史回测'}上升段${stockSeries?.market === 'HK' ? '港股' : '个股'}收益（复利）`}
                  />
                </div>
              </Tooltip>
            )}
          </div>
          {/* 板块切换 + 叠加个股 + 区间切换 */}
          <div className="mt-2 flex flex-wrap items-center justify-between gap-2">
            <div className="flex flex-wrap items-center gap-3">
              <div className="text-sm font-medium text-foreground">机会风险 vs {meta.indexName}</div>
              <div className="flex items-center gap-1 rounded-md border border-white/10 bg-black/20 p-0.5 text-xs">
                {(Object.keys(BOARD_META) as KdjBoard[]).map((k) => (
                  <button
                    key={k}
                    type="button"
                    onClick={() => switchBoard(k)}
                    className={`rounded px-2 py-0.5 ${board === k ? 'bg-white/15 font-medium text-foreground' : 'text-secondary-text hover:text-foreground'}`}
                    title={k === 'all' ? '沪深 A 股（不含北交所）' : k === 'cyb' ? '创业板成分股（300/301/302 开头）' : '科创板成分股（688/689 开头）'}
                  >
                    {BOARD_META[k].label}
                  </button>
                ))}
              </div>
              <div className="flex items-center gap-1 rounded-md border border-white/10 bg-black/20 p-0.5 text-xs">
                <span className="px-1 text-tertiary-text">叠加标的</span>
                <span
                  onKeyDown={(e) => {
                    if (e.key !== 'Enter') return;
                    e.preventDefault();
                    e.stopPropagation();
                    // 下拉打开时优先选当前高亮（默认首个）选项，直接用精确代码加载，避免歧义报错
                    const dropdown = document.querySelector('.ant-select-dropdown:not(.ant-select-dropdown-hidden)');
                    const items = dropdown ? Array.from(dropdown.querySelectorAll<HTMLElement>('.ant-select-item-option')) : [];
                    if (symbolOptions.length > 0 && items.length > 0) {
                      const activeIdx = items.findIndex((el) => el.classList.contains('ant-select-item-option-active'));
                      const idx = activeIdx >= 0 ? activeIdx : 0;
                      const o = symbolOptions[Math.min(idx, symbolOptions.length - 1)];
                      setStockInput(o.name);
                      setSymbolOptions([]);
                      void loadStock(o.code, o.market);
                      return;
                    }
                    void loadStock();
                  }}
                >
                  <AutoComplete
                    value={stockInput}
                    options={symbolOptions}
                    filterOption={false}
                    onSearch={(v) => { setStockInput(v); void searchSymbols(v); }}
                    onChange={(v) => setStockInput(v)}
                    onSelect={(_v, option) => {
                      const o = option as unknown as SymbolOption;
                      setStockInput(o.name);
                      setSymbolOptions([]);
                      void loadStock(o.code, o.market);
                    }}
                    onKeyDown={(e) => {
                      // 空格键选中当前高亮（默认首个）下拉选项，行为对齐输入法习惯
                      // 注意：rc-select 虚拟列表下选项不在 aria-controls 的 listbox 内，需查打开的下拉容器
                      if (e.key !== ' ' || e.nativeEvent.isComposing || symbolOptions.length === 0) return;
                      const dropdown = document.querySelector('.ant-select-dropdown:not(.ant-select-dropdown-hidden)');
                      const items = dropdown ? Array.from(dropdown.querySelectorAll<HTMLElement>('.ant-select-item-option')) : [];
                      if (!items.length) return;
                      e.preventDefault();
                      e.stopPropagation();
                      const activeIdx = items.findIndex((el) => el.classList.contains('ant-select-item-option-active'));
                      const idx = activeIdx >= 0 ? activeIdx : 0;
                      const o = symbolOptions[Math.min(idx, symbolOptions.length - 1)];
                      setStockInput(o.name);
                      setSymbolOptions([]);
                      void loadStock(o.code, o.market);
                    }}
                    placeholder="代码/名称/拼音"
                    size="small"
                    popupMatchSelectWidth={270}
                    style={{ width: 132 }}
                  />
                </span>
                <Button
                  type="text"
                  size="small"
                  loading={stockLoading}
                  onClick={() => void loadStock()}
                  style={{ color: STOCK_COLOR, fontSize: 12 }}
                >
                  叠加
                </Button>
                {stockSeries && (
                  <Button
                    type="text"
                    size="small"
                    onClick={toggleFavorite}
                    title={isFav ? '取消收藏（本地保存）' : '收藏该标的（本地保存）'}
                    icon={
                      <Star
                        className="h-3.5 w-3.5"
                        style={isFav ? { color: GOLD, fill: GOLD } : { color: '#94a3b8' }}
                      />
                    }
                  />
                )}
                {stockSeries && (
                  <Button
                    type="text"
                    size="small"
                    onClick={() => { setStockSeries(null); setStockInput(''); setSymbolOptions([]); setStockError(null); }}
                    icon={<X className="h-3 w-3" />}
                    title="清除标的叠加"
                    style={{ color: '#94a3b8' }}
                  />
                )}
              </div>
              {stockError && <span className="text-[11px]" style={{ color: UP }}>{stockError}</span>}
            </div>
            <div className="flex flex-wrap items-center justify-end gap-2">
              <div
                role="tablist"
                aria-label="时段口径"
                className="flex items-center gap-1 rounded-md border border-white/10 bg-black/20 p-0.5 text-xs"
              >
                {SEGMENT_SOURCE_KEYS.map((k) => (
                  <button
                    key={k}
                    type="button"
                    role="tab"
                    aria-selected={segmentSource === k}
                    title={k === 'history'
                      ? '历史回测：风险值3日平滑后之字转折，升幅≥2个百分点确认'
                      : '因果判断：起点=每个交易日向前滚动截取1年历史启动点（仅使用截至当日已确认的数据），风险值低于启动点风险中位数且机会值高于启动点机会值中位数；候选起点再按「下一交易日评分下降且风险值上升」逐日后移；结束沿用旧版综合评分分档连降分段的结束日（只看综合评分，不要求风险值逐日上升）'}
                    onClick={() => setSegmentSource(k)}
                    className={`rounded px-2 py-0.5 ${segmentSource === k ? 'bg-white/15 font-medium text-foreground' : 'text-secondary-text hover:text-foreground'}`}
                  >
                    {SEGMENT_SOURCE_LABEL[k]}
                  </button>
                ))}
              </div>
              <div className="flex items-center gap-1 rounded-md border border-white/10 bg-black/20 p-0.5 text-xs">
                {RANGE_KEYS.map((k) => (
                  <button
                    key={k}
                    type="button"
                    onClick={() => { setRange(k); setZoomRange(null); }}
                    className={`rounded px-2 py-0.5 ${range === k ? 'bg-white/15 font-medium text-foreground' : 'text-secondary-text hover:text-foreground'}`}
                  >
                    {RANGE_LABEL[k]}
                  </button>
                ))}
              </div>
            </div>
          </div>
        </>
      )}
      {/* 常驻挂载：init effect 只跑一次，条件渲染会让 ref 拿不到导致图表空白 */}
      <div className="relative mt-1 h-[420px] w-full">
        <div ref={containerRef} className="h-full w-full" />
        {/* 板块切换/首查加载蒙层：新板块数据未就绪时盖在旧曲线上 */}
        {loading && (
          <div className="absolute inset-0 z-10 flex items-center justify-center bg-black/45" style={{ backdropFilter: 'blur(1px)' }}>
            <div className="flex items-center gap-2 rounded-md border border-white/10 bg-[#12141c]/95 px-4 py-2.5 text-xs text-secondary-text shadow-lg">
              <Spin size="small" className="mr-1" />
              {BOARD_META[board].label}曲线数据计算中（首查可能触发增量统计，约 10-30 秒）…
            </div>
          </div>
        )}
      </div>
      {data && (
        <>
          <div className="mt-1 text-[10px] text-tertiary-text">
            {data.note} · 默认展示 1 年，可切换区间或全量 · {meta.indexName}为右轴 · 曲线经 3 日移动平均平滑显示（悬浮数值为当日真实值） · 金钉=当日综合评分 &gt;80 的交易日（钉在风险曲线上，相邻连续只标评分最高的一日） · 背景框=风险上升时段（上方 Tab 切换：历史回测=风险值3日平滑后之字转折、升幅≥2个百分点确认；因果判断=起点按每个交易日向前滚动截取1年历史启动点（仅使用截至当日已确认的数据），风险值低于启动点风险中位数且机会值高于启动点机会值中位数，候选起点再按「下一交易日评分下降且风险值上升」逐日后移，结束沿用旧版综合评分分档连降分段的结束日（只看综合评分，不要求风险值逐日上升）；段内指数上涨红色、下跌绿色，框顶标注=段内{meta.indexName}涨跌幅{stockOverlay ? '，第二行=该段个股涨跌幅' : ''}）{stockOverlay ? ` · 叠加${stockSeries?.market === 'HK' ? '港股' : '个股'}橙线=以当前展示窗口首个有值日归一化的期间涨跌幅（${stockSeries?.market === 'HK' ? '港股不复权收盘价，休市日沿用前收盘' : 'A 股后复权收盘价'}，右二轴，拖动区间自动重算）` : ''}
          </div>
          {segmentSource === 'causal' && (
            <div className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-0.5 text-[10px] text-tertiary-text">
              <span><span style={{ color: CAUSAL_START_DOT_COLOR }}>●</span> 因果上升段开始</span>
              <span><span style={{ color: CAUSAL_END_DOT_COLOR }}>●</span> 因果上升段结束</span>
              <span>圆点落在风险值曲线上；单日段两点重合</span>
            </div>
          )}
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
      <OpriskRiseRankingsSection
        data={opriskRankingsView}
        segmentSource={rankingSegmentSource}
        loading={opriskRankingsLoading}
        error={opriskRankingsError}
        onPick={(item) => {
          void loadStock(item.code, item.market);
          containerRef.current?.scrollIntoView?.({ behavior: 'smooth', block: 'center' });
        }}
        scoreTopKeys={opriskScoreTopKeys}
        summary={
          <ScoreStrategyCards
            cards={scoreDrawerStrategyCards}
            strategyTab={strategyTab}
            scoreDateA={scoreDateA}
            scoreDateHk={scoreDateHk}
            strategiesLoading={opriskStrategiesLoading}
            loading={opriskRankingsLoading || opriskStrategiesLoading}
            error={strategyPickError}
            onPick={(code, market) => {
              void loadStock(code, market);
              containerRef.current?.scrollIntoView?.({ behavior: 'smooth', block: 'center' });
            }}
          />
        }
      />
      {/* 收藏抽屉：由右侧固定悬浮图标打开 */}
      <Drawer
        title={`收藏标的（${favorites.length}）`}
        placement="right"
        width={800}
        open={favDrawerOpen}
        onClose={() => setFavDrawerOpen(false)}
        destroyOnHidden
      >
        <div className="flex flex-col gap-2">
          <div className="text-[11px] leading-4 text-tertiary-text">
            收益口径：{segmentSource === 'causal'
              ? '因果判断上升段（起点按滚动一年历史启动点风险/机会中位数门槛，结束沿用旧版综合评分分档连降分段结束日）'
              : '历史回测之字上升段（风险值3日平滑后之字转折，升幅≥2pct）'} → 段内首末收盘复利；仅统计上升段，口径与主图「{segmentSource === 'causal' ? '因果判断时段' : '历史回测时段'}」一致。
            期间范围与主图展示区间同步：{pts[effStart]?.date ?? '--'} ~ {pts[effEnd]?.date ?? '--'}，拖动底部滚动条或切换时间范围自动重算。
            <span style={{ color: GOLD }}>★</span> 标记该个股上升段收益最高的板块模式。
            亏损时段 = 各板块{segmentSource === 'causal' ? '因果判断' : '历史回测'}上升段中个股段收益为负的时段数；下方红字为盈利时段占比（盈利时段数 / 个股总时段）。默认按亏损时段占个股总时段比例低者优先，占比相同按三板块上升段收益均值降序。
            下方榜单 = 沪深 A 股（不含北交所）前 7 名 + 港股通前 3 名（已收藏的剔除，剩几只展示几只），入选按{BOARD_META[board].label}风险曲线{segmentSource === 'causal' ? '因果判断' : '历史回测'}上升段累计涨幅（段内首末收盘复利，段覆盖 ≥80%），默认排序与收藏列表一致（亏损时段占比低者优先）；港股用原始收盘价（无复权）。
          </div>
          <div className="text-[11px] leading-4 text-tertiary-text">
            {favScoreLoading ? '评分标签加载中…' : (
              <>个股名称后展示最新技术评分（悬停查看评分构成）；评分标签取最新交易日技术评分分项（趋势/机会/过热；A 股 {favScoreSnapshot?.dateA ?? '--'} · 港股 {favScoreSnapshot?.dateHk ?? '--'}），0 分项不展示。</>
            )}
          </div>
          <Table<FavRow>
            size="small"
            pagination={false}
            dataSource={favRows}
            rowKey={(r) => `${r.fav.market}:${r.fav.code}`}
            loading={favTableLoading}
            // 表头不换行（white-space 可继承到各 th）
            onHeaderRow={() => ({ style: { whiteSpace: 'nowrap' } as React.CSSProperties })}
            locale={{ emptyText: '暂无收藏 · 叠加标的后点击搜索框旁的 ☆ 收藏' }}
            columns={[
              stockColumn(
                (r) => `${r.fav.market}:${r.fav.code}` === curFavKey,
                (f) => { setFavDrawerOpen(false); void loadStock(f.code, f.market); },
              ),
              SCORE_PARTS_COLUMN,
              ...boardColumns(segMode),
              LOSS_COLUMN,
              {
                title: '',
                width: 32,
                render: (_, r) => (
                  <button
                    type="button"
                    onClick={() => removeFavorite(r.fav)}
                    title="移除收藏"
                    className="text-tertiary-text hover:text-foreground"
                  >
                    <X className="h-3 w-3" />
                  </button>
                ),
              },
            ]}
          />
          {/* 区间涨幅 Top 榜（A 股 · 排除已收藏），列结构与收藏列表一致 */}
          <div className="mt-3 flex items-center gap-2 text-[11px] font-medium text-secondary-text">
            上升段累计涨幅榜（{BOARD_META[board].label}口径 · 沪深 A 股前 7 + 港股通前 3 · 已收藏剔除，剩几只展示几只）
            {topLoading && <Loader2 className="h-3 w-3 animate-spin text-tertiary-text" />}
          </div>
          <Table<FavRow>
            size="small"
            pagination={false}
            dataSource={topRows}
            loading={topLoading}
            rowKey={(r) => `${r.fav.market}:${r.fav.code}`}
            onHeaderRow={() => ({ style: { whiteSpace: 'nowrap' } as React.CSSProperties })}
            locale={{ emptyText: topLoading ? '计算上升段累计涨幅中…' : '暂无数据' }}
            columns={[
              stockColumn(
                (r) => `${r.fav.market}:${r.fav.code}` === curFavKey,
                (f) => { setFavDrawerOpen(false); void loadStock(f.code, f.market); },
              ),
              SCORE_PARTS_COLUMN,
              ...boardColumns(segMode),
              LOSS_COLUMN,
              favAddColumn((f) => persistFavorites([...favorites, { ...f, addedAt: Date.now() }])),
            ]}
          />
        </div>
      </Drawer>
      {/* 个股评分排行抽屉：全量候选按较上一交易日评分方向分两张表 */}
      <Drawer
        title="个股评分排行（较上一交易日）"
        placement="right"
        width={800}
        open={scoreDrawerOpen}
        onClose={() => setScoreDrawerOpen(false)}
        destroyOnHidden
      >
        <div className="flex flex-col gap-3">
          <div className="flex flex-wrap items-center gap-2 rounded-md border border-white/10 bg-black/20 px-2 py-1.5 text-[11px] text-secondary-text">
            <span>当前口径</span>
            <span className={`rounded px-1.5 py-0.5 text-[10px] font-medium ${
              scoreSegmentSource === 'causal'
                ? 'bg-sky-500/15 text-sky-300'
                : 'bg-white/10 text-foreground'
            }`}
            >
              {scoreSegmentSource === 'causal' ? '因果判断' : '历史回测'}
            </span>
            <span className="text-tertiary-text">评分候选、分数分位、最新最高分与上升段选股随主图时段 Tab 切换</span>
          </div>
          <div
            data-testid="score-profit-top-picks"
            aria-busy={opriskRankingsLoading || opriskStrategiesLoading}
          >
            <div className="mb-1.5 flex flex-wrap items-center gap-1.5 text-xs font-medium text-secondary-text">
              <span>四套固定筛选策略 · 近一年策略业绩</span>
              <Tooltip title="四套策略分别对应创业板/科创板排行中的收益榜、胜率榜。每个上升段开始时，用截至当日的 3年/5年/全量榜单重算平均盈利时段占比 TOP5，并在其中选当日技术评分最高的一只（同分按代码升序），持有至该段结束。近一年收益为近一年各上升段逐段复利收益，胜率为盈利段数÷有效段数；近一年窗口与页面「1年」一致，首个跨越窗口起点的上升段按窗口首日裁剪。左上角 # 为四张卡片按近一年收益×胜率降序排名；卡片内“收益×胜率比重”为该策略收益×胜率占四套策略中非负收益策略收益×胜率合计的比重，负收益策略不参与分母计算且比重记为 0。上方 Tab 可切换卡片选股口径：有任一板块当前处于上升段时默认“上升段选股”，显示各策略最近上升段开始日选出的个股；否则默认“最新最高分”，显示各策略在当前 3年/5年/全量窗口平均盈利时段占比 TOP5 中评分最高的一只。">
                <span className="cursor-help text-tertiary-text">?</span>
              </Tooltip>
              <span className="ml-auto text-[10px] font-normal text-tertiary-text">点击卡片叠加到机会风险曲线</span>
            </div>
            <div className="mb-2 flex flex-wrap items-center gap-2">
              <Segmented
                size="small"
                value={strategyTab}
                onChange={(value) => setStrategyTabChoice(value as ScoreStrategyTab)}
                options={[
                  { label: '上升段选股', value: 'segment' },
                  { label: '最新最高分', value: 'latest' },
                ]}
              />
              {opriskStrategies ? (
                <span className="text-[10px] font-normal text-tertiary-text">
                  {opriskStrategies.any_board_rising
                    ? `${(opriskStrategies.rising_boards ?? [])
                      .map((b) => (b === 'cyb' ? '创业板' : '科创板'))
                      .join('、') || '有'}处于上升段，默认展示上升段选股`
                    : '当前无板块处于上升段，默认展示最新最高分'}
                </span>
              ) : opriskStrategiesLoading ? (
                <span className="text-[10px] font-normal text-tertiary-text">正在判断板块上升段状态…</span>
              ) : opriskStrategiesError ? (
                <span className="text-[10px] font-normal text-tertiary-text">板块上升段状态加载失败</span>
              ) : null}
            </div>
            <ScoreStrategyCards
              cards={scoreDrawerStrategyCards}
              strategyTab={strategyTab}
              scoreDateA={scoreDateA}
              scoreDateHk={scoreDateHk}
              strategiesLoading={opriskStrategiesLoading}
              loading={strategyPickLoading}
              error={strategyPickError}
              onPick={(code, market) => {
                setScoreDrawerOpen(false);
                void loadStock(code, market);
                containerRef.current?.scrollIntoView?.({ behavior: 'smooth', block: 'center' });
              }}
            />
          </div>
          <Input
            allowClear
            aria-label="搜索评分排行个股"
            value={scoreSearch}
            onChange={(e) => setScoreSearch(e.target.value)}
            prefix={<Search className="h-4 w-4 text-tertiary-text" />}
            placeholder="搜索代码、名称或拼音（全拼/首字母）"
            autoComplete="off"
            spellCheck={false}
          />
          <div className="text-[11px] leading-4 text-tertiary-text">
            个股范围 =「上升段累计收益排行」{scoreSegmentSource === 'causal' ? '因果判断' : '历史回测'}口径收益榜 + 胜率榜全部个股（去重）；A 股评分取「个股全量」技术评分，
            港股评分取「港股通监控」技术评分（机会 80% + 趋势确认 20% − 过热扣分）。
            评分日：A 股 {scoreDateA ?? '--'} · 港股 {scoreDateHk ?? '--'}。
            按当前评分与各自上一交易日评分比较：评分上升、评分下降分别列示，评分持平、无当前评分或无上一交易日评分默认不列入；搜索时会单独显示评分持平的命中个股。各表均默认按当前评分从高到低排列。
            「分数分位」按机会风险主图当前选择的时间范围（手动缩放后按可视区间）内该股全部有效历史评分计算，并列值取中位秩；切换主图区间会重算，无有效样本显示 --。
          </div>
          {scorePercentilesError && (
            <div className="text-[11px]" style={{ color: UP }}>
              分数分位加载失败：{scorePercentilesError}
            </div>
          )}
          {opriskRankingsError ? (
            <div className="py-3 text-sm" style={{ color: UP }}>{opriskRankingsError}</div>
          ) : scoreSearchNoResult ? (
            <div className="flex flex-col items-center gap-1 py-10 text-center text-sm text-secondary-text">
              <span>未找到匹配「{scoreSearch.trim()}」的个股</span>
              <span className="text-[11px] text-tertiary-text">支持股票代码、名称、拼音全拼或首字母</span>
            </div>
          ) : (
            <>
              <div>
                <div className="mb-1 flex items-center justify-between text-xs font-medium text-secondary-text">
                  <span>相比上一交易日，评分上升排行</span>
                  <span>
                    {scoreSearchActive ? `${scoreUpRows.length} / ${scoreUpTotal} 只` : `${scoreUpRows.length} 只`}
                  </span>
                </div>
                <Table<OpriskScoreRankRow>
                  size="small"
                  pagination={false}
                  dataSource={scoreUpRows}
                  loading={opriskRankingsLoading}
                  rowKey={(r) => `${r.fav.market}:${r.fav.code}`}
                  onHeaderRow={() => ({ style: { whiteSpace: 'nowrap' } as React.CSSProperties })}
                  scroll={{ y: 320 }}
                  locale={{
                    emptyText: opriskRankingsLoading
                      ? '排行数据加载中…'
                      : scoreSearchActive ? '没有匹配的个股' : '暂无评分上升个股',
                  }}
                  columns={scoreDrawerColumns}
                />
              </div>
              <div>
                <div className="mb-1 flex items-center justify-between text-xs font-medium text-secondary-text">
                  <span>相比上一交易日，评分下降排行</span>
                  <span>
                    {scoreSearchActive ? `${scoreDownRows.length} / ${scoreDownTotal} 只` : `${scoreDownRows.length} 只`}
                  </span>
                </div>
                <Table<OpriskScoreRankRow>
                  size="small"
                  pagination={false}
                  dataSource={scoreDownRows}
                  loading={opriskRankingsLoading}
                  rowKey={(r) => `${r.fav.market}:${r.fav.code}`}
                  onHeaderRow={() => ({ style: { whiteSpace: 'nowrap' } as React.CSSProperties })}
                  scroll={{ y: 320 }}
                  locale={{
                    emptyText: opriskRankingsLoading
                      ? '排行数据加载中…'
                      : scoreSearchActive ? '没有匹配的个股' : '暂无评分下降个股',
                  }}
                  columns={scoreDrawerColumns}
                />
              </div>
              {scoreSearchActive && scoreFlatRows.length > 0 && (
                <div>
                  <div className="mb-1 flex items-center justify-between text-xs font-medium text-secondary-text">
                    <span>相比上一交易日，评分持平</span>
                    <span>{scoreFlatRows.length} / {scoreFlatTotal} 只</span>
                  </div>
                  <Table<OpriskScoreRankRow>
                    size="small"
                    pagination={false}
                    dataSource={scoreFlatRows}
                    loading={opriskRankingsLoading}
                    rowKey={(r) => `${r.fav.market}:${r.fav.code}`}
                    onHeaderRow={() => ({ style: { whiteSpace: 'nowrap' } as React.CSSProperties})}
                    scroll={{ y: 320 }}
                    locale={{
                      emptyText: opriskRankingsLoading
                        ? '排行数据加载中…'
                        : '没有匹配的个股',
                    }}
                    columns={scoreDrawerColumns}
                  />
                </div>
              )}
            </>
          )}
        </div>
      </Drawer>
      {/* 右侧固定悬浮入口：任意时刻可打开收藏抽屉，徽标显示收藏数量 */}
      <div className="fixed right-0 top-1/2 z-40 flex -translate-y-1/2 flex-col items-end gap-2">
        <button
          type="button"
          onClick={() => setFavDrawerOpen(true)}
          title="收藏标的"
          className="flex flex-col items-center gap-0.5 rounded-l-md border border-r-0 border-white/10 bg-black/60 px-1.5 py-2.5 backdrop-blur hover:bg-black/80"
        >
          <Star
            className="h-4 w-4"
            style={favorites.length ? { color: GOLD, fill: GOLD } : { color: '#94a3b8' }}
          />
          <span className="font-mono text-[10px] leading-none text-secondary-text">{favorites.length}</span>
        </button>
        <button
          type="button"
          onClick={() => {
            setScoreDrawerOpen(true);
          }}
          title="个股评分排行"
          className="flex flex-col items-center gap-0.5 rounded-l-md border border-r-0 border-white/10 bg-black/60 px-1.5 py-2.5 backdrop-blur hover:bg-black/80"
        >
          <Trophy className="h-4 w-4" style={{ color: GOLD }} />
          <span className="text-[10px] leading-none text-secondary-text">评分</span>
        </button>
      </div>
    </Card>
  );
};

export default OpportunityRiskPanel;
