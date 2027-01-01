import type React from 'react';
import { useEffect, useMemo, useRef, useState, useCallback } from 'react';
import {
  LineChart, Line, XAxis, YAxis, Tooltip, ResponsiveContainer, Legend, Brush,
  BarChart, Bar, CartesianGrid, ReferenceArea, ReferenceLine, ReferenceDot,
} from 'recharts';
import { DatePicker, Table, InputNumber, Checkbox, Button, Tooltip as AntTooltip } from 'antd';
import dayjs from 'dayjs';
import { Play, Loader2, Activity, Download, Trash2 } from 'lucide-react';
import { AppPage, Card, StatCard, EmptyState, ApiErrorAlert } from '../components/common';
import { CandlestickMiniChart } from '../components/charts/CandlestickMiniChart';
import { CapitalCurveTooltip, fmtMoney, fmtSignedPct, buildCapitalCurveChartMeta } from '../components/charts/CapitalCurveTooltip';
import apiClient from '../api';
import type { StockKLineItem } from '../api/stocks';
import { stocksApi } from '../api/stocks';
import type { ParsedApiError } from '../api/error';
import { getParsedApiError } from '../api/error';
import { VIX_PANIC_EVENTS } from '../data/vixPanicEvents';
import { fetchIndexRiskCurve } from '../api/publicFund';
import { movingAverage } from '../utils/marketRiskMa';
const HOLD_DAY_OPTIONS = [
  { label: '1日', value: 1 },
  { label: '3日', value: 3 },
  { label: '5日', value: 5 },
  { label: '10日', value: 10 },
  { label: '20日', value: 20 },
];

function pct(v: number): string {
  return `${(v * 100).toFixed(2)}%`;
}

// VIX 右侧刻度：20/30/40 按恐慌级别着色（与分界参考线同色系）
function VixRightTick(props: { x?: number; y?: number; payload?: { value?: number | string } }) {
  const x = Number(props.x ?? 0);
  const y = Number(props.y ?? 0);
  const v = Number(props.payload?.value ?? 0);
  const color = v >= 40 ? '#dc2626' : v >= 30 ? '#f87171' : '#facc15';
  return (
    <text x={x + 4} y={y} dy={3} fill={color} fontSize={11} fontWeight={600} textAnchor="start">
      {v}
    </text>
  );
}

const CAPITAL_COLORS = ['#22c55e', '#3b82f6', '#f59e0b', '#8b5cf6', '#ef4444'];
// 资金曲线叠加的风控线颜色：原值天蓝、MA20 琥珀
const RISK_RAW_COLOR = '#38bdf8';
const RISK_MA20_COLOR = '#f59e0b';

// zigzag 摆动法找顶峰(H)/低谷(L)：摆幅阈值 threshold（0-100 刻度的百分点），
// 拐点位置由 vals（风控线值）决定，对齐机会风险 findZigzagSegments 的事后确认语义。
// diff = 当前拐点处收益率(rets[idx]) - 上一个相反拐点处收益率（首个拐点或收益率缺失时为 null）
function findZigzagTurns(vals: Array<number | null>, threshold: number, rets: Array<number | null>): Map<number, { kind: 'H' | 'L'; diff: number | null }> {
  const map = new Map<number, { kind: 'H' | 'L'; diff: number | null }>();
  const zig: { idx: number; kind: 'H' | 'L'; diff: number | null }[] = [];
  const pushTurn = (idx: number, kind: 'H' | 'L') => {
    if (vals[idx] == null) return;
    const prev = zig[zig.length - 1];
    let diff: number | null = null;
    if (prev) {
      const curRet = rets[idx];
      const prevRet = rets[prev.idx];
      if (curRet != null && prevRet != null) diff = curRet - prevRet;
    }
    zig.push({ idx, kind, diff });
  };
  let trend: 0 | 1 | -1 = 0; // 0=未定 1=上升找高点 -1=下降找低点
  let ext = 0;
  let minIdx = 0;
  for (let i = 1; i < vals.length; i++) {
    const v = vals[i];
    if (v == null) continue;
    const ev = vals[ext];
    if (ev == null) { ext = i; minIdx = i; continue; }
    if (trend === 0) {
      const mv = vals[minIdx];
      if (mv != null && v < mv) minIdx = i;
      const m2 = vals[minIdx];
      if (m2 != null && v - m2 >= threshold) { pushTurn(minIdx, 'L'); trend = 1; ext = i; }
    } else if (trend === 1) {
      if (v >= ev) ext = i;
      else if (ev - v >= threshold) { pushTurn(ext, 'H'); trend = -1; ext = i; }
    } else {
      if (v <= ev) ext = i;
      else if (v - ev >= threshold) { pushTurn(ext, 'L'); trend = 1; ext = i; }
    }
  }
  for (const t of zig) map.set(t.idx, { kind: t.kind, diff: t.diff });
  return map;
}

// 风控线顶点收益率标注渲染（ReferenceDot 自定义 shape）：拐点画圆点，
// 标注当前持有期累计收益率（涨红跌绿）+ 与上一个相反拐点的收益率差值（当前更高红、否则绿）。
// 注：不再用 Line 的 dot 回调——recharts 会把函数 dot 视为真值，为每个数据点渲染 DotItem，
// 在 React 开发模式性能埋点下，切换历史记录会瞬间生成上万个 measure（带大对象 detail）撑爆内存。
const TurnMarkerDot: React.FC<{
  cx?: number; cy?: number; isPeak?: boolean; ret?: number; diff?: number | null; dotColor?: string;
}> = ({ cx, cy, isPeak, ret, diff, dotColor }) => {
  if (cx == null || cy == null || ret == null) return null;
  const pctText = `${ret >= 0 ? '+' : ''}${(ret * 100).toFixed(1)}%`;
  const color = ret >= 0 ? '#f87171' : '#34d399';
  const diffText = diff != null ? `${diff > 0 ? '+' : ''}${(diff * 100).toFixed(1)}%` : '';
  // 顶部峰值贴上边时标签翻到点下方，避免被裁剪
  const labelAbove = !!isPeak && cy > 30;
  return (
    <g>
      <circle cx={cx} cy={cy} r={3} fill={dotColor} stroke="#12121e" strokeWidth={1} />
      <text
        x={cx}
        y={labelAbove ? cy - 9 : cy + 17}
        textAnchor="middle"
        fontSize={10}
        fontWeight={600}
      >
        <tspan fill={color}>{pctText}</tspan>
        {diff != null && (
          <tspan fill={diff > 0 ? '#f87171' : '#34d399'}>{` (${diffText})`}</tspan>
        )}
      </text>
    </g>
  );
};

// VIX 恐慌标记点（ReferenceDot 自定义 shape）：事件点圆点 + 最新点数值标注
const VixMarkerDot: React.FC<{
  cx?: number; cy?: number; isLast?: boolean; crisis?: boolean; label?: string | null;
}> = ({ cx, cy, isLast, crisis, label }) => {
  if (cx == null || cy == null) return null;
  const labelY = cy < 26 ? cy + 18 : cy - 10;
  return (
    <g>
      <circle
        cx={cx}
        cy={cy}
        r={isLast ? 4 : crisis ? 4.5 : 3.5}
        fill={crisis ? '#dc2626' : isLast ? '#fbbf24' : '#ef4444'}
        stroke={isLast ? '#fff' : '#fbbf24'}
        strokeWidth={isLast ? 1.5 : 1}
      />
      {label ? (
        <text
          x={cx - 8}
          y={labelY}
          textAnchor="end"
          fill="#fbbf24"
          fontSize={11}
          fontWeight={700}
          stroke="#1a1a2e"
          strokeWidth={3}
          style={{ paintOrder: 'stroke' }}
        >
          {label}
        </text>
      ) : null}
    </g>
  );
};

// 风控线顶点标注清单项（ReferenceDot 用）
interface TurnAnn {
  date: string;
  y: number;
  isPeak: boolean;
  ret: number;
  diff: number | null;
}

function buildTurnAnns(
  rows: Array<Record<string, unknown>>,
  turns: Map<number, { kind: 'H' | 'L'; diff: number | null }>,
  valueKey: 'riskRaw' | 'riskMa20',
  periodKey: string,
): TurnAnn[] {
  const out: TurnAnn[] = [];
  turns.forEach((info, idx) => {
    const row = rows[idx];
    if (!row) return;
    const y = row[valueKey];
    const ret = row[periodKey];
    if (typeof y !== 'number' || typeof ret !== 'number') return;
    out.push({ date: String(row.date), y, isPeak: info.kind === 'H', ret, diff: info.diff });
  });
  return out;
}

const FACTOR_LABELS: Record<string, string> = {
  money_flow: '资金流向', margin: '融资融券', chip: '筹码分布',
  technical: '技术形态', limit: '涨跌停', fundamental: '基本面',
  institution_hold: '机构持股', profit_forecast: '盈利预测',
  buyback: '回购', insider_buy: '高管增持', broker_recommend: '券商推荐',
  popularity: '人气', hot_money: '游资', performance: '业绩',
  momentum: '动量', rebound: '反弹', sector: '板块', ma_entry: '均线',
  ranking_momentum: '排名动量', concept_heat: '概念热度',
  alpha042: '均值回归Alpha042', vwap_deviation: 'VWAP偏离',
  gap_reversal: '跳空反转', liquid_oversold: '流动性超卖',
  vwap_reversal: 'VWAP动量反转', gtja114: 'GTJA114',
  alpha60: 'Alpha60收盘位置', money_flow_osc: '资金流振荡',
  market_cap: '小市值',
};

interface FactorInfo {
  name: string;
  weight: number;
}

interface BacktestTrade {
  trade_date: string;
  buy_date: string;
  hold_days: number;
  stock_code: string;
  stock_name: string;
  buy_price: number;
  buy_price_adj?: number;
  sell_date: string;
  sell_price: number;
  sell_price_adj?: number;
  return_pct: number;
  pnl: number;
  allocated: number;
  status: string;
  shares: number;
  pick_rank?: number;
}

function tradesWithEffectivePickRank(trades: BacktestTrade[], topN: number) {
  const groups = new Map<string, BacktestTrade[]>();
  for (const t of trades) {
    const key = t.trade_date;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key)!.push(t);
  }
  const out: Array<BacktestTrade & { effective_pick_rank: number }> = [];
  for (const group of groups.values()) {
    let order = 0;
    for (const t of group) {
      if (t.status === 'canceled') continue;
      order += 1;
      let pr = 0;
      if (t.pick_rank && t.pick_rank >= 1 && t.pick_rank <= topN) {
        pr = t.pick_rank;
      } else if (!t.pick_rank) {
        pr = Math.min(order, topN);
      }
      if (pr >= 1 && pr <= topN) {
        out.push({ ...t, effective_pick_rank: pr });
      }
    }
  }
  return out;
}

interface BacktestResult {
  mode: string;
  date_range: Record<string, string>;
  factors: Array<Record<string, unknown>>;
  params: Record<string, unknown>;
  summary: Record<string, Record<string, number>>;
  capital_curves: Record<string, Array<{ date: string; capital: number }>>;
  rank_ic: Record<string, Record<string, number>>;
  trade_records: BacktestTrade[];
  benchmark_curve: Array<{ date: string; capital: number }>;
}


interface CacheHistoryItem {
  id: number;
  factor_weights: Record<string, number>;
  start_date: string | null;
  end_date: string | null;
  top_n: number;
  hold_days: number[];
  initial_capital?: number;
  created_at: string;
  updated_at?: string;
}


function cacheItemTime(item: CacheHistoryItem): string {
  return item.updated_at || item.created_at || '';
}

function formatCacheHistoryTooltip(item: CacheHistoryItem): string {
  const factors = Object.entries(item.factor_weights)
    .map(([fn, w]) => `${FACTOR_LABELS[fn] || fn}(${w})`)
    .join(' + ') || '默认因子';
  const start = item.start_date || '最早';
  const end = item.end_date || '最新';
  const capital = item.initial_capital != null ? fmtMoney(item.initial_capital) : '--';
  const time = cacheItemTime(item);
  const cachedAt = time ? time.slice(0, 16).replace('T', ' ') : '--';
  return [
    `因子: ${factors}`,
    `选股: ${item.top_n}只`,
    `持有: ${(item.hold_days || []).join('/')}日`,
    `区间: ${start} ~ ${end}`,
    `资金: ${capital}`,
    `缓存: ${cachedAt}`,
  ].join('\n');
}

function cacheParamsMatch(
  item: CacheHistoryItem,
  factorWeights: Record<string, number>,
  startDate: string,
  endDate: string,
  topN: number,
  holdDays: number[],
  initialCapital: number,
): boolean {
  const keys = new Set([...Object.keys(item.factor_weights), ...Object.keys(factorWeights)]);
  for (const key of keys) {
    if ((item.factor_weights[key] ?? 0) !== (factorWeights[key] ?? 0)) return false;
  }
  const itemStart = item.start_date || null;
  const itemEnd = item.end_date || null;
  const reqStart = startDate || null;
  const reqEnd = endDate || null;
  if (itemStart !== reqStart || itemEnd !== reqEnd || item.top_n !== topN) return false;
  const a = [...(item.hold_days || [])].sort((x, y) => x - y).join(',');
  const b = [...holdDays].sort((x, y) => x - y).join(',');
  if (a !== b) return false;
  if (item.initial_capital != null && item.initial_capital !== initialCapital) return false;
  return true;
}



function factorWeightsOnlyMatch(
  a: Record<string, number>,
  b: Record<string, number>,
): boolean {
  const keys = new Set([...Object.keys(a), ...Object.keys(b)]);
  if (keys.size === 0) return false;
  for (const key of keys) {
    if ((a[key] ?? 0) !== (b[key] ?? 0)) return false;
  }
  return true;
}

function buildFactorSelectionFromWeights(
  factorWeights: Record<string, number>,
  availableFactors: FactorInfo[],
): { selected: Record<string, boolean>; weights: Record<string, number> } {
  const defaultWeightByName = new Map(availableFactors.map((f) => [f.name, f.weight]));
  const allNames = new Set([
    ...availableFactors.map((f) => f.name),
    ...Object.keys(factorWeights),
  ]);
  const selected: Record<string, boolean> = {};
  const weights: Record<string, number> = {};
  for (const name of allNames) {
    selected[name] = false;
    weights[name] = defaultWeightByName.get(name) ?? factorWeights[name] ?? 1;
  }
  for (const [fn, fw] of Object.entries(factorWeights)) {
    selected[fn] = true;
    weights[fn] = fw;
  }
  return { selected, weights };
}

function formatTradePrice(raw: number): string {
  if (!raw || raw <= 0) return '--';
  return raw.toFixed(2);
}

function priceDiffersFromAdj(raw: number, adj?: number): boolean {
  return !!adj && adj > 0 && Math.abs(adj - raw) > 0.01;
}

function renderTradePrice(raw: number, adj?: number, label = '后复权') {
  const text = formatTradePrice(raw);
  if (text === '--') return text;
  if (!priceDiffersFromAdj(raw, adj)) return text;
  return (
    <AntTooltip title={`${label}: ${adj!.toFixed(2)}（含权收益，用于盈亏计算）`}>
      <span className="cursor-help border-b border-dotted border-secondary-text/40">{text}</span>
    </AntTooltip>
  );
}

const TASK_KEY = 'simple_factor_bt_task';
const BATCH_COMBOS_TASK_KEY = 'simple_factor_bt_batch_combos_task';

// ── 交易记录 K 线展开 ──────────────────────────────────────────

const TdKLinePanel: React.FC<{ stockCode: string; stockName: string }> = ({ stockCode, stockName }) => {
  const [klines, setKlines] = useState<StockKLineItem[]>([]);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    // 从 2026 年初至今
    void stocksApi.getHistory(stockCode, 365, 'daily', { startDate: '20260101' })
      .then(resp => {
        if (!cancelled) {
          setKlines(resp.data ?? []);
          setLoading(false);
        }
      })
      .catch(() => { if (!cancelled) setLoading(false); });
    return () => { cancelled = true; };
  }, [stockCode]);

  const chartData = useMemo(() => klines
    .filter(d => d.close > 0)
    .map(d => ({
      date: d.date,
      price: d.close,
      open: d.open ?? d.close,
      high: d.high ?? d.close,
      low: d.low ?? d.close,
    })), [klines]);

  if (loading) return <div className="flex h-48 items-center justify-center text-secondary-text"><Loader2 className="mr-2 h-4 w-4 animate-spin" />加载 K 线…</div>;
  if (!chartData.length) return <div className="py-6 text-center text-sm text-secondary-text">暂无日 K 线数据</div>;

  return (
    <div className="w-full min-w-0 py-1">
      <div className="mb-1 text-xs text-tertiary-text">{stockName}（{stockCode}）· 共 {chartData.length} 个交易日 · 2026 年初至今 BOLL</div>
      <CandlestickMiniChart data={chartData} height={200} overlay="boll" />
    </div>
  );
};

const SimpleFactorBacktestPage: React.FC = () => {
  const abortRef = useRef(false);
  const taskIdRef = useRef('');

  const [loading, setLoading] = useState(false);
  const [progressMsg, setProgressMsg] = useState('');
  const [error, setError] = useState<ParsedApiError | null>(null);

  // factors
  const [availableFactors, setAvailableFactors] = useState<FactorInfo[]>([]);
  const [selectedFactors, setSelectedFactors] = useState<Record<string, boolean>>({});
  const [factorWeights, setFactorWeights] = useState<Record<string, number>>({});

  // params
  const [holdDays, setHoldDays] = useState<number[]>([1, 3, 5, 10, 20]);
  const [topN, setTopN] = useState(1);
  const [startDate, setStartDate] = useState<string>('20250101');
  const [endDate, setEndDate] = useState<string>('');
  const [initialCapital, setInitialCapital] = useState(5_000_000);

  // result
  const [result, setResult] = useState<BacktestResult | null>(null);
  const [summaryPeriod, setSummaryPeriod] = useState('5');
  // 风控MA20线默认隐藏（仍可通过图例点击显示）；风控原值默认显示
  const [hiddenLines, setHiddenLines] = useState<Set<string>>(new Set(['riskMa20']));
  // 风控线顶点收益率标注显隐开关（默认关闭）
  const [showMa20Turns, setShowMa20Turns] = useState(false);

  // 美股 VIX 恐慌指数曲线（跟随页面日期区间自动加载，独立图表展示原始点位；与回测无关）
  const [vixCurve, setVixCurve] = useState<Array<{ date: string; close: number }> | null>(null);
  useEffect(() => {
    const start = startDate;
    const end = endDate || dayjs().format('YYYYMMDD');
    if (!start) {
      setVixCurve(null);
      return;
    }
    let alive = true;
    // 美股隔夜数据由 Tushare 次日才发布：若返回尾部早于结束日，延迟重试（最多 3 次，30s 间隔）
    let retries = 0;
    const fetchVix = () => {
      apiClient
        .get('/api/v1/market/vix-curve', { params: { start_date: start, end_date: end } })
        .then((resp) => {
          if (!alive) return;
          // 回测曲线日期为 YYYYMMDD 无横线格式，VIX 统一转换成同格式以便联动过滤
          const pts = (resp.data.points ?? []).map((p: { date: string; close: number }) => ({
            date: p.date.replace(/-/g, ''),
            close: p.close,
          }));
          setVixCurve(pts);
          const last = pts.length ? pts[pts.length - 1].date : '';
          if (last < end && retries < 3) {
            retries += 1;
            setTimeout(() => { if (alive) fetchVix(); }, 30_000);
          }
        })
        .catch(() => {
          if (alive) setVixCurve(null);
        });
    };
    fetchVix();
    return () => {
      alive = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [startDate, endDate]);

  // 风控值（与「风控趋势与均线系统」同源：/index-risk-curve 风控原值，指数级风控值 0-100）：
  // riskRawMap 原值、riskMa20Map 为其 20 日均线，均叠加在资金曲线右轴
  const [riskRawMap, setRiskRawMap] = useState<Map<string, number>>(new Map());
  const [riskMa20Map, setRiskMa20Map] = useState<Map<string, number>>(new Map());
  useEffect(() => {
    let alive = true;
    fetchIndexRiskCurve()
      .then((resp) => {
        if (!alive) return;
        const pts = resp.points ?? [];
        const ma = movingAverage(pts.map((p) => p.risk ?? null), 20);
        const raw = new Map<string, number>();
        const maMap = new Map<string, number>();
        pts.forEach((p, i) => {
          const d = p.date.replace(/-/g, '');
          if (p.risk != null && Number.isFinite(p.risk)) raw.set(d, p.risk);
          const v = ma[i];
          if (v != null && Number.isFinite(v)) maMap.set(d, v);
        });
        setRiskRawMap(raw);
        setRiskMa20Map(maMap);
      })
      .catch(() => {
        if (alive) setRiskMa20Map(new Map());
      });
    return () => {
      alive = false;
    };
  }, []);


  // 新回测结果到达时，默认展示近一年收益最高的持有期（与资金曲线默认刷选窗口同口径，用今天-365天截断）；
  // 近一年无数据的旧回测则退化为全区间收益比较；用户仍可手动切换持有期
  useEffect(() => {
    const curves = result?.capital_curves;
    if (!curves || Object.keys(curves).length === 0) return;
    const cutoff = new Date();
    cutoff.setFullYear(cutoff.getFullYear() - 1);
    const pad = (m: number) => String(m).padStart(2, '0');
    const cutoffStr = `${cutoff.getFullYear()}${pad(cutoff.getMonth() + 1)}${pad(cutoff.getDate())}`;
    const pickBest = (within1y: boolean): string | null => {
      let best: string | null = null;
      let bestRet = -Infinity;
      for (const [hd, curve] of Object.entries(curves)) {
        const arr = (within1y ? curve.filter((p) => String(p.date) >= cutoffStr) : curve) ?? [];
        if (arr.length < 2) continue;
        const first = arr[0].capital;
        const last = arr[arr.length - 1].capital;
        if (!first || first <= 0) continue;
        const ret = last / first - 1;
        if (ret > bestRet) {
          bestRet = ret;
          best = hd;
        }
      }
      return best;
    };
    const best = pickBest(true) ?? pickBest(false);
    if (best) setSummaryPeriod(best);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [result]);

  // 切换持有期时，重置为只展示当前持有期曲线；风控线（riskRaw/riskMa20）的显隐状态由用户控制，不随持有期切换被重置
  useEffect(() => {
    setHiddenLines((prev) => {
      const next = new Set([...prev].filter((k) => k === 'riskRaw' || k === 'riskMa20'));
      holdDays.filter(h => String(h) !== summaryPeriod).forEach(h => next.add(`hd${h}`));
      return next;
    });
  }, [summaryPeriod, holdDays]);

  // presets
  const [presets, setPresets] = useState<Array<{ name: string; factor_weights: Record<string, number> }>>([]);

  // cache
  const [forceRerun, setForceRerun] = useState(false);
  const [cacheHistory, setCacheHistory] = useState<CacheHistoryItem[]>([]);
  const [activeCacheId, setActiveCacheId] = useState<number | null>(null);
  const [activePresetName, setActivePresetName] = useState<string | null>(null);
  const rightPanelRef = useRef<HTMLDivElement>(null);
  const [leftMaxHeight, setLeftMaxHeight] = useState<number | null>(null);
  const pendingCacheApplyRef = useRef<CacheHistoryItem | null>(null);
  const initDoneRef = useRef(false);

  // kline expand
  const [expandedKey, setExpandedKey] = useState<string>('');

  const loadPresets = useCallback(async () => {
    try {
      const resp = await apiClient.get('/api/v1/factor-backtest-simple/presets');
      setPresets(resp.data.presets || []);
    } catch { /* ignore */ }
  }, []);

  const loadCacheHistory = useCallback(async (highlight?: {
    factor_weights: Record<string, number>;
    start_date?: string;
    end_date?: string;
    top_n: number;
    hold_days: number[];
    initial_capital: number;
  }): Promise<CacheHistoryItem | null> => {
    try {
      const resp = await apiClient.get('/api/v1/factor-backtest-simple/cache');
      const items: CacheHistoryItem[] = (resp.data.items || []).sort((a: CacheHistoryItem, b: CacheHistoryItem) => {
        const ac = Object.keys(a.factor_weights).length;
        const bc = Object.keys(b.factor_weights).length;
        if (ac !== bc) return bc - ac; // 多因子排前面
        return cacheItemTime(b).localeCompare(cacheItemTime(a)); // 同类按最近更新时间倒序
      });
      setCacheHistory(items);
      if (!highlight) return null;
      const match = items.find((item) => cacheParamsMatch(
        item,
        highlight.factor_weights,
        highlight.start_date || '',
        highlight.end_date || '',
        highlight.top_n,
        highlight.hold_days,
        highlight.initial_capital,
      )) ?? null;
      setActiveCacheId(match?.id ?? null);
      return match;
    } catch {
      return null;
    }
  }, []);

  // 仅挂载时初始化一次，避免 loadCacheHistory ↔ availableFactors 循环触发重跑
  useEffect(() => {
    if (initDoneRef.current) return;
    initDoneRef.current = true;

    apiClient.get('/api/v1/factor-backtest-simple/factors').then((resp: { data: { factors: FactorInfo[] } }) => {
      const factors: FactorInfo[] = resp.data.factors || [];
      setAvailableFactors(factors);
      const sel: Record<string, boolean> = {};
      const w: Record<string, number> = {};
      factors.forEach((f) => {
        sel[f.name] = false;
        w[f.name] = f.weight;
      });
      setSelectedFactors(sel);
      setFactorWeights(w);
    }).catch(() => {});

    void loadPresets();
    void (async () => {
      await loadCacheHistory();
      try {
        const resp = await apiClient.get('/api/v1/factor-backtest-simple/cache', { params: { limit: 1 } });
        const items: CacheHistoryItem[] = resp.data?.items || [];
        if (items.length > 0) {
          pendingCacheApplyRef.current = items[0];
          const detail = await apiClient.get(`/api/v1/factor-backtest-simple/cache/${items[0].id}`);
          setResult(detail.data.result);
          setActiveCacheId(items[0].id);
        }
      } catch { /* ignore */ }
    })();

    const savedTaskId = localStorage.getItem(TASK_KEY);
    if (savedTaskId) {
      apiClient.get('/api/v1/factor-backtest-simple/status', { params: { task_id: savedTaskId } })
        .then((statusResp) => {
          const data = statusResp.data;
          if (data.status === 'running' || data.status === 'queued') {
            setLoading(true);
            if (data.status_message) setProgressMsg(data.status_message);
            const poll = async () => {
              while (true) {
                await new Promise((r) => setTimeout(r, 2000));
                try {
                  const resp = await apiClient.get('/api/v1/factor-backtest-simple/status', { params: { task_id: savedTaskId } });
                  const d = resp.data;
                  if (d.status_message) setProgressMsg(d.status_message);
                  if (d.status === 'completed') {
                    setResult(d.result);
                    localStorage.removeItem(TASK_KEY);
                    setLoading(false);
                    return;
                  }
                  if (d.status === 'failed') {
                    setError({ message: d.error || '回测失败' } as ParsedApiError);
                    localStorage.removeItem(TASK_KEY);
                    setLoading(false);
                    return;
                  }
                } catch { /* retry */ }
              }
            };
            poll();
          } else if (data.status === 'completed' || data.status === 'failed') {
            localStorage.removeItem(TASK_KEY);
          }
        })
        .catch(() => { localStorage.removeItem(TASK_KEY); });
    }

    const savedBatchComboId = localStorage.getItem(BATCH_COMBOS_TASK_KEY);
    if (savedBatchComboId) {
      apiClient.get('/api/v1/factor-backtest-simple/status', { params: { task_id: savedBatchComboId } })
        .then((statusResp) => {
          const data = statusResp.data;
          if (data.status === 'running' || data.status === 'queued') {
            setBatchCombosLoading(true);
            if (data.status_message) setBatchCombosMsg(data.status_message);
            const poll = async () => {
              while (true) {
                await new Promise((r) => setTimeout(r, 2000));
                try {
                  const resp = await apiClient.get('/api/v1/factor-backtest-simple/status', { params: { task_id: savedBatchComboId } });
                  const d = resp.data;
                  if (d.status_message) setBatchCombosMsg(d.status_message);
                  if (d.status === 'completed') {
                    const cached = d.result?.cached_count ?? d.result?.cached ?? 0;
                    const total = d.result?.total ?? d.result?.factors_tested ?? 0;
                    const errs = d.result?.errors || 0;
                    setBatchCombosLoading(false);
                    setBatchCombosMsg(`组合测试完成 (${cached}/${total} 命中缓存${errs ? `，${errs} 个失败` : ''})`);
                    localStorage.removeItem(BATCH_COMBOS_TASK_KEY);
                    loadCacheHistory();
                    loadPresets();
                    return;
                  }
                  if (d.status === 'failed') {
                    setBatchCombosLoading(false);
                    setError({ title: '批量回测组合失败', message: d.error || '组合测试失败', rawMessage: d.error || '组合测试失败' } as ParsedApiError);
                    localStorage.removeItem(BATCH_COMBOS_TASK_KEY);
                    return;
                  }
                } catch { /* retry */ }
              }
            };
            poll();
          } else {
            localStorage.removeItem(BATCH_COMBOS_TASK_KEY);
          }
        })
        .catch(() => { localStorage.removeItem(BATCH_COMBOS_TASK_KEY); });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const selectedCount = useMemo(
    () => Object.values(selectedFactors).filter(Boolean).length,
    [selectedFactors],
  );

  const applyCacheItemToForm = useCallback((item: CacheHistoryItem) => {
    if (!item.factor_weights || Object.keys(item.factor_weights).length === 0) return;
    const { selected, weights } = buildFactorSelectionFromWeights(item.factor_weights, availableFactors);
    setSelectedFactors(selected);
    setFactorWeights(weights);
    if (item.start_date) setStartDate(item.start_date);
    setEndDate(item.end_date || '');
    if (item.top_n) setTopN(item.top_n);
    if (item.hold_days?.length) {
      setHoldDays([...item.hold_days].sort((a, b) => a - b));
    }
    if (item.initial_capital != null) setInitialCapital(item.initial_capital);
    const matchedPreset = presets.find((pr) => factorWeightsOnlyMatch(pr.factor_weights, item.factor_weights));
    setActivePresetName(matchedPreset?.name ?? null);
  }, [availableFactors, presets]);

  const applyFactorWeightsToForm = useCallback((fw: Record<string, number>, presetName?: string | null) => {
    if (!fw || Object.keys(fw).length === 0) return;
    const { selected, weights } = buildFactorSelectionFromWeights(fw, availableFactors);
    setSelectedFactors(selected);
    setFactorWeights(weights);
    setActivePresetName(presetName ?? presets.find((pr) => factorWeightsOnlyMatch(pr.factor_weights, fw))?.name ?? null);
  }, [availableFactors, presets]);

  const handleLoadFromCache = useCallback(async (cacheId: number, itemOverride?: CacheHistoryItem) => {
    const item = itemOverride ?? cacheHistory.find((i) => i.id === cacheId);
    if (item) {
      if (availableFactors.length > 0) {
        applyCacheItemToForm(item);
      } else {
        pendingCacheApplyRef.current = item;
      }
    }
    try {
      const resp = await apiClient.get(`/api/v1/factor-backtest-simple/cache/${cacheId}`);
      setResult(resp.data.result);
      setActiveCacheId(cacheId);
    } catch { /* ignore */ }
  }, [cacheHistory, applyCacheItemToForm, availableFactors.length]);

  // 因子列表就绪后，应用挂载/历史选中时暂存的缓存参数
  useEffect(() => {
    const pending = pendingCacheApplyRef.current;
    if (!pending || availableFactors.length === 0) return;
    applyCacheItemToForm(pending);
    pendingCacheApplyRef.current = null;
  }, [availableFactors, applyCacheItemToForm]);

  const handleDeleteCache = useCallback(async (cacheId: number) => {
    if (!confirm('确定要删除该历史记录吗？')) {
      return;
    }
    try {
      await apiClient.delete(`/api/v1/factor-backtest-simple/cache/${cacheId}`);
      setCacheHistory((prev) => prev.filter((item) => item.id !== cacheId));
      setActiveCacheId((prev) => (prev === cacheId ? null : prev));
    } catch { /* ignore */ }
  }, []);

  const handleDeletePreset = useCallback(async (presetName: string) => {
    if (!confirm(`确定要删除预设 "${presetName}" 及其历史记录吗？`)) {
      return;
    }
    try {
      await apiClient.delete(`/api/v1/factor-backtest-simple/presets/${presetName}`);
      setPresets((prev) => prev.filter((p) => p.name !== presetName));
      // 刷新缓存历史记录，因为后端已删除对应的 DB 缓存
      loadCacheHistory();
    } catch (err) {
      const apiError = getParsedApiError(err as ParsedApiError);
      console.error('删除预设失败:', apiError?.message || err);
    }
  }, [loadCacheHistory]);

  const handleRun = useCallback(async () => {
    if (selectedCount === 0) return;
    setLoading(true);
    setError(null);
    setProgressMsg('提交中...');
    abortRef.current = false;

    const fw: Record<string, number> = {};
    for (const [name, sel] of Object.entries(selectedFactors)) {
      if (sel) fw[name] = factorWeights[name] || 1.0;
    }

    try {
      const resp = await apiClient.post(
        `/api/v1/factor-backtest-simple/run${forceRerun ? '?force=true' : ''}`,
        {
          factor_weights: fw,
          start_date: startDate || undefined,
          end_date: endDate || undefined,
          top_n: topN,
          hold_days: holdDays,
          initial_capital: initialCapital,
          risk_free_rate: 0.02,
        },
      );

      // 缓存命中：直接返回结果，无需轮询
      if (resp.data.cache_hit && resp.data.status === 'completed') {
        setResult(resp.data.result);
        setLoading(false);
        setProgressMsg('已从缓存加载');
        void (async () => {
          const match = await loadCacheHistory({ factor_weights: fw, start_date: startDate, end_date: endDate, top_n: topN, hold_days: holdDays, initial_capital: initialCapital });
          if (match) applyCacheItemToForm(match);
          if (Object.keys(fw).length >= 2) loadPresets();
        })();
        return;
      }

      const taskId = resp.data.task_id;
      taskIdRef.current = taskId;
      localStorage.setItem(TASK_KEY, taskId);
      setProgressMsg('回测运行中...');

      // poll
      const poll = async () => {
        while (!abortRef.current) {
          await new Promise((r) => setTimeout(r, 2000));
          if (abortRef.current) break;
          try {
            const statusResp = await apiClient.get('/api/v1/factor-backtest-simple/status', {
              params: { task_id: taskId },
            });
            const data = statusResp.data;
            if (data.status_message) setProgressMsg(data.status_message);
            if (data.status === 'completed') {
              setResult(data.result);
              localStorage.removeItem(TASK_KEY);
              setLoading(false);
              void (async () => {
                const match = await loadCacheHistory({ factor_weights: fw, start_date: startDate, end_date: endDate, top_n: topN, hold_days: holdDays, initial_capital: initialCapital });
                if (match) applyCacheItemToForm(match);
                if (Object.keys(fw).length >= 2) loadPresets();
              })();
              return;
            }
            if (data.status === 'failed') {
              setError({ message: data.error || '回测失败' } as ParsedApiError);
              localStorage.removeItem(TASK_KEY);
              setLoading(false);
              return;
            }
          } catch {
            // retry
          }
        }
      };
      poll();
    } catch (err) {
      setError(getParsedApiError(err));
      setLoading(false);
    }
  }, [selectedFactors, factorWeights, startDate, endDate, topN, holdDays, initialCapital, selectedCount, forceRerun, loadCacheHistory, loadPresets, applyCacheItemToForm]);

  const handleStop = useCallback(() => {
    abortRef.current = true;
    setLoading(false);
    localStorage.removeItem(TASK_KEY);
  }, []);

  const [batchLoading, setBatchLoading] = useState(false);
  const [batchMsg, setBatchMsg] = useState('');

  const handleBatchTest = useCallback(async () => {
    setBatchLoading(true);
    setError(null);
    setBatchMsg('提交中...');
    try {
      const resp = await apiClient.post(
        `/api/v1/factor-backtest-simple/batch-test${forceRerun ? '?force=true' : ''}`,
        {
          factor_weights: {},
          start_date: startDate || undefined,
          end_date: endDate || undefined,
          top_n: topN,
          hold_days: holdDays,
          initial_capital: initialCapital,
          risk_free_rate: 0.02,
        },
      );
      const taskId = resp.data.task_id;
      const poll = async () => {
        await new Promise((r) => setTimeout(r, 2000));
        try {
          const s = await apiClient.get('/api/v1/factor-backtest-simple/status', { params: { task_id: taskId } });
          if (s.data.status_message) setBatchMsg(s.data.status_message);
          if (s.data.status === 'completed') {
            const cached = s.data.result?.cached_count ?? s.data.result?.cached ?? 0;
            const total = s.data.result?.factors_tested ?? s.data.result?.total ?? 0;
            setBatchLoading(false);
            setBatchMsg(`批量测试完成 (${cached}/${total} 命中缓存)，报告已保存`);
            loadCacheHistory();
          } else if (s.data.status === 'failed') {
            setBatchLoading(false);
            setError({ message: s.data.error || '批量测试失败' } as ParsedApiError);
          } else {
            poll();
          }
        } catch { poll(); }
      };
      poll();
    } catch (err) {
      setBatchLoading(false);
      setError(getParsedApiError(err));
    }
  }, [startDate, endDate, topN, holdDays, initialCapital, forceRerun, loadCacheHistory]);

  const [cvLoading, setCvLoading] = useState(false);
  const [cvResult, setCvResult] = useState<{
    latest_date: string; total_presets: number;
    cross_stocks: Array<{ ts_code: string; stock_name: string; count: number; presets: string[] }>;
  } | null>(null);

  const [batchCombosLoading, setBatchCombosLoading] = useState(false);
  const [batchCombosMsg, setBatchCombosMsg] = useState("");

  const handleCrossValidate = useCallback(async () => {
    setCvLoading(true);
    setError(null);
    try {
      const resp = await apiClient.post('/api/v1/factor-backtest-simple/cross-validate');
      setCvResult(resp.data);
    } catch (err) {
      setError(getParsedApiError(err));
    } finally {
      setCvLoading(false);
    }
  }, []);

  const handleBatchTestCombos = useCallback(async () => {
    setBatchCombosLoading(true);
    setError(null);
    setBatchCombosMsg('提交中...');
    try {
      const resp = await apiClient.post(
        `/api/v1/factor-backtest-simple/batch-test-combos${forceRerun ? '?force=true' : ''}`,
        {
          factor_weights: {},
          start_date: startDate || undefined,
          end_date: endDate || undefined,
          top_n: topN,
          hold_days: holdDays,
          initial_capital: initialCapital,
          risk_free_rate: 0.02,
        },
      );
      const taskId = resp.data.task_id;
      localStorage.setItem(BATCH_COMBOS_TASK_KEY, taskId);
      const poll = async () => {
        await new Promise((r) => setTimeout(r, 2000));
        try {
          const s = await apiClient.get('/api/v1/factor-backtest-simple/status', { params: { task_id: taskId } });
          if (s.data.status_message) setBatchCombosMsg(s.data.status_message);
          if (s.data.status === 'completed') {
            const cached = s.data.result?.cached_count ?? s.data.result?.cached ?? 0;
            const total = s.data.result?.total ?? s.data.result?.factors_tested ?? 0;
            const errs = s.data.result?.errors || 0;
            setBatchCombosLoading(false);
            setBatchCombosMsg(`组合测试完成 (${cached}/${total} 命中缓存${errs ? `，${errs} 个失败` : ''})`);
            localStorage.removeItem(BATCH_COMBOS_TASK_KEY);
            loadCacheHistory();
            loadPresets();
          } else if (s.data.status === 'failed') {
            setBatchCombosLoading(false);
            setError({ title: '批量回测组合失败', message: s.data.error || '批量测试多因子组合失败', rawMessage: s.data.error || '批量测试多因子组合失败' } as ParsedApiError);
            localStorage.removeItem(BATCH_COMBOS_TASK_KEY);
          } else {
            poll();
          }
        } catch { poll(); }
      };
      poll();
    } catch (err) {
      setBatchCombosLoading(false);
      setError(getParsedApiError(err));
    }
  }, [startDate, endDate, topN, holdDays, initialCapital, forceRerun, loadCacheHistory, loadPresets]);

  // chart data（收益率口径：每条曲线以自身首个有效值为基准，归一化为累计收益率）
  const chartData = useMemo(() => {
    if (!result?.capital_curves) return [];
    const curves = result.capital_curves;
    const allDates = new Set<string>();
    Object.values(curves).forEach((c) => c.forEach((p) => allDates.add(p.date)));
    const sortedDates = [...allDates].sort();
    const rows = sortedDates.map((date) => {
      const point: Record<string, unknown> = { date };
      for (const [hd, curve] of Object.entries(curves)) {
        const found = curve.find((p) => p.date === date);
        if (found) point[`hd${hd}`] = found.capital;
      }
      return point;
    });
    const baseByKey: Record<string, number> = {};
    for (const row of rows) {
      for (const [key, value] of Object.entries(row)) {
        if (key === 'date' || typeof value !== 'number') continue;
        if (baseByKey[key] == null) baseByKey[key] = value;
      }
    }
    return rows.map((row) => {
      const point: Record<string, unknown> = { date: row.date };
      for (const [key, value] of Object.entries(row)) {
        if (key === 'date' || typeof value !== 'number') continue;
        const base = baseByKey[key];
        point[key] = base > 0 ? value / base - 1 : 0;
      }
      return point;
    });
    // 注意：此 memo 只依赖 result、数组引用稳定——recharts v3 受控 Brush 在 data 引用
    // 变化时会卡回全区间（issue #7462）；风控 MA20 附加在下方 chartDataFull
  }, [result]);

  // 附加风控原值与 MA20（原始风控值 0-100，右轴，不参与收益率归一化）：资金曲线主图使用
  const chartDataFull = useMemo(() => {
    if (riskMa20Map.size === 0 && riskRawMap.size === 0) return chartData;
    return chartData.map((row) => ({
      ...row,
      riskRaw: riskRawMap.get(String(row.date)) ?? null,
      riskMa20: riskMa20Map.get(String(row.date)) ?? null,
    }));
  }, [chartData, riskRawMap, riskMa20Map]);

  // 时间刷选窗口（受控 Brush，联动资金曲线与恐慌曲线）
  const [brushRange, setBrushRange] = useState<{ startIndex: number; endIndex: number } | null>(null);
  // recharts v3 受控 Brush 在 data 引用变化时会卡回全区间（issue #7462）：
  // 刷选条以 brushEpoch 重建，且挂载时先不传受控值，下一帧再应用，走纯 prop 变化路径
  const [brushEpoch, setBrushEpoch] = useState(0);
  const [brushPropsReady, setBrushPropsReady] = useState(false);
  const brushDefaultSigRef = useRef('');

  // 拖动刷选条：rAF 合帧 + 同值短路（返回 prev 引用让 React 跳过重渲染）。
  // recharts v3 受控 Brush 会在受控 props 回写时再次触发 onChange，若每次都 set 新对象
  // 会形成 onChange ↔ 回写死循环，渲染进程内存暴涨直接崩溃（Chrome 错误码 5）
  const brushRafRef = useRef<number | null>(null);
  const pendingBrushRef = useRef<{ startIndex: number; endIndex: number } | null>(null);
  useEffect(() => () => {
    if (brushRafRef.current != null) cancelAnimationFrame(brushRafRef.current);
  }, []);
  const handleBrushChange = useCallback((e: { startIndex?: number; endIndex?: number }) => {
    if (e.startIndex == null || e.endIndex == null || e.endIndex < e.startIndex) return;
    pendingBrushRef.current = { startIndex: e.startIndex, endIndex: e.endIndex };
    if (brushRafRef.current != null) return;
    brushRafRef.current = requestAnimationFrame(() => {
      brushRafRef.current = null;
      const next = pendingBrushRef.current;
      pendingBrushRef.current = null;
      if (!next) return;
      setBrushRange((prev) => (
        prev && prev.startIndex === next.startIndex && prev.endIndex === next.endIndex ? prev : next
      ));
    });
  }, []);

  // 受控 Brush 索引钳制在数据范围内：recharts 3.9.0 未含 #7916 修复，
  // 切换历史记录等数据变短的场景下旧索引越界会让 Brush 渲染 NaN 位置
  const brushClampedRange = useMemo(() => {
    if (!brushRange || chartData.length === 0) return null;
    const max = chartData.length - 1;
    const clamp = (v: number) => Math.min(Math.max(Math.round(v), 0), max);
    return { startIndex: clamp(brushRange.startIndex), endIndex: clamp(brushRange.endIndex) };
  }, [brushRange, chartData]);

  // 回测数据变化时，默认刷选窗口为近一年（数据不足一年则从头开始）
  useEffect(() => {
    if (chartData.length === 0) {
      setBrushRange(null);
      brushDefaultSigRef.current = '';
      setBrushPropsReady(false);
      return;
    }
    const cutoff = new Date();
    cutoff.setFullYear(cutoff.getFullYear() - 1);
    const pad = (m: number) => String(m).padStart(2, '0');
    const cutoffStr = `${cutoff.getFullYear()}${pad(cutoff.getMonth() + 1)}${pad(cutoff.getDate())}`;
    const startIdx = chartData.findIndex((p) => String(p.date) >= cutoffStr);
    const sig = `${chartData[0].date}_${chartData.length}_${startIdx}`;
    if (sig === brushDefaultSigRef.current) return;
    brushDefaultSigRef.current = sig;
    setBrushRange({
      startIndex: startIdx >= 0 ? startIdx : 0,
      endIndex: chartData.length - 1,
    });
    setBrushEpoch((e) => e + 1);
    setBrushPropsReady(false);
    const t = setTimeout(() => setBrushPropsReady(true), 0);
    return () => clearTimeout(t);
  }, [chartData]);

  // 资金曲线显示窗口：由下方独立刷选条驱动，避免 Brush 与 syncId 组合时把索引二次同步给 VIX 图
  const visibleChartData = useMemo(() => {
    if (!brushClampedRange || chartDataFull.length === 0) return chartDataFull;
    return chartDataFull.slice(brushClampedRange.startIndex, brushClampedRange.endIndex + 1);
  }, [chartDataFull, brushClampedRange]);

  // 风控线顶点/低谷（zigzag 摆动法，摆幅阈值 3 个百分点；对当前刷选窗口内的序列现算；
  // 差值比较的是拐点处的持有期收益率，随持有期切换重算）
  const RISK_ZIGZAG_TH = 3;
  const retsForDiff = visibleChartData.map((p) => {
    const v = p[`hd${summaryPeriod}`];
    return typeof v === 'number' ? v : null;
  });
  const ma20Turns = useMemo<Map<number, { kind: 'H' | 'L'; diff: number | null }>>(
    () => findZigzagTurns(visibleChartData.map((p) => (typeof p.riskMa20 === 'number' ? p.riskMa20 : null)), RISK_ZIGZAG_TH, retsForDiff),
    [visibleChartData, summaryPeriod],
  );
  const riskRawTurns = useMemo<Map<number, { kind: 'H' | 'L'; diff: number | null }>>(
    () => findZigzagTurns(visibleChartData.map((p) => (typeof p.riskRaw === 'number' ? p.riskRaw : null)), RISK_ZIGZAG_TH, retsForDiff),
    [visibleChartData, summaryPeriod],
  );
  // 风控线顶点标注清单（ReferenceDot）：开启「顶点收益率」时按当前窗内拐点生成，只渲染拐点这几个点
  const rawTurnAnns = useMemo<TurnAnn[]>(
    () => (showMa20Turns ? buildTurnAnns(visibleChartData, riskRawTurns, 'riskRaw', `hd${summaryPeriod}`) : []),
    [showMa20Turns, visibleChartData, riskRawTurns, summaryPeriod],
  );
  const ma20TurnAnns = useMemo<TurnAnn[]>(
    () => (showMa20Turns ? buildTurnAnns(visibleChartData, ma20Turns, 'riskMa20', `hd${summaryPeriod}`) : []),
    [showMa20Turns, visibleChartData, ma20Turns, summaryPeriod],
  );

  // 恐慌曲线只显示刷选窗口内的数据（与资金曲线联动）
  const visibleVixData = useMemo(() => {
    if (!vixCurve?.length) return [];
    if (!brushClampedRange || chartData.length === 0) return vixCurve;
    const startDate = String(chartData[brushClampedRange.startIndex]?.date ?? '');
    const endDate = String(chartData[brushClampedRange.endIndex]?.date ?? '');
    if (!startDate || !endDate) return vixCurve;
    return vixCurve.filter((p) => p.date >= startDate && p.date <= endDate);
  }, [vixCurve, brushRange, chartData]);

  // VIX 轴域（左右两轴共用同一 domain，保证右侧 20/30/40 刻度与分界参考线对齐）
  const vixDomain = useMemo<[number, number]>(() => {
    const vals = visibleVixData.map((d) => Number(d.close)).filter((v) => Number.isFinite(v));
    const min = vals.length ? Math.floor(Math.min(...vals) - 2) : 0;
    const max = vals.length ? Math.max(45, Math.ceil(Math.max(...vals) + 2)) : 50;
    return [min, max];
  }, [visibleVixData]);


  // VIX 恐慌标记：单日涨幅 ≥15%、首次突破 30/40，叠加手工历史事件表（日期 YYYYMMDD）
  // desc 为事件背景/数值上下文，悬停时显示在事件名下方
  const vixMarkers = useMemo(() => {
    const map = new Map<string, { prev?: number; cur?: number; chg: number | null; evt: string[]; desc: string[] }>();
    const curve = vixCurve ?? [];
    for (let i = 1; i < curve.length; i++) {
      const prev = curve[i - 1].close;
      const cur = curve[i].close;
      const chg = prev > 0 ? (cur / prev - 1) * 100 : null;
      const evt: string[] = [];
      const desc: string[] = [];
      if (chg != null && chg >= 15) {
        evt.push(`单日 +${chg.toFixed(1)}%`);
        desc.push(`单日大涨：收盘 ${prev.toFixed(2)} → ${cur.toFixed(2)}，恐慌情绪急剧升温`);
      }
      if (cur >= 40 && prev < 40) {
        evt.push('突破 40（极度恐慌）');
        desc.push(`收盘 ${prev.toFixed(2)} → ${cur.toFixed(2)}，重大危机级别，历史上多对应系统性风险事件`);
      } else if (cur >= 30 && prev < 30) {
        evt.push('突破 30（恐慌）');
        desc.push(`收盘 ${prev.toFixed(2)} → ${cur.toFixed(2)}，市场进入明显恐慌区间`);
      }
      if (evt.length) map.set(curve[i].date, { prev, cur, chg, evt, desc });
    }
    for (const e of VIX_PANIC_EVENTS) {
      const m = map.get(e.date);
      if (m) {
        if (!m.evt.includes(e.label)) m.evt.push(e.label);
        if (e.desc && !m.desc.includes(e.desc)) m.desc.push(e.desc);
      } else {
        map.set(e.date, { chg: null, evt: [e.label], desc: e.desc ? [e.desc] : [] });
      }
    }
    return map;
  }, [vixCurve]);

  // VIX 图标记点清单（ReferenceDot）：恐慌事件日 + 最新交易日（带数值标注）
  const vixDotMarkers = useMemo<
    Array<{ date: string; close: number; isLast: boolean; crisis: boolean; label: string | null }>
  >(() => {
    if (!visibleVixData.length) return [];
    const lastDate = visibleVixData[visibleVixData.length - 1].date;
    const out: Array<{ date: string; close: number; isLast: boolean; crisis: boolean; label: string | null }> = [];
    for (const p of visibleVixData) {
      const isLast = p.date === lastDate;
      const m = vixMarkers.get(p.date);
      if (!isLast && !m) continue;
      out.push({
        date: p.date,
        close: p.close,
        isLast,
        crisis: !!m?.evt.some((s) => s.includes('40')),
        label: isLast && p.close != null ? Number(p.close).toFixed(2) : null,
      });
    }
    return out;
  }, [visibleVixData, vixMarkers]);

  // 当前可见区间 VIX 历史点位的 3% 分位（低于该点位的交易日仅占 3%）
  const vixPct3 = useMemo(() => {
    const vals = visibleVixData
      .map((p) => p.close)
      .filter((v) => Number.isFinite(v))
      .sort((a, b) => a - b);
    const n = vals.length;
    if (n < 20) return null; // 样本太少不画分位线
    const pos = 0.03 * (n - 1);
    const lo = Math.floor(pos);
    const hi = Math.ceil(pos);
    return lo === hi ? vals[lo] : vals[lo] + (vals[hi] - vals[lo]) * (pos - lo);
  }, [visibleVixData]);

  const chartLatestMeta = useMemo(
    () => buildCapitalCurveChartMeta(chartDataFull),
    [chartDataFull],
  );

  // summary stats: compute per hold period from capital curve + trades
  const currentStats = useMemo(() => {
    if (!result) return null;
    const curve = result.capital_curves?.[summaryPeriod];
    if (!curve || curve.length < 2) return null;
    const trades = result.trade_records?.filter((t) => t.hold_days === Number(summaryPeriod)) || [];
    const closed = trades.filter((t) => t.status === 'closed' || t.status === 'extended');
    const openCount = trades.filter((t) => t.status === 'open').length;
    const canceledCount = trades.filter((t) => t.status === 'canceled').length;
    const initCap = (result.params as Record<string, unknown>)?.initial_capital as number || 5_000_000;
    const rfr = (result.params as Record<string, unknown>)?.risk_free_rate as number || 0.02;
    const finalCap = curve[curve.length - 1].capital;
    const totalReturn = (finalCap - initCap) / initCap;
    const periods = curve.length - 1;
    const annualReturn = totalReturn > -1 ? Math.pow(1 + totalReturn, 252 / Math.max(periods, 1)) - 1 : totalReturn;
    const wins = closed.filter((t) => t.return_pct > 0).length;
    const winRate = closed.length > 0 ? wins / closed.length : 0;
    let peak = initCap, mdd = 0, mddStart = '', mddEnd = '';
    let peakDate = curve[0]?.date || '', ddStart = '';
    for (const pt of curve) {
      if (pt.capital > peak) { peak = pt.capital; peakDate = pt.date; }
      const dd = peak > 0 ? (peak - pt.capital) / peak : 0;
      if (dd > 0 && !ddStart) ddStart = pt.date;
      if (dd > mdd) { mdd = dd; mddStart = ddStart || peakDate; mddEnd = pt.date; }
      if (dd === 0) ddStart = '';
    }
    const dr: number[] = [];
    for (let i = 1; i < curve.length; i++) dr.push((curve[i].capital - curve[i - 1].capital) / curve[i - 1].capital);
    const meanR = dr.length > 0 ? dr.reduce((a, b) => a + b, 0) / dr.length : 0;
    const stdR = dr.length > 1 ? Math.sqrt(dr.reduce((s, v) => s + (v - meanR) ** 2, 0) / (dr.length - 1)) : 0;
    const dailyRf = Math.pow(1 + rfr, 1 / 252) - 1;
    const sharpe = stdR > 0 ? (meanR - dailyRf) / stdR * Math.sqrt(252) : 0;
    return {
      total_return: totalReturn, annual_return: annualReturn, sharpe,
      max_drawdown: mdd, mddStart, mddEnd, win_rate: winRate, trade_count: closed.length,
      openCount, canceledCount,
    };
  }, [result, summaryPeriod]);

  // 最大回撤红区：把 mddStart/mddEnd 钳制到当前刷选窗口内的实际日期。
  // 类别轴下 ReferenceArea 的 x 值必须存在于可见切片，否则 recharts 会把边界解析到绘图区外（红区越过坐标轴）。
  const mddArea = useMemo(() => {
    if (!currentStats?.mddStart || !currentStats?.mddEnd || !(currentStats.max_drawdown > 0.001)) return null;
    if (chartData.length === 0) return null;
    const i0 = brushRange ? Math.max(0, Math.min(brushRange.startIndex, chartData.length - 1)) : 0;
    const i1 = brushRange ? Math.max(i0, Math.min(brushRange.endIndex, chartData.length - 1)) : chartData.length - 1;
    const visFirst = String(chartData[i0]?.date ?? '');
    const visLast = String(chartData[i1]?.date ?? '');
    if (!visFirst || !visLast) return null;
    const s = currentStats.mddStart;
    const e = currentStats.mddEnd;
    if (e < visFirst || s > visLast) return null; // 回撤区间完全在窗口外
    return { x1: s < visFirst ? visFirst : s, x2: e > visLast ? visLast : e };
  }, [currentStats, brushRange, chartData]);

  // trades for selected period
  const displayTrades = useMemo(() => {
    if (!result?.trade_records) return [];
    const hd = Number(summaryPeriod);
    return result.trade_records.filter((t) => t.hold_days === hd);
  }, [result, summaryPeriod]);

  // 交易记录分页：默认展示最新一页（回测结果或持有期变化时自动跳到末页）
  const [tradePage, setTradePage] = useState(1);
  const [tradePageSize, setTradePageSize] = useState(100);
  useEffect(() => {
    if (displayTrades.length === 0) return;
    setTradePage(Math.max(1, Math.ceil(displayTrades.length / tradePageSize)));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [displayTrades]);

  // 交易记录表格体默认滚动到底部（最新交易在列表末尾；回测结果/持有期/翻页变化时都滚到底）
  const tradesTableRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (displayTrades.length === 0) return;
    const id = window.setTimeout(() => {
      const body = tradesTableRef.current?.querySelector<HTMLElement>('.ant-table-body');
      if (body) body.scrollTop = body.scrollHeight;
    }, 0);
    return () => window.clearTimeout(id);
  }, [displayTrades, tradePage, tradePageSize]);

  // 按个股汇总已平仓盈亏，取贡献 Top5
  const topContributionStocks = useMemo(() => {
    const closed = displayTrades.filter((t) => t.status === 'closed' || t.status === 'extended');
    if (closed.length === 0) return [];

    const byCode = new Map<string, {
      stock_code: string;
      stock_name: string;
      trade_count: number;
      win_count: number;
      total_pnl: number;
      total_return_pct: number;
    }>();

    for (const t of closed) {
      const prev = byCode.get(t.stock_code) ?? {
        stock_code: t.stock_code,
        stock_name: t.stock_name,
        trade_count: 0,
        win_count: 0,
        total_pnl: 0,
        total_return_pct: 0,
      };
      prev.trade_count += 1;
      if (t.pnl > 0) prev.win_count += 1;
      prev.total_pnl += t.pnl;
      prev.total_return_pct += t.return_pct;
      prev.stock_name = t.stock_name || prev.stock_name;
      byCode.set(t.stock_code, prev);
    }

    const totalPnl = [...byCode.values()].reduce((s, r) => s + r.total_pnl, 0);

    return [...byCode.values()]
      .map((r) => ({
        ...r,
        avg_return_pct: r.trade_count > 0 ? r.total_return_pct / r.trade_count : 0,
        win_rate: r.trade_count > 0 ? r.win_count / r.trade_count : 0,
        contribution_pct: totalPnl !== 0 ? r.total_pnl / totalPnl : 0,
      }))
      .sort((a, b) => b.total_pnl - a.total_pnl)
      .slice(0, 5)
      .map((r, i) => ({ ...r, rank: i + 1 }));
  }, [displayTrades]);

  const effectiveTopN = useMemo(
    () => Number((result?.params as Record<string, unknown>)?.top_n ?? topN),
    [result, topN],
  );

  // 多持仓：按选股顺位 Top1..TopN 汇总收益贡献
  const rankSlotContribution = useMemo(() => {
    if (effectiveTopN <= 1) return [];
    const closed = displayTrades.filter((t) => t.status === 'closed' || t.status === 'extended');
    if (closed.length === 0) return [];

    const ranked = tradesWithEffectivePickRank(closed, effectiveTopN);
    const totalPnl = ranked.reduce((s, t) => s + t.pnl, 0);

    return Array.from({ length: effectiveTopN }, (_, i) => {
      const slot = i + 1;
      const slotTrades = ranked.filter((t) => t.effective_pick_rank === slot);
      const trade_count = slotTrades.length;
      const win_count = slotTrades.filter((t) => t.pnl > 0).length;
      const total_pnl = slotTrades.reduce((s, t) => s + t.pnl, 0);
      const total_return_pct = slotTrades.reduce((s, t) => s + t.return_pct, 0);
      return {
        slot,
        label: `Top${slot}`,
        trade_count,
        total_pnl,
        contribution_pct: totalPnl !== 0 ? total_pnl / totalPnl : 0,
        win_rate: trade_count > 0 ? win_count / trade_count : 0,
        avg_return_pct: trade_count > 0 ? total_return_pct / trade_count : 0,
      };
    });
  }, [displayTrades, effectiveTopN]);

  // 大屏：左侧栏高度跟随右侧内容，历史记录在栏内滚动
  useEffect(() => {
    const el = rightPanelRef.current;
    if (!el) return;

    const syncHeight = () => {
      if (window.innerWidth < 1024) {
        setLeftMaxHeight(null);
        return;
      }
      setLeftMaxHeight(el.offsetHeight);
    };

    syncHeight();
    const ro = new ResizeObserver(syncHeight);
    ro.observe(el);
    window.addEventListener('resize', syncHeight);
    return () => {
      ro.disconnect();
      window.removeEventListener('resize', syncHeight);
    };
  }, [result, summaryPeriod, cacheHistory.length, loading, displayTrades.length, topContributionStocks.length]);

  // IC data
  const icData = useMemo(() => {
    if (!result?.rank_ic) return null;
    const dayData = result.rank_ic[summaryPeriod];
    if (!dayData) return null;
    return Object.entries(dayData).map(([name, ic]) => ({
      name,
      label: FACTOR_LABELS[name] || name,
      ic: Number((ic as number).toFixed(4)),
    })).sort((a, b) => b.ic - a.ic);
  }, [result, summaryPeriod]);

  const tradeColumns = [
    { title: '发现日', dataIndex: 'trade_date', key: 'trade_date', width: 80 },
    { title: '股票', key: 'stock', width: 88, render: (_: unknown, r: BacktestTrade) => (
      <div className="leading-tight">
        <div>{r.stock_name}</div>
        <div className="text-xs text-secondary-text">{r.stock_code}</div>
      </div>
    )},
    { title: '买入日', dataIndex: 'buy_date', key: 'buy_date', width: 80 },
    {
      title: (
        <AntTooltip title="表格为不复权价；盈亏、收益率、买卖金额按后复权价计算（含分红送转）">
          <span className="cursor-help border-b border-dotted border-secondary-text/40">买入价</span>
        </AntTooltip>
      ),
      dataIndex: 'buy_price',
      key: 'buy_price',
      width: 65,
      render: (_: unknown, r: BacktestTrade) => renderTradePrice(r.buy_price, r.buy_price_adj),
    },
    { title: '股数', dataIndex: 'shares', key: 'shares', width: 60, render: (_: unknown, r: BacktestTrade) => r.shares > 0 ? r.shares.toLocaleString() : '--' },
    {
      title: (
        <AntTooltip title="后复权买入价 × 股数（除权日前后与不复权价可能不一致）">
          <span className="cursor-help border-b border-dotted border-secondary-text/40">买入额</span>
        </AntTooltip>
      ),
      key: 'buy_amount',
      width: 80,
      render: (_: unknown, r: BacktestTrade) => {
        if (!r.shares) return '--';
        return Math.round(r.allocated).toLocaleString();
      },
    },
    { title: '卖出日', dataIndex: 'sell_date', key: 'sell_date', width: 80 },
    {
      title: (
        <AntTooltip title="表格为不复权价；盈亏、收益率按后复权价计算">
          <span className="cursor-help border-b border-dotted border-secondary-text/40">卖出价</span>
        </AntTooltip>
      ),
      dataIndex: 'sell_price',
      key: 'sell_price',
      width: 65,
      render: (_: unknown, r: BacktestTrade) => renderTradePrice(r.sell_price, r.sell_price_adj),
    },
    {
      title: (
        <AntTooltip title="后复权卖出价 × 股数">
          <span className="cursor-help border-b border-dotted border-secondary-text/40">卖出额</span>
        </AntTooltip>
      ),
      key: 'sell_amount',
      width: 80,
      render: (_: unknown, r: BacktestTrade) => {
        if (!r.shares) return '--';
        return Math.round(r.allocated + r.pnl).toLocaleString();
      },
    },
    {
      title: (
        <AntTooltip title="按后复权价计算（除权日连续）&#10;上行：收益率（复权买卖价）&#10;下行：盈亏金额">
          <span className="cursor-help border-b border-dotted border-secondary-text/40">收益/盈亏</span>
        </AntTooltip>
      ),
      key: 'return_pnl',
      width: 78,
      render: (_: unknown, r: BacktestTrade) => (
        <div className="leading-tight">
          <div className={r.return_pct >= 0 ? 'text-red-400' : 'text-emerald-400'}>
            {r.return_pct >= 0 ? '+' : ''}{pct(r.return_pct)}
          </div>
          <div className={`text-[11px] ${r.pnl >= 0 ? 'text-red-400' : 'text-emerald-400'}`}>
            {r.pnl >= 0 ? '+' : ''}{r.pnl.toFixed(0)}
          </div>
        </div>
      ),
    },
    { title: '状态', dataIndex: 'status', key: 'status', width: 55, render: (_: unknown, r: BacktestTrade) => {
      const m: Record<string, string> = { closed: '已平', extended: '延期', canceled: '取消', open: '持仓', pending: '待执行', locked: '锁仓' };
      return m[r.status] || r.status;
    }},
  ];

  const rankSlotColumns = [
    { title: '顺位', dataIndex: 'label', key: 'label', width: 64 },
    { title: '交易次数', dataIndex: 'trade_count', key: 'trade_count', width: 80 },
    { title: '累计盈亏', dataIndex: 'total_pnl', key: 'total_pnl', width: 100, render: (_: unknown, r: typeof rankSlotContribution[0]) => (
      <span className={r.total_pnl >= 0 ? 'text-red-400' : 'text-emerald-400'}>
        {r.trade_count > 0 ? `${r.total_pnl >= 0 ? '+' : ''}${r.total_pnl.toFixed(0)}` : '--'}
      </span>
    )},
    {
      title: (
        <AntTooltip title="该顺位累计盈亏占全部已平仓顺位盈亏之和的比例">
          <span className="cursor-help border-b border-dotted border-secondary-text/40">贡献占比</span>
        </AntTooltip>
      ),
      dataIndex: 'contribution_pct',
      key: 'contribution_pct',
      width: 90,
      render: (_: unknown, r: typeof rankSlotContribution[0]) => (r.trade_count > 0 ? pct(r.contribution_pct) : '--'),
    },
    { title: '胜率', dataIndex: 'win_rate', key: 'win_rate', width: 70, render: (_: unknown, r: typeof rankSlotContribution[0]) => (r.trade_count > 0 ? pct(r.win_rate) : '--') },
    { title: '均收益', dataIndex: 'avg_return_pct', key: 'avg_return_pct', width: 80, render: (_: unknown, r: typeof rankSlotContribution[0]) => (
      r.trade_count > 0 ? (
        <span className={r.avg_return_pct >= 0 ? 'text-red-400' : 'text-emerald-400'}>
          {fmtSignedPct(r.avg_return_pct)}
        </span>
      ) : '--'
    )},
  ];

  const contributionColumns = [
    { title: '#', dataIndex: 'rank', key: 'rank', width: 40 },
    { title: '股票', key: 'stock', width: 120, render: (_: unknown, r: typeof topContributionStocks[0]) => (
      <div className="leading-tight">
        <div>{r.stock_name}</div>
        <div className="text-xs text-secondary-text">{r.stock_code}</div>
      </div>
    )},
    { title: '交易次数', dataIndex: 'trade_count', key: 'trade_count', width: 80 },
    { title: '累计盈亏', dataIndex: 'total_pnl', key: 'total_pnl', width: 100, render: (_: unknown, r: typeof topContributionStocks[0]) => (
      <span className={r.total_pnl >= 0 ? 'text-red-400' : 'text-emerald-400'}>
        {r.total_pnl >= 0 ? '+' : ''}{r.total_pnl.toFixed(0)}
      </span>
    )},
    {
      title: (
        <AntTooltip title="该股累计盈亏占全部已平仓盈亏之和的比例">
          <span className="cursor-help border-b border-dotted border-secondary-text/40">贡献占比</span>
        </AntTooltip>
      ),
      dataIndex: 'contribution_pct',
      key: 'contribution_pct',
      width: 90,
      render: (_: unknown, r: typeof topContributionStocks[0]) => pct(r.contribution_pct),
    },
    { title: '胜率', dataIndex: 'win_rate', key: 'win_rate', width: 70, render: (_: unknown, r: typeof topContributionStocks[0]) => pct(r.win_rate) },
    { title: '均收益', dataIndex: 'avg_return_pct', key: 'avg_return_pct', width: 80, render: (_: unknown, r: typeof topContributionStocks[0]) => (
      <span className={r.avg_return_pct >= 0 ? 'text-red-400' : 'text-emerald-400'}>
        {fmtSignedPct(r.avg_return_pct)}
      </span>
    )},
  ];

  return (
    <AppPage className="max-w-none px-2 md:px-3">
      <div className="flex flex-col lg:flex-row lg:items-start gap-5">
        {/* Left Panel */}
        <div
          className="lg:w-[260px] shrink-0 flex flex-col lg:min-h-0 lg:overflow-hidden"
          style={leftMaxHeight != null ? { maxHeight: leftMaxHeight } : undefined}
        >
          <div className="flex shrink-0 flex-col gap-4">
          <Card>
            <div className="space-y-3">
              <div className="font-medium text-sm text-secondary-text">选择因子</div>
              <div className="text-xs text-secondary-text">
                已选 {selectedCount} 个因子
              </div>
              <div className="grid grid-cols-1 gap-1.5">
                {availableFactors.map((f) => (
                  <div key={f.name} className="flex items-center gap-2">
                    <Checkbox
                      checked={!!selectedFactors[f.name]}
                      onChange={(e) => {
                        setActivePresetName(null);
                        setSelectedFactors((p) => ({ ...p, [f.name]: e.target.checked }));
                      }}
                    />
                    <span className="text-sm flex-1 truncate">{FACTOR_LABELS[f.name] || f.name} <span className="text-tertiary-text text-xs">({f.name})</span></span>
                    {selectedFactors[f.name] && (
                      <InputNumber
                        size="small"
                        min={0.1}
                        max={100}
                        step={0.5}
                        value={factorWeights[f.name]}
                        onChange={(v) => {
                          if (v !== null) {
                            setActivePresetName(null);
                            setFactorWeights((p) => ({ ...p, [f.name]: v }));
                          }
                        }}
                        className="w-16"
                      />
                    )}
                  </div>
                ))}
              </div>

              {presets.length > 0 && (
                <div className="pt-3 border-t border-divider">
                  <div className="text-xs text-secondary-text mb-2">快捷组合</div>
                  <div className="space-y-1.5">
                    {presets.map((p) => {
                      const entries = Object.entries(p.factor_weights);
                      const label = entries
                        .map(([fn, w]) => `${FACTOR_LABELS[fn] || fn}(${w})`)
                        .join(' + ');
                      return (
                        <div
                          key={p.name}
                          className="group flex items-center gap-1"
                        >
                          <button
                            type="button"
                            className={`flex-1 cursor-pointer text-left px-2 py-1.5 rounded text-xs border transition-colors leading-relaxed ${
                              p.name === activePresetName
                                ? 'border-blue-500 bg-blue-500/15 ring-1 ring-blue-500/40'
                                : 'border-divider hover:border-blue-500/50 hover:bg-blue-500/10'
                            }`}
                            onClick={() => {
                              applyFactorWeightsToForm(Object.fromEntries(entries), p.name);
                              const matched = cacheHistory.find((item) =>
                                cacheParamsMatch(
                                  item,
                                  Object.fromEntries(entries),
                                  startDate || '',
                                  endDate || '',
                                  topN,
                                  holdDays,
                                  initialCapital,
                                ),
                              );
                              if (matched) {
                                void handleLoadFromCache(matched.id, matched);
                              }
                            }}
                          >
                            {label}
                          </button>
                          <button
                            type="button"
                            className="cursor-pointer px-1.5 py-1.5 rounded text-xs opacity-0 group-hover:opacity-100 hover:bg-red-500/20 hover:text-red-400 transition-all"
                            title="删除该预设"
                            onClick={(e) => {
                              e.stopPropagation();
                              handleDeletePreset(p.name);
                            }}
                          >
                            <Trash2 size={14} />
                          </button>
                        </div>
                      );
                    })}
                  </div>
                </div>
              )}
            </div>
          </Card>

          <Card>
            <div className="space-y-3">
              <div className="font-medium text-sm text-secondary-text">回测参数</div>

              <div>
                <div className="text-xs text-secondary-text mb-1">持有天数</div>
                <div className="flex flex-wrap gap-1">
                  {HOLD_DAY_OPTIONS.map((opt) => (
                    <button
                      key={opt.value}
                      type="button"
                      className={`cursor-pointer px-2 py-1 text-xs rounded border ${
                        holdDays.includes(opt.value)
                          ? 'bg-blue-500/20 border-blue-500 text-blue-400'
                          : 'border-divider text-secondary-text hover:border-secondary-text'
                      }`}
                      onClick={() => {
                        setHoldDays((prev) =>
                          prev.includes(opt.value)
                            ? prev.filter((d) => d !== opt.value)
                            : [...prev, opt.value].sort((a, b) => a - b)
                        );
                      }}
                    >
                      {opt.label}
                    </button>
                  ))}
                </div>
              </div>

              <div className="flex gap-2">
                <div className="w-24">
                  <div className="text-xs text-secondary-text mb-1">选股数</div>
                  <InputNumber
                    min={1}
                    max={50}
                    value={topN}
                    onChange={(v) => v !== null && setTopN(v)}
                    className="w-full"
                  />
                </div>
                <div className="flex-1">
                  <div className="text-xs text-secondary-text mb-1">初始资金</div>
                  <InputNumber
                    min={10000}
                    step={100000}
                    value={initialCapital}
                    onChange={(v) => v !== null && setInitialCapital(v)}
                    className="w-full"
                    formatter={(v) => `${v}`.replace(/\B(?=(\d{3})+(?!\d))/g, ',')}
                    parser={(v) => Number((v || '').replace(/,/g, '')) as unknown as 0}
                  />
                </div>
              </div>

              <div className="flex gap-2">
                <div className="flex-1">
                  <div className="text-xs text-secondary-text mb-1">开始日期</div>
                  <DatePicker
                    className="w-full"
                    value={startDate ? dayjs(startDate) : null}
                    onChange={(d) => setStartDate(d ? d.format('YYYYMMDD') : '')}
                    placeholder="最早"
                  />
                </div>
                <div className="flex-1">
                  <div className="text-xs text-secondary-text mb-1">结束日期</div>
                  <DatePicker
                    className="w-full"
                    value={endDate ? dayjs(endDate) : null}
                    onChange={(d) => setEndDate(d ? d.format('YYYYMMDD') : '')}
                    disabledDate={(d) => d.isAfter(dayjs(), 'day')}
                    placeholder="最新"
                  />
                </div>
              </div>

            </div>
          </Card>

          {error && <ApiErrorAlert error={error} />}

          <div className="flex gap-2">
            {!loading ? (
              <Button
                type="primary"
                block
                icon={<Play className="w-4 h-4" />}
                onClick={handleRun}
                disabled={selectedCount === 0}
              >
                开始回测
              </Button>
            ) : (
              <Button
                block
                danger
                icon={<Loader2 className="w-4 h-4 animate-spin" />}
                onClick={handleStop}
              >
                停止
              </Button>
            )}
          </div>
          <label className="flex items-center gap-1.5 text-xs text-secondary-text cursor-pointer">
            <input
              type="checkbox"
              checked={forceRerun}
              onChange={(e) => setForceRerun(e.target.checked)}
              className="accent-blue-500"
            />
            强制重跑（忽略缓存）
          </label>

          {loading && progressMsg && (
            <div className="text-xs text-blue-400 text-center">{progressMsg}</div>
          )}

          <div className="pt-2 pb-2 border-t border-divider space-y-2">
            <Button
              block
              size="small"
              onClick={handleBatchTest}
              loading={batchLoading}
              disabled={loading}
            >
              逐一测试所有因子
            </Button>
            <Button
              block
              size="small"
              onClick={handleCrossValidate}
              loading={cvLoading}
              disabled={loading || presets.length === 0}
            >
              交叉验证
            </Button>
            <Button
              block
              size="small"
              onClick={handleBatchTestCombos}
              loading={batchCombosLoading}
              disabled={loading || presets.length === 0}
            >
              补全预测
            </Button>
            {batchCombosMsg && (
              <div className="text-xs text-blue-400 text-center mt-1">{batchCombosMsg}</div>
            )}
            {batchMsg && (
              <div className="text-xs text-blue-400 text-center mt-1">{batchMsg}</div>
            )}
            {cvResult && (
              <div className="text-xs text-secondary-text mt-2 space-y-1">
                <div>数据日期: {cvResult.latest_date}，共 {cvResult.total_presets} 个组合</div>
                {cvResult.cross_stocks.filter(s => s.count >= 2).map(s => (
                  <div key={s.ts_code} className="flex items-center gap-1">
                    <span className="text-amber-400 font-medium">{s.count}✓</span>
                    <span>{s.stock_name}</span>
                    <span className="text-tertiary-text">{s.ts_code}</span>
                  </div>
                ))}
                {cvResult.cross_stocks.filter(s => s.count >= 2).length === 0 && (
                  <div className="text-tertiary-text">无交叉命中个股</div>
                )}
              </div>
            )}
          </div>
          </div>

          {/* Cache History */}
          {cacheHistory.length > 0 && (
            <div className="flex min-h-0 flex-1 flex-col border-t border-divider pt-2">
              <div className="mb-2 shrink-0 text-xs text-secondary-text">历史记录</div>
              <div className="min-h-0 flex-1 space-y-1 overflow-y-auto">
                {cacheHistory.map((item) => {
                  const factorNames = Object.entries(item.factor_weights)
                    .map(([fn, w]) => `${FACTOR_LABELS[fn] || fn}(${w})`)
                    .join('+') || '默认因子';
                  const dateStr = cacheItemTime(item) ? cacheItemTime(item).slice(5, 16).replace('T', ' ') : '';
                  return (
                    <div key={item.id} className="mb-2 flex items-center gap-1 group">
                      <AntTooltip
                        title={(
                          <pre className="m-0 whitespace-pre-wrap text-[11px] leading-relaxed">
                            {formatCacheHistoryTooltip(item)}
                          </pre>
                        )}
                        placement="right"
                        mouseEnterDelay={0.3}
                      >
                        <button
                          type="button"
                          className={`flex-1 cursor-pointer text-left px-2 py-1.5 rounded text-xs border transition-colors truncate ${
                            item.id === activeCacheId
                              ? 'border-blue-500 bg-blue-500/15 ring-1 ring-blue-500/40'
                              : 'border-divider hover:border-blue-500/50 hover:bg-blue-500/10'
                          }`}
                          onClick={() => { void handleLoadFromCache(item.id, item); }}
                        >
                          <div className="truncate">{factorNames}</div>
                          <div className="text-tertiary-text">
                            {item.top_n}选 · {item.hold_days?.join('/')}日 · {dateStr}
                          </div>
                        </button>
                      </AntTooltip>
                      <button
                        type="button"
                        className="cursor-pointer p-1 rounded text-tertiary-text hover:text-red-400 hover:bg-red-500/10 opacity-0 group-hover:opacity-100 transition-opacity"
                        onClick={(e) => { e.stopPropagation(); handleDeleteCache(item.id); }}
                      >
                        <Trash2 className="h-3 w-3" />
                      </button>
                    </div>
                  );
                })}
              </div>
            </div>
          )}
        </div>

        {/* Right Panel */}
        <div ref={rightPanelRef} className="flex-1 space-y-4 min-w-0">
          {!result ? (
            <Card>
              <EmptyState
                icon={<Activity className="w-10 h-10" />}
                title="选择因子开始回测"
                description="在左侧选择一个或多个因子，配置参数后点击开始回测"
              />
            </Card>
          ) : (
            <>
              {/* Summary Stats */}
              <div className="flex items-center gap-2 mb-2">
                <span className="text-sm text-secondary-text">持有期:</span>
                {holdDays.map((hd) => (
                  <button
                    key={hd}
                    type="button"
                    className={`cursor-pointer px-2 py-0.5 text-xs rounded ${
                      summaryPeriod === String(hd)
                        ? 'bg-blue-500/20 text-blue-400'
                        : 'text-secondary-text hover:text-primary-text'
                    }`}
                    onClick={() => setSummaryPeriod(String(hd))}
                  >
                    {hd}日
                  </button>
                ))}
              </div>

              {currentStats && (
                <div className="grid grid-cols-2 md:grid-cols-4 lg:grid-cols-6 gap-3">
                  <StatCard label="总收益" value={pct(currentStats.total_return)} tone={currentStats.total_return >= 0 ? 'success' : 'danger'} />
                  <StatCard label="年化收益" value={pct(currentStats.annual_return)} tone={currentStats.annual_return >= 0 ? 'success' : 'danger'} />
                  <StatCard label="Sharpe" value={currentStats.sharpe?.toFixed(2) || '--'} />
                  <StatCard label="最大回撤" value={pct(currentStats.max_drawdown)} tone="danger" />
                  <StatCard label="胜率" value={pct(currentStats.win_rate)} tone={currentStats.win_rate >= 0.5 ? 'success' : 'warning'} />
                  <StatCard label="交易次数" value={String(currentStats.trade_count || 0)} />
                </div>
              )}

              {/* Capital Curve */}
              <Card title="资金曲线">
                {currentStats && (
                  <div className="mb-3 flex flex-wrap gap-x-4 gap-y-1">
                    <span className="text-xs text-secondary-text">
                      总收益:
                      <span className={currentStats.total_return >= 0 ? 'text-red-400' : 'text-emerald-400'}>
                        {pct(currentStats.total_return)}
                      </span>
                    </span>
                    <span className="text-xs text-secondary-text">胜率: {pct(currentStats.win_rate)}</span>
                    <span className="text-xs text-secondary-text">
                      最大回撤: {pct(currentStats.max_drawdown)}
                      {currentStats.mddStart && currentStats.mddEnd ? (
                        <span className="text-tertiary-text ml-1">
                          ({currentStats.mddStart.slice(4, 6)}-{currentStats.mddStart.slice(6, 8)} ~{' '}
                          {currentStats.mddEnd.slice(4, 6)}-{currentStats.mddEnd.slice(6, 8)})
                        </span>
                      ) : null}
                    </span>
                    <span className="text-xs text-secondary-text">Sharpe: {currentStats.sharpe?.toFixed(2) || '--'}</span>
                    <span className="text-xs text-secondary-text">持仓中: {currentStats.openCount}</span>
                    <span className="text-xs text-secondary-text">跳过: {currentStats.canceledCount}</span>
                    <label className="text-xs text-secondary-text flex items-center gap-1 cursor-pointer select-none">
                      <input
                        type="checkbox"
                        checked={showMa20Turns}
                        onChange={(e) => setShowMa20Turns(e.target.checked)}
                        className="accent-amber-500"
                      />
                      顶点收益率
                    </label>
                  </div>
                )}
                {chartData.length > 0 ? (
                  <>
                  <ResponsiveContainer width="100%" height={300}>
                    <LineChart
                      data={visibleChartData}
                      syncId="capital-vix-sync"
                      syncMethod="value"
                    >
                      <CartesianGrid strokeDasharray="3 3" stroke="#2a2a3e" />
                      <XAxis
                        dataKey="date"
                        tick={{ fontSize: 11, fill: '#888' }}
                        tickFormatter={(v: string) => v.slice(5)}
                      />
                      <YAxis
                        tick={{ fontSize: 11, fill: '#888' }}
                        tickFormatter={(v: number) => fmtSignedPct(v)}
                      />
                      <Tooltip
                        content={(
                          <CapitalCurveTooltip
                            mode="return"
                            latestByKey={chartLatestMeta.latestByKey}
                            latestDate={chartLatestMeta.latestDate}
                            baseByKey={chartLatestMeta.baseByKey}
                          />
                        )}
                      />
                      <ReferenceLine y={0} stroke="#555" strokeDasharray="2 2" />
                      {/* 风控右轴阈值参考线（与「风控趋势与均线系统」同款配色）：低风险 20 绿 / 机会 30 黄 / 警戒 70 粉 / 高风险 80 红 */}
                      {(riskRawMap.size > 0 || riskMa20Map.size > 0) && (
                        <>
                          <ReferenceLine
                            yAxisId="risk-right"
                            y={20}
                            stroke="#22c55e"
                            strokeDasharray="4 3"
                            strokeOpacity={0.7}
                            label={{ value: '低风险 20', position: 'insideLeft', fill: '#4ade80', fontSize: 10 }}
                          />
                          <ReferenceLine
                            yAxisId="risk-right"
                            y={30}
                            stroke="#eab308"
                            strokeDasharray="4 3"
                            strokeOpacity={0.7}
                            label={{ value: '机会 30', position: 'insideLeft', fill: '#facc15', fontSize: 10 }}
                          />
                          <ReferenceLine
                            yAxisId="risk-right"
                            y={70}
                            stroke="#fb7185"
                            strokeDasharray="4 3"
                            strokeOpacity={0.6}
                            label={{ value: '警戒 70', position: 'insideLeft', fill: '#fda4af', fontSize: 10 }}
                          />
                          <ReferenceLine
                            yAxisId="risk-right"
                            y={80}
                            stroke="#ef4444"
                            strokeDasharray="4 3"
                            strokeOpacity={0.7}
                            label={{ value: '高风险 80', position: 'insideLeft', fill: '#f87171', fontSize: 10 }}
                          />
                        </>
                      )}
                      {mddArea && (
                        <ReferenceArea
                          x1={mddArea.x1}
                          x2={mddArea.x2}
                          fill="#ef4444"
                          fillOpacity={0.15}
                          stroke="none"
                        />
                      )}
                      <Legend
                        wrapperStyle={{ cursor: 'pointer' }}
                        formatter={(v) => {
                          const key = String(v);
                          if (key === '风控MA20' || key === '风控原值') return key;
                          return `${key.replace('hd', '')}日持有`;
                        }}
                        onClick={(e) => {
                          setHiddenLines((prev) => {
                            const next = new Set(prev);
                            const dk = String(e.dataKey);
                            if (next.has(dk)) next.delete(dk); else next.add(dk);
                            return next;
                          });
                        }}
                      />
                      {holdDays.map((hd, i) => (
                        <Line
                          key={hd}
                          type="monotone"
                          dataKey={`hd${hd}`}
                          stroke={CAPITAL_COLORS[i % CAPITAL_COLORS.length]}
                          dot={false}
                          strokeWidth={1.5}
                          isAnimationActive={false}
                          hide={hiddenLines.has(`hd${hd}`)}
                        />
                      ))}
                      <YAxis
                        yAxisId="risk-right"
                        orientation="right"
                        domain={[0, 100]}
                        ticks={[0, 20, 40, 60, 80, 100]}
                        tick={{ fontSize: 11, fill: '#f59e0b' }}
                        tickFormatter={(v: number) => v.toFixed(0)}
                        width={38}
                      />
                      {riskRawMap.size > 0 && (
                        <Line
                          type="monotone"
                          yAxisId="risk-right"
                          dataKey="riskRaw"
                          name="风控原值"
                          stroke={RISK_RAW_COLOR}
                          strokeWidth={1}
                          dot={false}
                          isAnimationActive={false}
                          connectNulls
                          hide={hiddenLines.has('riskRaw')}
                        />
                      )}
                      {riskMa20Map.size > 0 && (
                        <Line
                          type="monotone"
                          yAxisId="risk-right"
                          dataKey="riskMa20"
                          name="风控MA20"
                          stroke={RISK_MA20_COLOR}
                          strokeWidth={1.2}
                          dot={false}
                          isAnimationActive={false}
                          connectNulls
                          hide={hiddenLines.has('riskMa20')}
                        />
                      )}
                      {/* 顶点收益率标注：ReferenceDot 只渲染拐点（不用 Line 的函数 dot，避免每点一个 DotItem 的渲染风暴） */}
                      {!hiddenLines.has('riskRaw') && rawTurnAnns.map((a) => (
                        <ReferenceDot
                          key={`raw-${a.date}`}
                          x={a.date}
                          y={a.y}
                          yAxisId="risk-right"
                          shape={<TurnMarkerDot isPeak={a.isPeak} ret={a.ret} diff={a.diff} dotColor={RISK_RAW_COLOR} />}
                        />
                      ))}
                      {!hiddenLines.has('riskMa20') && ma20TurnAnns.map((a) => (
                        <ReferenceDot
                          key={`ma20-${a.date}`}
                          x={a.date}
                          y={a.y}
                          yAxisId="risk-right"
                          shape={<TurnMarkerDot isPeak={a.isPeak} ret={a.ret} diff={a.diff} dotColor={RISK_MA20_COLOR} />}
                        />
                      ))}
                    </LineChart>
                  </ResponsiveContainer>
                  {/* 独立时间刷选条：不设 syncId，避免 recharts v3 的 BRUSH_SYNC_EVENT 把索引
                      同步给 VIX 图后二次裁空；两主图通过 syncId + syncMethod="value" 按日期联动 tooltip */}
                  <ResponsiveContainer width="100%" height={28}>
                    <LineChart key={`brush-${brushEpoch}`} data={chartData} margin={{ top: 0, right: 0, bottom: 0, left: 0 }}>
                      {holdDays.map((hd, i) => (
                        <Line
                          key={hd}
                          type="monotone"
                          dataKey={`hd${hd}`}
                          stroke={CAPITAL_COLORS[i % CAPITAL_COLORS.length]}
                          dot={false}
                          strokeWidth={1}
                          isAnimationActive={false}
                          hide={hiddenLines.has(`hd${hd}`)}
                        />
                      ))}
                      <Brush
                        dataKey="date"
                        height={26}
                        stroke="#444"
                        fill="#1a1a2e"
                        alwaysShowText
                        startIndex={brushPropsReady ? brushClampedRange?.startIndex : undefined}
                        endIndex={brushPropsReady ? brushClampedRange?.endIndex : undefined}
                        onChange={handleBrushChange}
                      />
                    </LineChart>
                  </ResponsiveContainer>
                  </>
                ) : (
                  <div className="text-secondary-text text-sm py-8 text-center">无数据</div>
                )}
                {result.factors && result.factors.length > 0 && (
                  <div className="mt-3 flex flex-wrap gap-1.5">
                    <span className="text-xs text-secondary-text mr-1">因子:</span>
                    {result.factors.map((f) => {
                      const name = String((f as Record<string, unknown>).name || '');
                      const weight = Number((f as Record<string, unknown>).weight || 0);
                      return (
                        <span key={name} className="inline-flex items-center gap-1 rounded bg-[hsl(var(--muted))] px-1.5 py-0.5 text-xs text-secondary-text">
                          {FACTOR_LABELS[name] || name}
                          <span className="text-[hsl(var(--primary))]">{weight.toFixed(1)}</span>
                        </span>
                      );
                    })}
                  </div>
                )}
              </Card>

              {/* 美股恐慌曲线（VIX，独立模块，与资金曲线时间刷选联动） */}
              {visibleVixData.length > 0 && (
                <Card title="美股恐慌曲线 (VIX)">
                  <ResponsiveContainer width="100%" height={180}>
                    {/* 与资金曲线共享 syncId + syncMethod="value" 做同日期 tooltip 联动；
                        时间窗口联动由 brushRange → visibleVixData 过滤实现，Brush 已独立且不带 syncId */}
                    <LineChart
                      data={visibleVixData}
                      syncId="capital-vix-sync"
                      syncMethod="value"
                    >
                      <CartesianGrid strokeDasharray="3 3" stroke="#2a2a3e" />
                      <XAxis
                        dataKey="date"
                        tick={{ fontSize: 11, fill: '#888' }}
                        tickFormatter={(v: string) => v.slice(5)}
                      />
                      <YAxis
                        width={36}
                        tick={{ fontSize: 11, fill: '#888' }}
                        domain={vixDomain}
                      />
                      {/* 右侧刻度轴：20/30/40 恐慌分界，与左侧同 domain 保证对齐；加宽让曲线整体左移给文字留位 */}
                      <YAxis
                        yAxisId="vix-right"
                        orientation="right"
                        width={48}
                        domain={vixDomain}
                        ticks={[20, 30, 40]}
                        tick={<VixRightTick />}
                        axisLine={false}
                        tickLine={false}
                      />
                      <Tooltip
                        cursor={{ stroke: '#3b3b52' }}
                        content={({ active, payload, label }: {
                          active?: boolean;
                          payload?: ReadonlyArray<{ value?: unknown; payload?: { date?: unknown } }>;
                          label?: unknown;
                        }) => {
                          if (!active || !payload?.length) return null;
                          const v = payload[0]?.value;
                          const date = payload[0]?.payload?.date as string | undefined;
                          const m = date ? vixMarkers.get(date) : undefined;
                          return (
                            <div
                              style={{
                                background: '#1a1a2e',
                                border: '1px solid #2a2a3e',
                                borderRadius: 4,
                                fontSize: 12,
                                padding: '8px 10px',
                              }}
                            >
                              <div style={{ color: '#ccc' }}>{String(label ?? '')}</div>
                              <div style={{ color: '#fbbf24', marginTop: 2 }}>
                                VIX: {v != null ? Number(v).toFixed(2) : '--'}
                              </div>
                              {m?.evt.length ? (
                                <div style={{ marginTop: 2, maxWidth: 380, whiteSpace: 'normal', lineHeight: 1.5 }}>
                                  <div style={{ color: '#ef4444' }}>
                                    {m.evt.map((s, i) => (
                                      <div key={i}>⚠ {s}</div>
                                    ))}
                                  </div>
                                  {m.desc.map((d, i) => (
                                    <div key={i} style={{ color: '#94a3b8', fontSize: 11, marginTop: i === 0 ? 2 : 4 }}>
                                      {d}
                                    </div>
                                  ))}
                                </div>
                              ) : null}
                            </div>
                          );
                        }}
                      />
                      {/* 恐慌程度分界参考线：20 = 担忧 / 30 = 恐慌 / 40 = 极度恐慌（数值见右侧刻度） */}
                      <ReferenceLine
                        y={20}
                        stroke="#facc15"
                        strokeDasharray="4 4"
                        label={{ value: '担忧 20', position: 'right', fill: '#facc15', fontSize: 11 }}
                      />
                      <ReferenceLine
                        y={30}
                        stroke="#f87171"
                        strokeDasharray="4 4"
                        label={{ value: '恐慌 30', position: 'right', fill: '#f87171', fontSize: 11 }}
                      />
                      <ReferenceLine
                        y={40}
                        stroke="#dc2626"
                        strokeDasharray="4 4"
                        strokeWidth={1.5}
                        label={{ value: '极度恐慌 40', position: 'right', fill: '#dc2626', fontSize: 11 }}
                      />
                      {/* 当前区间历史点位 3% 分位线 */}
                      {vixPct3 != null && (
                        <ReferenceLine
                          y={vixPct3}
                          stroke="#22d3ee"
                          strokeDasharray="2 4"
                          label={{
                            value: `3% ${vixPct3.toFixed(2)}`,
                            position: 'right',
                            fill: '#22d3ee',
                            fontSize: 11,
                          }}
                        />
                      )}
                      {/* 恐慌标记点：单日大涨/突破阈值/历史事件（自动检测 + 手工事件表）；
                          最新日期点直接标注当前 VIX 数值，无需悬停即可读取。
                          用 ReferenceDot 只为事件点/最新点渲染（避免 Line 函数 dot 每点一个 DotItem 的渲染风暴） */}
                      <Line
                        type="monotone"
                        dataKey="close"
                        stroke="#fbbf24"
                        strokeWidth={1.2}
                        dot={false}
                        isAnimationActive={false}
                      />
                      {vixDotMarkers.map((m) => (
                        <ReferenceDot
                          key={`vix-${m.date}`}
                          x={m.date}
                          y={m.close}
                          shape={<VixMarkerDot isLast={m.isLast} crisis={m.crisis} label={m.label} />}
                        />
                      ))}
                    </LineChart>
                  </ResponsiveContainer>
                  <p className="text-secondary-text mt-1 text-xs">
                    VIX 为标普 500 期权隐含波动率指数，上升 = 美股恐慌升温，通常对应 A 股风险偏好收缩
                  </p>
                  <p className="text-secondary-text mt-1 text-xs">
                    20—30：市场担忧上升，波动预期增强。高于30：市场出现明显恐慌。高于40：通常意味着重大危机级别，市场处于极度恐慌状态。
                  </p>
                  <p className="mt-1 text-xs">
                    <span className="inline-block h-2 w-2 rounded-full bg-red-500 align-middle" />{' '}
                    <span className="text-secondary-text">
                      恐慌标记：悬停查看事件——单日涨幅 ≥15%、首次突破 30/40 自动标记，叠加历史恐慌事件名（新冠崩盘、日元套息平仓等）
                    </span>
                  </p>
                </Card>
              )}


              {/* Rank IC（已隐藏） */}
              {/*
              {icData && icData.length > 0 && (
                <Card title="Rank IC (因子有效性)">
                  <ResponsiveContainer width="100%" height={200}>
                    <BarChart data={icData} layout="vertical">
                      <CartesianGrid strokeDasharray="3 3" stroke="#2a2a3e" />
                      <XAxis type="number" tick={{ fontSize: 11, fill: '#888' }} />
                      <YAxis
                        type="category"
                        dataKey="label"
                        width={100}
                        tick={{ fontSize: 11, fill: '#888' }}
                      />
                      <Tooltip
                        contentStyle={{ backgroundColor: '#000', border: '1px solid #333' }}
                        labelStyle={{ color: '#fff' }}
                        itemStyle={{ color: '#fff' }}
                        formatter={(v) => Number(v).toFixed(4)}
                      />
                      <Bar dataKey="ic" fill="#3b82f6" radius={[0, 4, 4, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </Card>
              )}
              */}

              {/* Trade Records */}
              {displayTrades.length > 0 && (
                <Card>
                  <div className="mb-3 flex items-center justify-between gap-3">
                    <div>
                      <h3 className="text-lg font-semibold text-foreground">
                        交易记录 ({summaryPeriod}日持有)
                      </h3>
                      <p className="mt-1 text-xs text-secondary-text">
                        买入价/卖出价为不复权价；盈亏、收益率、买卖金额按后复权价计算（除权除息日价格连续，含分红送转）
                      </p>
                    </div>
                    <button
                      type="button"
                      className="inline-flex shrink-0 cursor-pointer items-center gap-1 rounded-lg border px-2 py-1 text-xs text-secondary-text hover:text-foreground transition-colors"
                      onClick={() => {
                        const header = '发现日,股票代码,股票名称,买入日,买入价(不复权),后复权买入价,股数,买入额(复权),卖出日,卖出价(不复权),后复权卖出价,卖出额(复权),收益率(复权),盈亏,状态';
                        const rows = displayTrades.map((t) => {
                          const amount = Math.round(t.allocated || 0);
                          const sellAmount = Math.round((t.allocated || 0) + (t.pnl || 0));
                          const statusMap: Record<string, string> = { closed: '已平', extended: '延期', canceled: '取消', open: '持仓', pending: '待执行', locked: '锁仓' };
                          return `${t.trade_date},${t.stock_code},"${t.stock_name}",${t.buy_date},${t.buy_price},${t.buy_price_adj ?? t.buy_price},${t.shares || 0},${amount},${t.sell_date},${t.sell_price},${t.sell_price_adj ?? t.sell_price},${sellAmount},${t.return_pct},${t.pnl},${statusMap[t.status] || t.status}`;
                        }).join('\n');
                        const blob = new Blob(['﻿' + header + '\n' + rows], { type: 'text/csv;charset=utf-8;' });
                        const url = URL.createObjectURL(blob);
                        const a = document.createElement('a');
                        a.href = url;
                        a.download = `快测交易记录_${summaryPeriod}日_${result?.date_range?.start || ''}_${result?.date_range?.end || ''}.csv`;
                        a.click();
                        URL.revokeObjectURL(url);
                      }}
                    >
                      <Download className="h-3.5 w-3.5" />导出 Excel
                    </button>
                  </div>
                  <div ref={tradesTableRef}>
                    <Table
                      dataSource={displayTrades}
                      columns={tradeColumns}
                      rowKey={(r) => `${r.trade_date}_${r.stock_code}_${r.hold_days}`}
                      size="small"
                      scroll={{ y: 640 }}
                      pagination={{
                        current: tradePage,
                        pageSize: tradePageSize,
                        showSizeChanger: true,
                        showTotal: (t) => `共 ${t} 条`,
                        onChange: (p, ps) => { setTradePage(p); setTradePageSize(ps); },
                      }}
                      expandable={{
                        expandedRowKeys: expandedKey ? [expandedKey] : [],
                        onExpand: (expanded, record) => setExpandedKey(expanded ? `${record.trade_date}_${record.stock_code}_${record.hold_days}` : ''),
                        expandedRowRender: record => <TdKLinePanel stockCode={record.stock_code} stockName={record.stock_name} />,
                      }}
                    />
                  </div>
                  {rankSlotContribution.length > 0 && (
                    <div className="mt-6 border-t border-divider pt-4">
                      <h4 className="mb-1 text-sm font-semibold text-foreground">
                        选股顺位收益贡献（Top1 ~ Top{effectiveTopN}）
                      </h4>
                      <p className="mb-3 text-xs text-secondary-text">
                        按发现日因子综合分顺位汇总已平仓/延期交易；递补买入（非 TopN 内）不计入顺位表
                      </p>
                      <Table
                        dataSource={rankSlotContribution}
                        columns={rankSlotColumns}
                        rowKey="slot"
                        size="small"
                        pagination={false}
                      />
                    </div>
                  )}
                  {topContributionStocks.length > 0 && (
                    <div className={`${rankSlotContribution.length > 0 ? 'mt-4 border-t border-divider pt-4' : 'mt-6 border-t border-divider pt-4'}`}>
                      <h4 className="mb-1 text-sm font-semibold text-foreground">
                        收益贡献 Top5 个股
                      </h4>
                      <p className="mb-3 text-xs text-secondary-text">
                        按已平仓/延期交易累计盈亏排序；贡献占比 = 该股盈亏 ÷ 全部已平仓盈亏之和
                      </p>
                      <Table
                        dataSource={topContributionStocks}
                        columns={contributionColumns}
                        rowKey="stock_code"
                        size="small"
                        pagination={false}
                      />
                    </div>
                  )}
                </Card>
              )}
            </>
          )}
        </div>
      </div>
    </AppPage>
  );
};

export default SimpleFactorBacktestPage;