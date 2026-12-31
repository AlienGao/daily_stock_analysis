import type React from 'react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { DatePicker, Input, Modal, Segmented, Select, Slider, Table } from 'antd';
import dayjs from 'dayjs';
import { useNavigate } from 'react-router-dom';
import type { ColumnsType } from 'antd/es/table';
import { Brush, Legend, Line, LineChart, ReferenceDot, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { Landmark, Loader2, RefreshCw, Search } from 'lucide-react';
import {
  AppPage,
  Button,
  Card,
  EmptyState,
  IndicatorSignalIcons,
  INDICATOR_COLUMN_TITLE,
  TECH_SCORE_TOOLTIP,
  TechnicalScoreBadge,
  TechnicalScorePartsInline,
  TechnicalScorePartsTags,
} from '../components/common';
import { CandlestickMiniChart } from '../components/charts/CandlestickMiniChart';
import OpportunityRiskPanel from '../components/charts/OpportunityRiskPanel';
import MarketRiskCurve from '../components/charts/MarketRiskCurve';
import SwQuadrantPanel from '../components/charts/SwQuadrantPanel';
import FundFlowBoard from '../components/charts/FundFlowBoard';
import DailyFlowStack from '../components/charts/DailyFlowStack';
import WideBaseFlowChart from '../components/charts/WideBaseFlowChart';
import NavDevScatterChart from '../components/charts/NavDevScatterChart';
import FundNavTrendChart from '../components/charts/FundNavTrendChart';
import type { DrawLine, MiniExtraLine } from '../components/charts/CandlestickMiniChart';
import {
  fetchAshareMvKline,
  fetchEtfMargin,
  fetchEtfMarginTrend,
  fetchFundPortfolioDetail,
  fetchIndustryMargin,
  fetchIndustryMarginStocks,
  fetchIndustryMarginTrend,
  fetchIndustryTrend,
  fetchIndustryKdj,
  fetchIndustryKdjAll,
  fetchIndexPeBasic,
  fetchIndexPeDj,
  fetchIndexClose,
  fetchMarginMktRatio,
  fetchNavOverview,
  fetchNavDeviationScatter,
  fetchPortfolioIndustry,
  fetchPortfolioTop,
  fetchRiskAnnouncements,
  fetchStockKdjScore,
  fetchStockKdjScoresLatest,
  fetchStockKdjRecommend,
  fetchStyleRatio,
  type PublicFundEtfMarginTrendResponse,
  type PublicFundIndustryItem,
  type PublicFundIndustryMarginResponse,
  type PublicFundIndustryMarginTrendResponse,
  type PublicFundIndustryResponse,
  type PublicFundIndustryStocksMarginResponse,
  type PublicFundIndustryTrendPoint,
  type IndustryKdjResponse,
  type IndustryKdjAllResponse,
  type StockKdjResponse,
  type StockKdjLatestResponse,
  type StockKdjRecommendItem,
  type StockKdjRecommendResponse,
  type PublicFundEtfMarginItem,
  type PublicFundEtfMarginResponse,
  type PublicFundNavItem,
  type PublicFundNavResponse,
  type PublicFundNavDevScatterResponse,
  type PublicFundNavDevScatterPoint,
  type PublicFundPortfolioDetailResponse,
  type PublicFundPortfolioStockItem,
  type PublicFundPortfolioTopItem,
  type PublicFundPortfolioTopResponse,
  type RiskAnnouncementResponse,
  type PublicFundStyleRatioResponse,
  type MarginMktRatioPoint,
  type IndexPeBasicItem,
  type IndexPeDjItem,
} from '../api/publicFund';
import { matchesPinyinKeyword as matchKw } from '../utils/pinyinSearch';
import { prioritizeRiskAnnouncements } from '../utils/riskAnnouncements';
import {
  filterHkStockItems,
  sortHkStockItems,
  type HkStockSortField,
  type HkStockSortOrder,
} from '../utils/hkStockList';
import { resolveStockSearchMarket } from '../utils/stockMarketSearch';
import { isAbortedRequest, useRequestGuard } from '../hooks/useRequestGuard';
import {
  hkStockApi,
  type HkStockListItem,
  type HkStockListResponse,
} from '../api/hkMonitor';

const fmtYi = (yuan: number | null | undefined) => {
  if (yuan == null || Number.isNaN(yuan)) return '--';
  const yi = yuan / 100000000; // 元 → 亿元
  return `${yi.toLocaleString('zh-CN', { minimumFractionDigits: 1, maximumFractionDigits: 1 })}`;
};

const fmtNav = (v: number | null | undefined) => {
  if (v == null || Number.isNaN(v)) return '--';
  return v.toFixed(4);
};

const fmtPct = (v?: number | null, digits = 2) => {
  if (v == null || Number.isNaN(v)) return '--';
  return `${v.toFixed(digits)}%`;
};

// 环比变化：红涨绿跌（无上期数据显示 --）
const ChangeText: React.FC<{ value?: number | null; unit?: '%' | 'pp' | 'count' }> = ({
  value,
  unit = '%',
}) => {
  if (value == null || Number.isNaN(value)) return <span className="text-xs text-tertiary-text">--</span>;
  const color = value > 0 ? 'text-red-400' : value < 0 ? 'text-green-400' : 'text-secondary-text';
  const sign = value > 0 ? '+' : '';
  const text = unit === 'count' ? `${sign}${value}` : `${sign}${value.toFixed(2)}${unit === 'pp' ? 'pp' : '%'}`;
  return <span className={`font-mono text-sm ${color}`}>{text}</span>;
};

// 红涨绿跌单元格背景（颜色深浅随涨跌幅度加深；scale 为满色阶的涨跌 % 基准）
const marginCellBg = (chg?: number | null, scale = 10): string | undefined => {
  if (chg == null || Number.isNaN(chg) || chg === 0) return undefined;
  const alpha = Math.min(0.12 + (Math.abs(chg) / scale) * 0.45, 0.55);
  return chg > 0
    ? `rgba(239, 68, 68, ${alpha.toFixed(3)})`
    : `rgba(16, 185, 129, ${alpha.toFixed(3)})`;
};

// ── 个股 Top 100 视图 ──────────────────────────────────────────

// 融资余额数据日（YYYYMMDD）→ 列头小字标注（MM-DD）
const marginDateLabel = (marginDate?: string | null) => {
  const s = String(marginDate || '');
  return s.length >= 8 ? `${s.slice(4, 6)}-${s.slice(6, 8)}` : '';
};

// 实时行情快照时间（后端返回的 updated_at 可能是 ISO 或 "YYYY-MM-DD HH:MM:SS"）
const scoreSnapshotTime = (raw?: string | null): string | null => {
  if (!raw) return null;
  const m = /[ T](\d{2}):(\d{2})/.exec(raw);
  return m ? `${m[1]}:${m[2]}` : null;
};

// ── 个股技术评分卡片（机会/趋势确认/过热三分项） ──

const STOCK_KDJ_CACHE_TTL = 5 * 60_000;
const stockKdjCache = new Map<string, { resp: StockKdjResponse; ts: number }>();

const StockKdjScoreCard: React.FC<{ code: string; name?: string | null }> = ({ code, name }) => {
  const [data, setData] = useState<StockKdjResponse | null>(() => stockKdjCache.get(code)?.resp ?? null);
  const [error, setError] = useState<string | null>(null);
  const [range, setRange] = useState<'1m' | '3m' | '1y' | '3y'>('1y');
  const rangeN = range === '1m' ? 22 : range === '3m' ? 60 : range === '1y' ? 250 : 750;

  useEffect(() => {
    const hit = stockKdjCache.get(code);
    const cacheTtl = hit?.resp.is_intraday ? 60_000 : STOCK_KDJ_CACHE_TTL;
    if (hit && Date.now() - hit.ts < cacheTtl) return;
    let alive = true;
    fetchStockKdjScore(code, 750, true)
      .then((resp) => {
        if (!alive) return;
        stockKdjCache.set(code, { resp, ts: Date.now() });
        setError(null);
        setData(resp);
      })
      .catch((err) => {
        if (alive) setError(err instanceof Error ? err.message : '加载失败');
      });
    return () => {
      alive = false;
    };
  }, [code]);

  // 盘中临时评分在评分卡展开期间持续刷新；日线完整入库后响应 is_intraday=false，自动停止
  useEffect(() => {
    if (!data?.is_intraday) return;
    let alive = true;
    const timer = window.setInterval(() => {
      if (document.visibilityState !== 'visible') return;
      fetchStockKdjScore(code, 750, true)
        .then((resp) => {
          if (!alive) return;
          stockKdjCache.set(code, { resp, ts: Date.now() });
          setError(null);
          setData(resp);
        })
        .catch(() => {
          // 保留上一快照，避免临时刷新失败把已展示的评分卡清空
        });
    }, 60_000);
    return () => {
      alive = false;
      window.clearInterval(timer);
    };
  }, [code, data?.is_intraday]);

  if (error) return <div className="px-1 py-2 text-xs text-secondary-text">个股技术评分加载失败：{error}</div>;
  if (!data) {
    return (
      <div className="flex items-center px-1 py-2 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        个股技术评分加载中…
      </div>
    );
  }

  const last = data.points[data.points.length - 1];
  const scoreColor = data.score >= 70 ? '#22c55e' : data.score >= 50 ? '#eab308' : data.score >= 30 ? '#f97316' : '#ef4444';
  const intradayLabel = data.is_intraday
    ? ` 盘中临时${data.as_of ? ` · 快照 ${scoreSnapshotTime(data.as_of) ?? data.as_of}` : ''}`
    : '';
  const visible = data.points.slice(-rangeN);
  const chartData = visible.map((p) => ({
    date: p.date.slice(2),
    收盘: p.close,
    评分: p.score,
    趋势确认: p.trend_score,
    机会: p.opportunity_score,
    过热: p.overheat_score,
    风险分位: p.risk_pct,
    机会分位: p.opp_pct,
    K: p.k,
    D: p.d,
    bias20: p.bias20,
    dist_high60: p.dist_high60,
    dist_low60: p.dist_low60,
    up_streak: p.up_streak,
    down_streak: p.down_streak,
  }));

  return (
    <div className="rounded-lg border border-tertiary-text/20 px-3 py-2">
      <div className="mb-1 flex flex-wrap items-center justify-between gap-2">
        <span className="text-xs font-medium text-foreground" title={TECH_SCORE_TOOLTIP}>
          个股技术评分 v2{name ? ` · ${name}` : ''}（机会 80% + 趋势确认 20% − 过热扣分）
          {data.is_intraday && (
            <span
              className="ml-2 rounded border border-amber-400/30 bg-amber-400/10 px-1.5 py-0.5 text-[10px] font-normal text-amber-300"
              title={`按实时行情临时计算${data.as_of ? `（快照 ${data.as_of}）` : ''}，收盘后切换为正式日线`}
            >
              盘中临时
            </span>
          )}
        </span>
        <div className="flex items-center gap-3 text-xs">
          <span>
            <span className="text-tertiary-text">市场状态 </span>
            <span className="font-medium text-foreground">{data.market_state}</span>
          </span>
          <span>
            <span className="text-tertiary-text">操作评级 </span>
            <span className="font-medium" style={{ color: '#eab308' }}>{data.rating}</span>
          </span>
          <div className="flex overflow-hidden rounded-md border border-white/10">
            {([['1m', '1月'], ['3m', '3月'], ['1y', '1年'], ['3y', '3年']] as const).map(([k, label]) => (
              <button
                key={k}
                onClick={() => setRange(k)}
                className="px-2 py-0.5 text-[11px]"
                style={{
                  color: range === k ? '#e2e8f0' : '#94a3b8',
                  background: range === k ? 'rgba(255,255,255,0.12)' : 'transparent',
                }}
              >
                {label}
              </button>
            ))}
          </div>
          <span
            className="rounded-md px-2 py-0.5 font-mono text-sm font-bold"
            style={{ color: scoreColor, background: 'rgba(255,255,255,0.06)' }}
          >
            {data.score}<span className="text-[10px] font-normal text-tertiary-text"> /100</span>
          </span>
        </div>
      </div>
      <TechnicalScorePartsInline
        parts={{
          trend_score: data.trend_score ?? last?.trend_score,
          opportunity_score: data.opportunity_score ?? last?.opportunity_score,
          overheat_score: data.overheat_score ?? last?.overheat_score,
        }}
        className="mb-1"
      />
      <ResponsiveContainer width="100%" height={150}>
        <LineChart data={chartData} margin={{ top: 4, right: 8, bottom: 0, left: 0 }}>
          <XAxis dataKey="date" tick={{ fontSize: 10 }} interval="preserveStartEnd" minTickGap={40} />
          <YAxis yAxisId="price" width={44} tick={{ fontSize: 10 }} domain={['auto', 'auto']} tickFormatter={(v: number) => (v >= 100 ? v.toFixed(0) : v.toFixed(1))} />
          <YAxis yAxisId="pct" orientation="right" width={36} tick={{ fontSize: 10 }} domain={[0, 100]} />
          <Tooltip
            content={({ active, payload, label }) => {
              if (!active || !payload?.length) return null;
              const row = payload[0]?.payload as Record<string, number | undefined>;
              const num = (v?: number, suffix = '', digits = 2) =>
                v == null ? '--' : `${v.toFixed(digits)}${suffix}`;
              return (
                <div style={{ background: 'rgba(15,20,30,0.95)', border: '1px solid rgba(255,255,255,0.15)', borderRadius: 6, fontSize: 12, padding: '8px 10px', color: '#e2e8f0', minWidth: 210 }}>
                  <div style={{ fontWeight: 600, marginBottom: 4 }}>{label}</div>
                  {row['收盘'] != null && (
                    <div>收盘 <span style={{ color: '#38bdf8', fontWeight: 600 }}>{num(row['收盘'])}</span>
                      {row['评分'] != null && <span style={{ color: '#94a3b8', fontSize: 11 }}>{' '}评分 <span style={{ color: '#eab308' }}>{row['评分']}</span></span>}
                    </div>
                  )}
                  <div>风险分位 <span style={{ color: '#ef4444', fontWeight: 600 }}>{num(row['风险分位'], '', 1)}%</span>
                    {' '}机会分位 <span style={{ color: '#22c55e', fontWeight: 600 }}>{num(row['机会分位'], '', 1)}%</span></div>
                  <div>趋势确认 <span style={{ color: '#60a5fa', fontWeight: 600 }}>{row['趋势确认'] ?? '--'}</span>
                    {' '}机会 <span style={{ color: '#22c55e', fontWeight: 600 }}>{row['机会'] ?? '--'}</span>
                    {' '}过热 <span style={{ color: '#f97316', fontWeight: 600 }}>{row['过热'] ?? '--'}</span></div>
                  <div>K/D <span style={{ fontFamily: 'monospace' }}>{num(row.K, '', 1)} / {num(row.D, '', 1)}</span></div>
                  <div>乖离20 <span style={{ fontFamily: 'monospace' }}>{num(row.bias20, '%')}</span>
                    {' '}距60日高点 <span style={{ fontFamily: 'monospace' }}>{num(row.dist_high60, '%')}</span></div>
                  <div>距60日低点 <span style={{ fontFamily: 'monospace' }}>{num(row.dist_low60, '%')}</span>
                    {' '}连涨/连跌 <span style={{ fontFamily: 'monospace' }}>{row.up_streak ?? 0} / {row.down_streak ?? 0}</span></div>
                </div>
              );
            }}
          />
          <Line yAxisId="price" type="monotone" dataKey="收盘" stroke="#38bdf8" strokeOpacity={0.5} strokeWidth={1} dot={false} connectNulls />
          <Line yAxisId="pct" type="monotone" dataKey="风险分位" stroke="#ef4444" strokeOpacity={0.75} strokeWidth={1.1} dot={false} connectNulls />
          <Line yAxisId="pct" type="monotone" dataKey="机会分位" stroke="#22c55e" strokeOpacity={0.75} strokeWidth={1.1} dot={false} connectNulls />
          <ReferenceLine yAxisId="pct" y={70} stroke="#22c55e" strokeDasharray="4 3" strokeOpacity={0.4} />
          <ReferenceLine yAxisId="pct" y={30} stroke="#ef4444" strokeDasharray="4 3" strokeOpacity={0.4} />
        </LineChart>
      </ResponsiveContainer>
      <div className="mt-1 text-[10px] text-tertiary-text">
        最新（{last?.date}{intradayLabel}）：评分 {data.score}（{data.rating}）· 风险分位 {last?.risk_pct?.toFixed(1) ?? '--'}% · 机会分位 {last?.opp_pct?.toFixed(1) ?? '--'}% ·
        {' '}K {last?.k?.toFixed(1) ?? '--'} / D {last?.d?.toFixed(1) ?? '--'} · 乖离20 {last?.bias20?.toFixed(2) ?? '--'}%
        {last?.down_streak ? ` · 连跌 ${last.down_streak} 天` : last?.up_streak ? ` · 连涨 ${last.up_streak} 天` : ''}
        {' '}· 评分 = 机会 {data.opportunity_score ?? '--'} ×80% + 趋势确认 {data.trend_score ?? '--'} ×20% − 过热 {data.overheat_score ?? '--'} ×10%
      </div>
    </div>
  );
};

const hkTradeDateLabel = (raw?: string | null): string => {
  if (!raw) return '--';
  const digits = String(raw).replaceAll('-', '');
  return /^\d{8}$/.test(digits)
    ? `${digits.slice(0, 4)}-${digits.slice(4, 6)}-${digits.slice(6, 8)}`
    : String(raw);
};

const hkScoreColor = (score: number): string => (
  score >= 70 ? '#22c55e' : score >= 50 ? '#eab308' : score >= 30 ? '#f97316' : '#ef4444'
);

const hkRatingColor = (rating?: string | null): string => (
  rating === '积极参与'
    ? '#22c55e'
    : rating === '逢低布局'
      ? '#eab308'
      : rating === '观望'
        ? '#f97316'
        : '#ef4444'
);

type HkStocksTabProps = {
  data: HkStockListResponse | null;
  loading: boolean;
  error: string | null;
  keyword: string;
};

const HkStocksTab: React.FC<HkStocksTabProps> = ({
  data,
  loading,
  error,
  keyword,
}) => {
  const [sort, setSort] = useState<{
    field: HkStockSortField;
    order: HkStockSortOrder;
  }>({ field: 'kdj_score', order: 'desc' });
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(50);

  const filteredItems = useMemo(
    () => filterHkStockItems(data?.items ?? [], keyword),
    [data, keyword],
  );
  const sortedItems = useMemo(
    () => sortHkStockItems(filteredItems, sort.field, sort.order),
    [filteredItems, sort],
  );

  const columns = useMemo<ColumnsType<HkStockListItem>>(() => {
    const sortOrderFor = (field: HkStockSortField) => {
      if (sort.field !== field || !sort.order) return null;
      return sort.order === 'asc' ? 'ascend' as const : 'descend' as const;
    };
    return [
      {
        title: '名称 / 代码',
        dataIndex: 'name',
        key: 'name',
        width: 150,
        render: (v: string | null | undefined, record) => (
          <span className="block min-w-0">
            <span
              className="block max-w-full truncate whitespace-nowrap text-sm font-medium text-foreground"
              title={v || undefined}
            >
              {v || '--'}
            </span>
            <span className="mt-0.5 block font-mono text-[11px] text-tertiary-text">
              HK{record.hk_code}
            </span>
          </span>
        ),
      },
      {
        title: '最新价',
        dataIndex: 'latest_price',
        key: 'latest_price',
        align: 'right',
        width: 90,
        sorter: true,
        sortOrder: sortOrderFor('latest_price'),
        render: (v: number | null | undefined) => (
          <span className="font-mono tabular-nums">
            {v == null || Number.isNaN(v) ? '--' : v.toFixed(3)}
          </span>
        ),
      },
      {
        title: '涨跌幅',
        dataIndex: 'pct_change',
        key: 'pct_change',
        align: 'right',
        width: 90,
        sorter: true,
        sortOrder: sortOrderFor('pct_change'),
        render: (v: number | null | undefined) => {
          if (v == null || Number.isNaN(v)) {
            return <span className="font-mono tabular-nums text-tertiary-text">--</span>;
          }
          const tone = v > 0
            ? 'text-red-400'
            : v < 0
              ? 'text-emerald-400'
              : 'text-secondary-text';
          return (
            <span className={`font-mono tabular-nums ${tone}`}>
              {v > 0 ? '+' : ''}{v.toFixed(2)}%
            </span>
          );
        },
      },
      {
        title: INDICATOR_COLUMN_TITLE,
        key: 'indicator_signals',
        align: 'center',
        width: 100,
        render: (_v, record) => <IndicatorSignalIcons signals={record.indicator_signals} />,
      },
      {
        title: '评分标签',
        key: 'score_parts',
        width: 130,
        render: (_v, record) => (
          <TechnicalScorePartsTags
            parts={{
              trend_score: record.trend_score,
              opportunity_score: record.opportunity_score,
              overheat_score: record.overheat_score,
            }}
          />
        ),
      },
      {
        title: '技术评分',
        dataIndex: 'kdj_score',
        key: 'kdj_score',
        align: 'center',
        width: 100,
        sorter: true,
        sortOrder: sortOrderFor('kdj_score'),
        render: (_v, record) => {
          const v = record.kdj_score;
          if (v == null) return <span className="text-xs text-tertiary-text">--</span>;
          return (
            <TechnicalScoreBadge
              score={v}
              parts={{
                trend_score: record.trend_score,
                opportunity_score: record.opportunity_score,
                overheat_score: record.overheat_score,
              }}
              color={hkScoreColor(v)}
            />
          );
        },
      },
      {
        title: '评级',
        dataIndex: 'kdj_rating',
        key: 'kdj_rating',
        align: 'center',
        width: 90,
        render: (v?: string | null) => {
          if (!v) return <span className="text-xs text-tertiary-text">--</span>;
          return (
            <span className="whitespace-nowrap text-xs font-medium" style={{ color: hkRatingColor(v) }}>
              {v}
            </span>
          );
        },
      },
    ];
  }, [sort]);

  if (error) return <EmptyState title="加载失败" description={error} />;
  if (loading && !data) {
    return (
      <div className="flex items-center justify-center gap-2 py-16 text-sm text-tertiary-text">
        <Loader2 className="h-4 w-4 animate-spin" />
        加载港股通成份…
      </div>
    );
  }
  if (!data) {
    return <EmptyState title="暂无港股通成份数据" description="港股通成份列表尚未就绪" />;
  }
  if (!data.items.length) {
    return <EmptyState title="暂无港股通成份数据" description="当前没有可展示的港股通成份" />;
  }

  return (
    <>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="text-xs text-secondary-text">
          当前港股通成份 <span className="font-medium text-foreground">{data.total.toLocaleString('zh-CN')}</span> 只
          {keyword.trim() ? (
            <> · 匹配 <span className="font-medium text-foreground">{filteredItems.length.toLocaleString('zh-CN')}</span> 只</>
          ) : null}
          {' '}· 最新交易日 <span className="font-mono">{hkTradeDateLabel(data.trade_date)}</span>
          {' '}· KDJ 评分按 hk_stock_daily 最新日线计算
        </div>
        <span className="text-[11px] text-tertiary-text">点击行首箭头展开技术评分</span>
      </div>
      <Table<HkStockListItem>
        rowKey="hk_code"
        columns={columns}
        dataSource={sortedItems}
        size="small"
        loading={loading}
        sticky
        scroll={{ x: 860, y: 'calc(100vh - 360px)' }}
        expandable={{
          expandedRowRender: (record) => (
            <StockKdjScoreCard code={`HK${record.hk_code}`} name={record.name} />
          ),
        }}
        locale={{ emptyText: keyword.trim() ? '没有匹配的港股' : '暂无港股通成份数据' }}
        pagination={{
          current: page,
          pageSize,
          total: sortedItems.length,
          showSizeChanger: true,
          pageSizeOptions: [20, 50, 100, 200],
          showTotal: (t, range) => `第 ${range[0]}-${range[1]} 条，共 ${t.toLocaleString('zh-CN')} 只`,
        }}
        onChange={(pag, _filters, sorter) => {
          const activeSorter = Array.isArray(sorter) ? sorter[0] : sorter;
          const field = activeSorter?.columnKey;
          const order = activeSorter?.order ?? null;
          if (field === 'latest_price' || field === 'pct_change' || field === 'kdj_score') {
            setSort({
              field,
              order: order === 'ascend' ? 'asc' : order === 'descend' ? 'desc' : null,
            });
          } else if (!order) {
            setSort(prev => ({ ...prev, order: null }));
          }
          const nextPage = pag.current ?? 1;
          const nextSize = pag.pageSize ?? pageSize;
          if (nextPage !== page || nextSize !== pageSize) {
            setPage(nextPage);
            setPageSize(nextSize);
          } else if (activeSorter) {
            setPage(1);
          }
        }}
      />
    </>
  );
};

// ── 风险标签展示（A股个股公告风险分级） ──────────────────────────────────────
const RISK_TAG_LABEL: Record<string, string> = {
  investigation: '立案',
  delisting: '退市',
  regulatory: '监管',
  financial: '财务',
  governance: '治理',
};
const RISK_LEVEL_META: Record<string, { color: string; bg: string; label: string }> = {
  high: { color: '#f87171', bg: 'rgba(248,113,113,0.14)', label: '高危' },
  mid: { color: '#fbbf24', bg: 'rgba(251,191,36,0.14)', label: '中危' },
  low: { color: '#a3e635', bg: 'rgba(163,230,53,0.12)', label: '提示' },
};
// 标签 → 严重程度（与后端 src/risk_tags.py 规则一致：investigation/delisting=高危，regulatory/financial=中危，governance=提示）
const RISK_TAG_LEVEL: Record<string, string> = {
  investigation: 'high',
  delisting: 'high',
  regulatory: 'mid',
  financial: 'mid',
  governance: 'low',
};

// ── 个股风险公告弹窗（点击风险徽标打开） ────────────────────────────────────
type RiskAnnouncementRequest = { code: string; name?: string | null; focusTag?: string | null };

function RiskAnnouncementModal({ req, onClose }: { req: RiskAnnouncementRequest | null; onClose: () => void }) {
  const [loading, setLoading] = useState(false);
  const [resp, setResp] = useState<RiskAnnouncementResponse | null>(null);
  const focusTag = req?.focusTag ?? null;
  const focusLabel = focusTag ? RISK_TAG_LABEL[focusTag] ?? focusTag : null;
  const prioritized = useMemo(
    () => prioritizeRiskAnnouncements(resp?.items ?? [], focusTag),
    [resp, focusTag],
  );

  useEffect(() => {
    if (!req) {
      setResp(null);
      return;
    }
    let alive = true;
    setLoading(true);
    fetchRiskAnnouncements(req.code)
      .then((d) => {
        if (alive) setResp(d);
      })
      .catch(() => {
        if (alive) setResp({ code: req.code, name: req.name, total: 0, items: [] });
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [req]);

  return (
    <Modal
      open={!!req}
      onCancel={onClose}
      footer={null}
      width={760}
      title={
        req ? (
          <span className="text-sm">
            风险公告 · {resp?.name || req.name || ''} <span className="font-mono text-tertiary-text">{req.code}</span>
          </span>
        ) : '风险公告'
      }
    >
      {loading ? (
        <div className="flex items-center justify-center py-10 text-sm text-secondary-text">
          <Loader2 className="mr-2 h-4 w-4 animate-spin" /> 加载公告中…
        </div>
      ) : !resp || resp.items.length === 0 ? (
        <div className="py-10 text-center text-sm text-tertiary-text">该股暂无命中风险关键词的公告</div>
      ) : (
        <div className="space-y-2">
          {focusLabel ? (
            <div className="rounded border border-white/10 bg-white/[0.03] px-2 py-1.5 text-[11px] leading-4 text-secondary-text">
              {prioritized.matchedCount > 0
                ? <>已优先展示风险栏标签「{focusLabel}」相关公告 {prioritized.matchedCount} 条；其余公告按日期倒序。</>
                : <>本次返回的公告中未找到标签「{focusLabel}」的记录（可能超出返回条数上限），以下按日期倒序展示。</>}
            </div>
          ) : null}
          <div className="max-h-[60vh] space-y-1.5 overflow-y-auto pr-1">
            {prioritized.items.map((it, i) => (
              <div key={`${it.ann_date}-${i}`} className="flex items-start gap-2 rounded px-1 py-1 text-xs leading-5 hover:bg-white/5">
                <span className="shrink-0 font-mono text-tertiary-text">{it.ann_date}</span>
                <span className="flex shrink-0 gap-1">
                  {it.tags.map((t) => {
                    const meta = Object.entries(RISK_TAG_LABEL).find(([k]) => k === t);
                    const levelMeta = RISK_LEVEL_META[RISK_TAG_LEVEL[t] ?? 'high'] ?? RISK_LEVEL_META.high;
                    return (
                      <span
                        key={t}
                        className="rounded px-1"
                        style={{
                          color: levelMeta.color,
                          background: levelMeta.bg,
                          fontSize: 10,
                        }}
                      >
                        {meta?.[1] ?? t}
                      </span>
                    );
                  })}
                </span>
                {it.url ? (
                  <a href={it.url} target="_blank" rel="noreferrer" className="text-secondary-text hover:text-foreground hover:underline">
                    {it.title}
                  </a>
                ) : (
                  <span className="text-secondary-text">{it.title}</span>
                )}
              </div>
            ))}
          </div>
        </div>
      )}
    </Modal>
  );
}

const stockColumns = (
  marginDate?: string | null,
  onRiskClick?: (row: PublicFundPortfolioTopItem) => void,
  scoreDate?: string | null,
): ColumnsType<PublicFundPortfolioTopItem> => [
  {
    title: '#',
    dataIndex: 'rank',
    key: 'rank',
    width: 56,
    render: (rank: number) => (
      <span className={rank <= 10 ? 'font-semibold text-foreground' : 'text-secondary-text'}>{rank}</span>
    ),
  },
  {
    title: '名称 / 代码',
    dataIndex: 'name',
    key: 'name',
    width: 120,
    render: (name: string | null | undefined, row) => (
      <div className="flex flex-col leading-tight">
        <span className="font-medium text-foreground">{name || row.symbol}</span>
        <span className="font-mono text-xs text-secondary-text">{row.symbol}</span>
      </div>
    ),
  },
  {
    title: <span className="whitespace-nowrap" title={TECH_SCORE_TOOLTIP}>评分标签</span>,
    key: 'score_parts',
    width: 138,
    align: 'center',
    render: (_v, row) => (
      <TechnicalScorePartsTags
        parts={{
          trend_score: row.trend_score,
          opportunity_score: row.opportunity_score,
          overheat_score: row.overheat_score,
        }}
      />
    ),
  },
  {
    title: INDICATOR_COLUMN_TITLE,
    dataIndex: 'symbol',
    key: 'indicator_signals',
    width: 98,
    align: 'center',
    render: (_v, row) => <IndicatorSignalIcons signals={row.indicator_signals} />,
  },
  {
    title: (
      <div className="flex flex-col items-center leading-tight" title={TECH_SCORE_TOOLTIP}>
        <span className="whitespace-nowrap">技术评分</span>
        {scoreDate ? (
          <span className="mt-0.5 whitespace-nowrap font-mono text-[10px] font-normal leading-none text-tertiary-text">
            {scoreDate}
          </span>
        ) : null}
      </div>
    ),
    dataIndex: 'kdj_score',
    key: 'kdj_score',
    width: 102,
    align: 'center',
    sorter: () => 0, // 服务端排序（见 Table onChange）
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (_v, row) => {
      const v = row.kdj_score;
      if (v == null) return <span className="text-xs text-tertiary-text">--</span>;
      const color = v >= 70 ? '#22c55e' : v >= 50 ? '#eab308' : v >= 30 ? '#f97316' : '#ef4444';
      return (
        <TechnicalScoreBadge
          score={v}
          parts={{
            trend_score: row.trend_score,
            opportunity_score: row.opportunity_score,
            overheat_score: row.overheat_score,
          }}
          color={color}
        />
      );
    },
  },
  {
    title: '评级',
    dataIndex: 'kdj_rating',
    key: 'kdj_rating',
    align: 'center',
    width: 70,
    render: (v?: string | null) => {
      if (!v) return <span className="text-xs text-tertiary-text">--</span>;
      const color = v === '积极参与' ? '#22c55e' : v === '逢低布局' ? '#eab308' : v === '观望' ? '#f97316' : '#ef4444';
      return <span className="text-xs font-medium" style={{ color }}>{v}</span>;
    },
  },
  {
    title: (
      <span title="与所处板块指数近 120 个交易日日收益的 Pearson 相关系数（后复权）：沪主板↔上证指数、深主板↔深证成指、创业板↔创业板指、科创板↔科创50；北交所暂无对应指数行情">
        板块相关性
      </span>
    ),
    dataIndex: 'board_corr',
    key: 'board_corr',
    width: 100,
    align: 'center',
    sorter: () => 0, // 服务端排序
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (v?: number | null, row?: PublicFundPortfolioTopItem) => {
      if (v == null) {
        const tip = row && /^92/.test(row.symbol)
          ? '北交所暂无北证50指数行情'
          : '近 120 个交易日有效样本不足';
        return <span className="text-xs text-tertiary-text" title={tip}>--</span>;
      }
      const color = v >= 0.65 ? '#60a5fa' : v >= 0.4 ? '#a78bfa' : v >= 0.2 ? '#e2e8f0' : '#94a3b8';
      return (
        <span
          className="font-mono text-sm font-medium"
          style={{ color }}
          title={`与${row?.board_index ?? '所处板块指数'}近 120 个交易日日收益相关系数`}
        >
          {v.toFixed(2)}
        </span>
      );
    },
  },
  {
    title: '风险',
    dataIndex: 'risk_score',
    key: 'risk_score',
    width: 96,
    align: 'center',
    sorter: () => 0, // 服务端排序（见 Table onChange）
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (v?: number | null, row?: PublicFundPortfolioTopItem) => {
      if (!row || row.risk_level == null || v == null) {
        return <span className="text-xs text-tertiary-text">--</span>;
      }
      const meta = RISK_LEVEL_META[row.risk_level] ?? RISK_LEVEL_META.low;
      const tags = (row.risk_tags ?? '').split(',').filter(Boolean);
      const first = RISK_TAG_LABEL[tags[0]] ?? tags[0] ?? '';
      const extra = tags.length > 1 ? `+${tags.length - 1}` : '';
      return (
        <span
          onClick={() => onRiskClick?.(row)}
          className="inline-flex cursor-pointer items-center rounded px-1.5 py-0.5 text-[11px] font-medium hover:opacity-80"
          style={{ color: meta.color, background: meta.bg }}
          title={`${meta.label} · 风险分 ${v.toFixed(1)} · 命中 ${(row.risk_tags ?? '').split(',').filter(Boolean).map((t) => RISK_TAG_LABEL[t] ?? t).join('/')} · 点击查看风险公告`}
        >
          {first}{extra}
        </span>
      );
    },
  },
  // {
  //   title: '持仓基金数',
  //   dataIndex: 'fund_count',
  //   key: 'fund_count',
  //   width: 110,
  //   align: 'right',
  //   sorter: () => 0, // 服务端排序（见 Table onChange），no-op 防止本地重排
  //   sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
  //   render: (cnt: number) => <span className="text-sm">{cnt.toLocaleString('zh-CN')}</span>,
  // },
  // {
  //   title: '基金数环比',
  //   dataIndex: 'fund_count_change',
  //   key: 'fund_count_change',
  //   width: 100,
  //   align: 'right',
  //   sorter: () => 0,
  //   sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
  //   render: (v?: number | null) => <ChangeText value={v} unit="count" />,
  // },
  // {
  //   title: '占比环比',
  //   dataIndex: 'share_change_pp',
  //   key: 'share_change_pp',
  //   width: 90,
  //   align: 'center',
  //   sorter: () => 0,
  //   sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
  //   render: (v?: number | null) => <ChangeText value={v} unit="pp" />,
  // },
  {
    title: (
      <div className="flex flex-col items-end leading-tight">
        <span>融资余额(亿元)</span>
        <span className="text-[10px] font-normal text-tertiary-text">
          {marginDateLabel(marginDate) || '数据日'}
        </span>
      </div>
    ) as React.ReactNode,
    dataIndex: 'rzye',
    key: 'rzye',
    width: 130,
    align: 'center',
    sorter: () => 0, // 服务端排序（见 Table onChange）
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    onCell: (row) => ({ style: { backgroundColor: marginCellBg(row.rzye_change_pct) } }),
    render: (v: number | null | undefined, row: PublicFundPortfolioTopItem) => (
      <span
        className="font-mono text-sm font-medium text-foreground"
        title={
          row.rzye_change_pct != null
            ? `较上一交易日 ${row.rzye_change_pct > 0 ? '+' : ''}${row.rzye_change_pct.toFixed(2)}%`
            : ''
        }
      >
        {fmtYi(v)}
      </span>
    ),
  },
  // {
  //   title: '融资余额涨跌',
  //   dataIndex: 'rzye_change_pct',
  //   key: 'rzye_change_pct',
  //   width: 120,
  //   align: 'center',
  //   sorter: () => 0, // 服务端排序（见 Table onChange），no-op 防止本地重排
  //   sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
  //   render: (v?: number | null) => <ChangeText value={v} />,
  // },
  {
    title: '持仓市值(亿元)',
    dataIndex: 'total_mkv',
    key: 'total_mkv',
    width: 130,
    align: 'center',
    sorter: () => 0,
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (mkv: number) => (
      <span className="font-mono text-sm font-medium text-foreground">{fmtYi(mkv)}</span>
    ),
  },
  {
    title: '市值环比',
    dataIndex: 'mkv_change_pct',
    key: 'mkv_change_pct',
    width: 90,
    align: 'center',
    sorter: () => 0,
    sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '所属行业',
    dataIndex: 'industry',
    key: 'industry',
    width: 110,
    render: (_ind: string | null | undefined, row: PublicFundPortfolioTopItem) => {
      if (row.sw_l1 || row.sw_l2) {
        return (
          <div className="leading-tight">
            <div className="whitespace-nowrap text-sm text-secondary-text">{row.sw_l1 || '--'}</div>
            <div className="whitespace-nowrap text-[11px] text-tertiary-text">{row.sw_l2 || '--'}</div>
          </div>
        );
      }
      return <span className="text-sm text-secondary-text">{row.industry || '--'}</span>;
    },
  },
  // {
  //   title: '基金市值占比',
  //   dataIndex: 'avg_stk_mkv_ratio',
  //   key: 'avg_stk_mkv_ratio',
  //   width: 100,
  //   align: 'right',
  //   render: (v?: number | null) => <span className="text-sm text-secondary-text">{fmtPct(v)}</span>,
  // },
];

// ── 行业仓位视图 ──────────────────────────────────────────────

const industryColumns: ColumnsType<PublicFundIndustryItem> = [
  {
    title: '#',
    dataIndex: 'rank',
    key: 'rank',
    width: 44,
    render: (rank: number) => (
      <span className={rank <= 10 ? 'font-semibold text-foreground' : 'text-secondary-text'}>{rank}</span>
    ),
  },
  {
    title: '行业',
    dataIndex: 'industry',
    key: 'industry',
    width: 126,
    render: (name: string) => <span className="font-medium text-foreground">{name}</span>,
  },
  {
    title: '仓位占比',
    dataIndex: 'share_pct',
    key: 'share_pct',
    width: 150,
    align: 'right',
    sorter: (a, b) => a.share_pct - b.share_pct,
    render: (v: number) => (
      <div className="flex items-center justify-end gap-2">
        <div className="h-1.5 w-20 overflow-hidden rounded-full bg-tertiary-text/20">
          <div
            className="h-full rounded-full bg-current opacity-70"
            style={{ width: `${Math.min(v * 4, 100)}%` }}
          />
        </div>
        <span className="w-16 font-mono text-sm font-medium text-foreground">{fmtPct(v)}</span>
      </div>
    ),
  },
  {
    title: '持仓市值（亿元）',
    dataIndex: 'total_mkv',
    key: 'total_mkv',
    width: 126,
    align: 'right',
    sorter: (a, b) => a.total_mkv - b.total_mkv,
    render: (mkv: number) => (
      <span className="font-mono text-sm font-medium text-foreground">{fmtYi(mkv)}</span>
    ),
  },
  {
    title: '市值环比',
    dataIndex: 'mkv_change_pct',
    key: 'mkv_change_pct',
    width: 76,
    align: 'right',
    sorter: (a, b) => (a.mkv_change_pct ?? -9999) - (b.mkv_change_pct ?? -9999),
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  // {
  //   title: '占比环比',
  //   dataIndex: 'share_change_pp',
  //   key: 'share_change_pp',
  //   width: 76,
  //   align: 'right',
  //   sorter: (a, b) => (a.share_change_pp ?? -9999) - (b.share_change_pp ?? -9999),
  //   render: (v?: number | null) => <ChangeText value={v} unit="pp" />,
  // },
  {
    title: '持仓个股数',
    dataIndex: 'stock_count',
    key: 'stock_count',
    width: 88,
    align: 'right',
    sorter: (a, b) => a.stock_count - b.stock_count,
    render: (cnt: number) => <span className="text-sm">{cnt.toLocaleString('zh-CN')}</span>,
  },
  // {
  //   title: '持仓基金数',
  //   dataIndex: 'fund_count',
  //   key: 'fund_count',
  //   width: 105,
  //   align: 'right',
  //   sorter: (a, b) => a.fund_count - b.fund_count,
  //   render: (cnt: number) => <span className="text-sm">{cnt.toLocaleString('zh-CN')}</span>,
  // },
];

const industryStockColumns: ColumnsType<PublicFundIndustryItem['top_stocks'][number]> = [
  {
    title: '#',
    dataIndex: 'rank',
    key: 'rank',
    width: 48,
    render: (rank: number) => <span className="text-secondary-text">{rank}</span>,
  },
  {
    title: '代码',
    dataIndex: 'symbol',
    key: 'symbol',
    width: 110,
    render: (symbol: string) => <span className="font-mono text-xs">{symbol}</span>,
  },
  {
    title: '名称',
    dataIndex: 'name',
    key: 'name',
    render: (name: string | null | undefined, row) => (
      <span className="font-medium text-foreground">{name || row.symbol}</span>
    ),
  },
  {
    title: '持仓市值（亿元）',
    dataIndex: 'total_mkv',
    key: 'total_mkv',
    width: 150,
    align: 'right',
    sorter: (a, b) => a.total_mkv - b.total_mkv,
    render: (mkv: number) => <span className="font-mono text-sm">{fmtYi(mkv)}</span>,
  },
  {
    title: '市值环比',
    dataIndex: 'mkv_change_pct',
    key: 'mkv_change_pct',
    width: 95,
    align: 'right',
    sorter: (a, b) => (a.mkv_change_pct ?? -9999) - (b.mkv_change_pct ?? -9999),
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '占该行业比',
    dataIndex: 'industry_share_pct',
    key: 'industry_share_pct',
    width: 110,
    align: 'right',
    sorter: (a, b) => a.industry_share_pct - b.industry_share_pct,
    render: (v: number) => (
      <span className="font-mono text-sm text-foreground">{fmtPct(v)}</span>
    ),
  },
  {
    title: '占比环比',
    dataIndex: 'industry_share_change_pp',
    key: 'industry_share_change_pp',
    width: 95,
    align: 'right',
    sorter: (a, b) =>
      (a.industry_share_change_pp ?? -9999) - (b.industry_share_change_pp ?? -9999),
    render: (v?: number | null) => <ChangeText value={v} unit="pp" />,
  },
  {
    title: '持仓基金数',
    dataIndex: 'fund_count',
    key: 'fund_count',
    width: 120,
    align: 'right',
    sorter: (a, b) => a.fund_count - b.fund_count,
    render: (cnt: number) => <span className="text-sm">{cnt.toLocaleString('zh-CN')}</span>,
  },
  {
    title: '基金数环比',
    dataIndex: 'fund_count_change',
    key: 'fund_count_change',
    width: 105,
    align: 'right',
    sorter: (a, b) => (a.fund_count_change ?? -9999) - (b.fund_count_change ?? -9999),
    render: (v?: number | null) => <ChangeText value={v} unit="count" />,
  },
  {
    title: '平均占基金股票市值比',
    dataIndex: 'avg_stk_mkv_ratio',
    key: 'avg_stk_mkv_ratio',
    width: 180,
    align: 'right',
    sorter: (a, b) => (a.avg_stk_mkv_ratio ?? -9999) - (b.avg_stk_mkv_ratio ?? -9999),
    render: (v?: number | null) => <span className="text-sm text-secondary-text">{fmtPct(v)}</span>,
  },
];

// ── 基金全量视图（净值涨跌幅） ────────────────────────────────

const chgSorter = {
  sorter: () => 0, // 服务端排序（见 Table onChange），no-op 防止本地重排
  sortDirections: ['descend', 'ascend'] as ('descend' | 'ascend')[],
};

const navColumns: ColumnsType<PublicFundNavItem> = [
  {
    title: '#',
    dataIndex: 'rank',
    key: 'rank',
    width: 56,
    render: (rank: number) => (
      <span className={rank <= 10 ? 'font-semibold text-foreground' : 'text-secondary-text'}>{rank}</span>
    ),
  },
  {
    title: '代码',
    dataIndex: 'ts_code',
    key: 'ts_code',
    width: 100,
    render: (code: string) => <span className="font-mono text-xs">{code}</span>,
  },
  {
    title: '名称',
    dataIndex: 'name',
    key: 'name',
    render: (name: string | null | undefined, row) => (
      <span className="font-medium text-foreground" title={row.ts_code}>{name || row.ts_code}</span>
    ),
  },
  // {
  //   title: '基金类型',
  //   dataIndex: 'fund_type',
  //   key: 'fund_type',
  //   width: 85,
  //   render: (t: string | null | undefined) =>
  //     t ? <span className="text-sm text-secondary-text">{t}</span> : <span className="text-xs text-tertiary-text">--</span>,
  // },
  {
    title: '最新净值',
    dataIndex: 'unit_nav',
    key: 'unit_nav',
    width: 95,
    render: (v: number | null | undefined) => (
      <span className="font-mono text-sm">{fmtNav(v)}</span>
    ),
  },
  {
    title: '净值日期',
    dataIndex: 'nav_date',
    key: 'nav_date',
    width: 90,
    render: (d: string | null | undefined) => (
      <span className="font-mono text-xs text-secondary-text">{d || '--'}</span>
    ),
  },
  {
    title: '近一周',
    dataIndex: 'chg_1w',
    key: 'chg_1w',
    width: 80,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '近1月',
    dataIndex: 'chg_1m',
    key: 'chg_1m',
    width: 80,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '近3月',
    dataIndex: 'chg_3m',
    key: 'chg_3m',
    width: 80,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '近6月',
    dataIndex: 'chg_6m',
    key: 'chg_6m',
    width: 80,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '近1年',
    dataIndex: 'chg_1y',
    key: 'chg_1y',
    width: 85,
    align: 'right',
    ...chgSorter,
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: '今年来',
    dataIndex: 'chg_ytd',
    key: 'chg_ytd',
    width: 85,
    align: 'right',
    ...chgSorter,
    defaultSortOrder: 'descend',
    render: (v?: number | null) => <ChangeText value={v} />,
  },
  {
    title: (
      <span
        title="近一年内 |当日实际收益 − 持仓估算收益| > 2% 的交易日天数（口径与偏移散点一致）；参与统计天数见悬浮提示"
      >
        漂移&gt;2%次数
      </span>
    ),
    dataIndex: 'drift2_cnt',
    key: 'drift2_cnt',
    width: 120,
    align: 'right',
    ...chgSorter,
    render: (v: number | null | undefined, row) => {
      if (v == null) return <span className="text-xs text-tertiary-text">--</span>;
      // 次数越多漂移越频繁：≥60 红、≥30 橙、≥15 黄，其余常规
      const c = v >= 60 ? '#ef4444' : v >= 30 ? '#f97316' : v >= 15 ? '#eab308' : undefined;
      return (
        <span
          className={`font-mono text-sm font-semibold ${c ? '' : 'text-foreground'}`}
          style={c ? { color: c } : undefined}
          title={`近一年 ${row.drift_days ?? '--'} 个交易日参与统计（当日净值已披露且持仓行情覆盖率 ≥50%）`}
        >
          {v}
        </span>
      );
    },
  },
  {
    title: (
      <span
        title="综合评分 = 近一年收益分位 ×60% + (100 − 漂移>2%次数分位) ×40%，0-100（分位在全量基金内计算）；漂移次数越多分数越低、收益越高分数越高；近一年参与漂移统计 <120 天的基金不给分"
      >
        综合评分
      </span>
    ),
    dataIndex: 'score',
    key: 'score',
    width: 90,
    align: 'right',
    ...chgSorter,
    render: (v: number | null | undefined) => {
      if (v == null) return <span className="text-xs text-tertiary-text">--</span>;
      // 配色与 KDJ 评分列一致：≥70 绿、50-70 黄、30-50 橙、<30 红
      const c = v >= 70 ? '#22c55e' : v >= 50 ? '#eab308' : v >= 30 ? '#f97316' : '#ef4444';
      return <span className="font-mono text-sm font-bold" style={{ color: c }}>{v.toFixed(1)}</span>;
    },
  },
];

type ViewKey = 'oprisk' | 'mratio' | 'style' | 'flow' | 'funds' | 'stocks' | 'industry' | 'swind' | 'margin' | 'etf';
type PageErrorKey = 'data' | 'fundsNav' | 'fundsScatter' | 'margin' | 'etf';

// ── 基金展开：最近 4 个报告期重仓股变化 ──────────────────────

// 客户端缓存：避免重复展开同一基金时重复请求
const fundDetailCache = new Map<string, PublicFundPortfolioDetailResponse>();

// "2026-09-30" → "26Q3"（年份后两位 + 季度；12月为年报期）
const shortPeriod = (d: string) => {
  const m = /^(\d{4})-(\d{2})/.exec(d);
  if (!m) return d;
  const quarter = { '03': 'Q1', '06': 'Q2', '09': 'Q3', '12': 'Q4' }[m[2]] ?? m[2];
  return `${m[1].slice(2)}${quarter}`;
};

const FundHoldingsPanel: React.FC<{ tsCode: string; fundName?: string | null }> = ({
  tsCode,
  fundName,
}) => {
  const [detail, setDetail] = useState<PublicFundPortfolioDetailResponse | null>(
    fundDetailCache.get(tsCode) ?? null,
  );
  const [isLoading, setIsLoading] = useState(!fundDetailCache.has(tsCode));
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const cached = fundDetailCache.get(tsCode);
    if (cached) {
      setDetail(cached);
      setIsLoading(false);
      setError(null);
      return;
    }
    let alive = true;
    setIsLoading(true);
    setError(null);
    fetchFundPortfolioDetail(tsCode)
      .then((d) => {
        fundDetailCache.set(tsCode, d);
        if (alive) setDetail(d);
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

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载重仓股变化…
      </div>
    );
  }
  if (error) {
    return <div className="py-3 text-xs text-tertiary-text">重仓股加载失败：{error}</div>;
  }
  if (!detail || detail.periods.length === 0 || detail.items.length === 0) {
    return (
      <div className="py-3 text-xs text-tertiary-text">
        该基金在 public_fund_portfolio 中暂无持仓披露数据
      </div>
    );
  }

  const periods = detail.periods; // 新 → 旧
  const latest = periods[0];
  const prev = periods[1];

  const columns: ColumnsType<PublicFundPortfolioStockItem> = [
    {
      title: '证券代码',
      dataIndex: 'symbol',
      key: 'symbol',
      width: 100,
      render: (s: string) => <span className="font-mono text-xs">{s}</span>,
    },
    {
      title: '名称',
      dataIndex: 'name',
      key: 'name',
      width: 130,
      render: (n: string | null | undefined) => (
        <span className="text-sm text-foreground">{n || '--'}</span>
      ),
    },
    {
      title: '所属行业',
      dataIndex: 'industry',
      key: 'industry',
      width: 110,
      render: (v: string | null | undefined) => (
        <span className="text-sm text-secondary-text">{v || '--'}</span>
      ),
    },
    ...periods.map((p) => ({
      title: (
        <span>
          {shortPeriod(p)}
          {p === latest && (
            <span className="ml-1 text-[10px] text-tertiary-text">最新</span>
          )}
        </span>
      ) as React.ReactNode,
      key: `ratio_${p}`,
      width: 105,
      align: 'right' as const,
      render: (_: unknown, row: PublicFundPortfolioStockItem) => {
        const h = row.holdings[p];
        if (!h || h.ratio == null) {
          return (
            <span className="text-xs text-tertiary-text">
              {p === latest && prev && row.holdings[prev] ? '已退出' : '--'}
            </span>
          );
        }
        const isNew = p === latest && (!prev || !row.holdings[prev]);
        return (
          <span className="inline-flex items-center gap-1">
            <span className="font-mono text-sm">{h.ratio.toFixed(2)}%</span>
            {isNew && (
              <span className="rounded bg-blue-500/15 px-1 text-[10px] text-blue-400">新进</span>
            )}
          </span>
        );
      },
    })),
    {
      title: '最新占比变化',
      key: 'change',
      width: 115,
      align: 'right',
      render: (_: unknown, row: PublicFundPortfolioStockItem) => {
        const cur = row.holdings[latest]?.ratio;
        const base = prev ? row.holdings[prev]?.ratio : undefined;
        if (cur == null || base == null) return <span className="text-xs text-tertiary-text">--</span>;
        return <ChangeText value={cur - base} unit="pp" />;
      },
    },
  ];

  return (
    <div className="px-1 py-1">
      <div className="mb-1.5 flex items-center gap-2 text-xs text-secondary-text">
        <span className="font-medium text-foreground">{fundName || detail.name || tsCode}</span>
        <span>最近 {periods.length} 个报告期重仓股（季报前十大 / 中年报取占比前 20）</span>
      </div>
      <Table<PublicFundPortfolioStockItem>
        rowKey="symbol"
        columns={columns}
        dataSource={detail.items}
        size="small"
        pagination={false}
        scroll={{ y: 300 }}
      />
    </div>
  );
};

// ── 行业仓位变化曲线（行业展开后展示） ────────────────────────

// 客户端缓存：避免重复展开同一行业时重复请求
const industryTrendCache = new Map<string, PublicFundIndustryTrendPoint[]>();

const IndustryTrendChart: React.FC<{ industry: string }> = ({ industry }) => {
  const [points, setPoints] = useState<PublicFundIndustryTrendPoint[] | null>(
    industryTrendCache.get(industry) ?? null,
  );
  const [isLoading, setIsLoading] = useState(!industryTrendCache.has(industry));

  useEffect(() => {
    const cached = industryTrendCache.get(industry);
    if (cached) {
      setPoints(cached);
      setIsLoading(false);
      return;
    }
    let alive = true;
    setIsLoading(true);
    fetchIndustryTrend(industry)
      .then((resp) => {
        const item = resp.items.find((i) => i.industry === industry) ?? null;
        if (item && alive && item.points.length > 0) {
          industryTrendCache.set(industry, item.points);
          setPoints(item.points);
        }
      })
      .catch(() => {})
      .finally(() => {
        if (alive) setIsLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [industry]);

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载仓位变化趋势…
      </div>
    );
  }
  if (!points || points.length < 2) return null;
  return (
    <div className="rounded-lg border border-tertiary-text/20 px-3 py-2">
      <div className="mb-1 flex items-center justify-between">
        <span className="text-xs font-medium text-foreground">仓位占比变化（%）</span>
        <span className="text-[10px] text-tertiary-text">
          季报期仅披露前十大重仓，占比偏低属披露口径差异
        </span>
      </div>
      <ResponsiveContainer width="100%" height={160}>
        <LineChart data={points} margin={{ top: 8, right: 16, bottom: 0, left: 0 }}>
          <XAxis
            dataKey="report_date"
            tick={{ fontSize: 10 }}
            tickFormatter={(v: string) => v.slice(2)}
          />
          <YAxis
            width={44}
            tick={{ fontSize: 10 }}
            tickFormatter={(v: number) => `${v}%`}
            domain={['auto', 'auto']}
          />
          <Tooltip
            content={({ active, payload, label }) => {
              if (!active || !payload?.length) return null;
              const v = payload[0]?.value;
              return (
                <div style={{ background: 'rgba(15,20,30,0.95)', border: '1px solid rgba(255,255,255,0.15)', borderRadius: 6, fontSize: 12, padding: '8px 10px', color: '#e2e8f0' }}>
                  <div style={{ fontWeight: 600, marginBottom: 4 }}>{label}</div>
                  <div>仓位占比 <span style={{ color: '#f87171', fontWeight: 600 }}>{Number(v).toFixed(2)}%</span></div>
                </div>
              );
            }}
          />
          <Line
            type="monotone"
            dataKey="share_pct"
            stroke="#f87171"
            strokeWidth={2}
            dot={{ r: 3 }}
            activeDot={{ r: 4 }}
          />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
};

// ── 行业技术评分卡片（KDJ 机会与行业指数趋势/过热三分项） ──

const industryKdjCache = new Map<string, IndustryKdjResponse>();
const industryKdjFullCache = new Map<string, IndustryKdjResponse>(); // days=750（近3年）

// 显示层 3 日居中移动平均（去日线尖刺；悬浮数值仍为当日真实值）
const smoothKdj3 = (seq: (number | null | undefined)[]): (number | null)[] =>
  seq.map((v, i) => {
    if (v == null) return null;
    const prev = seq[i - 1] ?? v;
    const next = seq[i + 1] ?? v;
    const nums = [prev, v, next].filter((x): x is number => x != null);
    return nums.length ? nums.reduce((a, b) => a + b, 0) / nums.length : null;
  });

const IndustryKdjScoreCard: React.FC<{ industry: string; preloaded?: IndustryKdjResponse | null }> = ({
  industry,
  preloaded,
}) => {
  const [fetched, setFetched] = useState<IndustryKdjResponse | null>(null);
  const [full, setFull] = useState<IndustryKdjResponse | null>(
    industryKdjFullCache.get(industry) ?? null,
  );
  const [error, setError] = useState<string | null>(null);
  const [range, setRange] = useState<'1m' | '3m' | '1y' | '3y'>('1y');
  const data = range === '3y' ? full : (preloaded ?? fetched);
  const rangeN = range === '1m' ? 22 : range === '3m' ? 60 : range === '1y' ? 250 : 750;

  // 基础 250 日数据（列表批量已有 preloaded 时跳过）
  useEffect(() => {
    if (preloaded || industryKdjCache.has(industry)) return;
    let alive = true;
    setError(null);
    const cached = industryKdjCache.get(industry);
    if (cached) {
      setFetched(cached);
      return;
    }
    fetchIndustryKdj(industry)
      .then((resp) => {
        if (!alive) return;
        industryKdjCache.set(industry, resp);
        setFetched(resp);
      })
      .catch((err) => {
        if (alive) setError(err instanceof Error ? err.message : '加载失败');
      });
    return () => {
      alive = false;
    };
  }, [industry, preloaded]);

  // 近 3 年（750 交易日）数据：切到 3 年区间时按需拉取
  useEffect(() => {
    if (range !== '3y' || industryKdjFullCache.has(industry)) return;
    let alive = true;
    fetchIndustryKdj(industry, 750)
      .then((resp) => {
        if (!alive) return;
        industryKdjFullCache.set(industry, resp);
        setFull(resp);
      })
      .catch((err) => {
        if (alive) setError(err instanceof Error ? err.message : '加载失败');
      });
    return () => {
      alive = false;
    };
  }, [industry, range]);

  if (error) return <div className="px-1 py-2 text-xs text-secondary-text">行业技术评分加载失败：{error}</div>;
  if (!data) {
    return (
      <div className="flex items-center px-1 py-2 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        行业技术评分计算中（首次约 2-5 秒）…
      </div>
    );
  }

  const last = data.points[data.points.length - 1];
  const scoreColor = data.score >= 70 ? '#22c55e' : data.score >= 50 ? '#eab308' : data.score >= 30 ? '#f97316' : '#ef4444';
  const hasIdx = data.points.some((p) => p.index_close != null);
  // 3 日移动平均在完整序列上计算（边界用真实前值），再截取所选区间
  const allOver = smoothKdj3(data.points.map((p) => p.over_pct));
  const allUnder = smoothKdj3(data.points.map((p) => p.under_pct));
  const visible = data.points.slice(-rangeN);
  const startIdx = data.points.length - visible.length;
  const chartData = visible.map((p, i) => ({
    date: p.date.slice(2),
    评分: p.score,
    趋势确认: p.trend_score,
    机会: p.opportunity_score,
    过热: p.overheat_score,
    风险值: allOver[startIdx + i],
    机会值: allUnder[startIdx + i],
    风险分位: p.over_pctile_1y,
    机会分位: p.under_pctile_1y,
    ...(hasIdx ? { 行业指数: p.index_close, 指数涨跌: p.index_pct_chg } : {}),
  }));

  return (
    <div className="rounded-lg border border-tertiary-text/20 px-3 py-2">
      <div className="mb-1 flex flex-wrap items-center justify-between gap-2">
        <span className="text-xs font-medium text-foreground" title={TECH_SCORE_TOOLTIP}>
          行业技术评分 v2（成分股 {data.stock_n} 只 · 机会 80% + 趋势确认 20% − 过热扣分）
        </span>
        <div className="flex items-center gap-3 text-xs">
          <span>
            <span className="text-tertiary-text">市场状态 </span>
            <span className="font-medium text-foreground">{data.market_state}</span>
          </span>
          <span>
            <span className="text-tertiary-text">操作评级 </span>
            <span className="font-medium" style={{ color: '#eab308' }}>{data.rating}</span>
          </span>
          <div className="flex overflow-hidden rounded-md border border-white/10">
            {([['1m', '1月'], ['3m', '3月'], ['1y', '1年'], ['3y', '3年']] as const).map(([k, label]) => (
              <button
                key={k}
                onClick={() => setRange(k)}
                className="px-2 py-0.5 text-[11px]"
                style={{
                  color: range === k ? '#e2e8f0' : '#94a3b8',
                  background: range === k ? 'rgba(255,255,255,0.12)' : 'transparent',
                }}
              >
                {label}
              </button>
            ))}
          </div>
          <span
            className="rounded-md px-2 py-0.5 font-mono text-sm font-bold"
            style={{ color: scoreColor, background: 'rgba(255,255,255,0.06)' }}
          >
            {data.score}<span className="text-[10px] font-normal text-tertiary-text"> /100</span>
          </span>
        </div>
      </div>
      <TechnicalScorePartsInline
        parts={{
          trend_score: data.trend_score ?? last?.trend_score,
          opportunity_score: data.opportunity_score ?? last?.opportunity_score,
          overheat_score: data.overheat_score ?? last?.overheat_score,
        }}
        className="mb-1"
      />
      <ResponsiveContainer width="100%" height={150}>
        <LineChart data={chartData} margin={{ top: 4, right: hasIdx ? 8 : 12, bottom: 0, left: 0 }}>
          <XAxis dataKey="date" tick={{ fontSize: 10 }} interval="preserveStartEnd" minTickGap={40} />
          <YAxis yAxisId="pct" width={36} tick={{ fontSize: 10 }} tickFormatter={(v: number) => `${v}%`} domain={[0, 'auto']} />
          {hasIdx && (
            <YAxis
              yAxisId="idx"
              orientation="right"
              width={52}
              tick={{ fontSize: 10 }}
              tickFormatter={(v: number) => `${Math.round(v)}`}
              domain={['auto', 'auto']}
            />
          )}
          <Tooltip
            content={({ active, payload, label }) => {
              if (!active || !payload?.length) return null;
              const row = payload[0]?.payload as Record<string, number | undefined>;
              const pctile = (v?: number) =>
                v != null ? <span style={{ color: '#94a3b8', fontSize: 11 }}> ({v.toFixed(1)}%)</span> : null;
              return (
                <div style={{ background: 'rgba(15,20,30,0.95)', border: '1px solid rgba(255,255,255,0.15)', borderRadius: 6, fontSize: 12, padding: '8px 10px', color: '#e2e8f0' }}>
                  <div style={{ fontWeight: 600, marginBottom: 4, display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 16 }}>
                    <span>{label}</span>
                    {row['评分'] != null && (
                      <span style={{
                        color: row['评分'] >= 70 ? '#22c55e' : row['评分'] >= 50 ? '#eab308' : row['评分'] >= 30 ? '#f97316' : '#ef4444',
                      }}>{row['评分']}</span>
                    )}
                  </div>
                  {row['风险值'] != null && (
                    <div>风险值 <span style={{ color: '#ef4444', fontWeight: 600 }}>{row['风险值'].toFixed(2)}%</span>{pctile(row['风险分位'])}</div>
                  )}
                  {row['机会值'] != null && (
                    <div>机会值 <span style={{ color: '#22c55e', fontWeight: 600 }}>{row['机会值'].toFixed(2)}%</span>{pctile(row['机会分位'])}</div>
                  )}
                  <div>趋势确认 <span style={{ color: '#60a5fa', fontWeight: 600 }}>{row['趋势确认'] ?? '--'}</span>
                    {' '}机会 <span style={{ color: '#22c55e', fontWeight: 600 }}>{row['机会'] ?? '--'}</span>
                    {' '}过热 <span style={{ color: '#f97316', fontWeight: 600 }}>{row['过热'] ?? '--'}</span></div>
                  {row['行业指数'] != null && (
                    <div>
                      行业指数 <span style={{ color: '#fde68a', fontWeight: 600 }}>{Math.round(row['行业指数']).toLocaleString('zh-CN')}</span>
                      {row['指数涨跌'] != null && (
                        <span style={{ marginLeft: 4, fontSize: 11, fontWeight: 600, color: row['指数涨跌'] >= 0 ? '#f87171' : '#4ade80' }}>
                          （{row['指数涨跌'] >= 0 ? '+' : ''}{row['指数涨跌'].toFixed(2)}%）
                        </span>
                      )}
                    </div>
                  )}
                </div>
              );
            }}
          />
          <Line yAxisId="pct" type="monotone" dataKey="风险值" stroke="#ef4444" strokeWidth={1.4} dot={false} connectNulls />
          <Line yAxisId="pct" type="monotone" dataKey="机会值" stroke="#22c55e" strokeWidth={1.4} dot={false} connectNulls />
          {hasIdx && <Line yAxisId="idx" type="monotone" dataKey="行业指数" stroke="#fde68a" strokeOpacity={0.45} strokeWidth={1.1} dot={false} connectNulls />}
        </LineChart>
      </ResponsiveContainer>
      <div className="mt-1 text-[10px] text-tertiary-text">
        最新（{last?.date}）：超买 {last?.over_pct?.toFixed(2) ?? '--'}%（{range === '3y' ? '近3年' : '近1年'} {last?.over_pctile_1y?.toFixed(1) ?? '--'}% 分位）·
        {' '}超卖 {last?.under_pct?.toFixed(2) ?? '--'}%（{range === '3y' ? '近3年' : '近1年'} {last?.under_pctile_1y?.toFixed(1) ?? '--'}% 分位）
        {last?.index_close != null && <> · 行业指数 {Math.round(last.index_close).toLocaleString('zh-CN')}{last?.index_pct_chg != null && <span style={{ color: (last.index_pct_chg ?? 0) >= 0 ? '#f87171' : '#4ade80' }}>（{(last.index_pct_chg ?? 0) >= 0 ? '+' : ''}{last.index_pct_chg!.toFixed(2)}%）</span>}</>}
        {' '}· 评分 = 机会 {data.opportunity_score ?? '--'} ×80% + 趋势确认 {data.trend_score ?? '--'} ×20% − 过热 {data.overheat_score ?? '--'} ×10%
      </div>
    </div>
  );
};

// ── 两融趋势折线图（2025 年至今融资余额，行业多线 / ETF 分组单线） ──

const TREND_COLORS = [
  '#f87171', '#38bdf8', '#fbbf24', '#4ade80', '#c084fc', '#fb923c',
  '#22d3ee', '#a3e635', '#f472b6', '#60a5fa', '#e879f9', '#34d399',
  '#f97316', '#818cf8', '#facc15', '#94a3b8',
];

// 趋势图缓存带拉取时间戳：超 5 分钟视为过期（与行业/ETF 网格同款规则），
// 切回 Tab 时先展示缓存，过期则后台静默重拉，数据有更新（如盘后补数）时自动同步
const _TREND_STALE_MS = 5 * 60 * 1000;
const industryMarginTrendCache = new Map<
  string,
  { resp: PublicFundIndustryMarginTrendResponse; ts: number }
>();
const etfMarginTrendCache = new Map<
  string,
  { resp: PublicFundEtfMarginTrendResponse; ts: number }
>();

// 默认刷选窗口：最近 1 年（cutoff = 最新交易日 - 1 年）
const _defaultBrushRange = (dates: string[]): { startIndex: number; endIndex: number } | null => {
  if (dates.length === 0) return null;
  const latest = dates[dates.length - 1];
  const cutoff = new Date(`${latest}T00:00:00`);
  cutoff.setFullYear(cutoff.getFullYear() - 1);
  const p = (n: number) => String(n).padStart(2, '0');
  const cutoffStr = `${cutoff.getFullYear()}-${p(cutoff.getMonth() + 1)}-${p(cutoff.getDate())}`;
  const idx = dates.findIndex((d) => d >= cutoffStr);
  return { startIndex: idx >= 0 ? idx : 0, endIndex: dates.length - 1 };
};

// 快测页同款时间刷选滑块（受控 Brush，暗色样式）
const MarginTrendBrush: React.FC<{
  range: { startIndex: number; endIndex: number } | null;
  onChange: (r: { startIndex: number; endIndex: number }) => void;
}> = ({ range, onChange }) => (
  <Brush
    dataKey="date"
    height={24}
    stroke="#444"
    fill="#1a1a2e"
    alwaysShowText
    travellerWidth={8}
    tickFormatter={(v: string) => v.slice(2)}
    startIndex={range?.startIndex}
    endIndex={range?.endIndex}
    onChange={(e) => {
      if (e.startIndex != null && e.endIndex != null && e.endIndex >= e.startIndex) {
        onChange({ startIndex: e.startIndex, endIndex: e.endIndex });
      }
    }}
  />
);

// ETF 融资余额趋势图的时间窗口滑块：antd Slider range 受控，替代 recharts Brush
// （Brush 的受控 startIndex/endIndex 在数据热切换时内部状态错位回全量；Slider + data 切片完全确定性）
const EtfMarginSlider: React.FC<{
  dates: string[];
  range: { startIndex: number; endIndex: number } | null;
  onChange: (r: { startIndex: number; endIndex: number }) => void;
}> = ({ dates, range, onChange }) => (
  <Slider
    range
    min={0}
    max={Math.max(dates.length - 1, 1)}
    step={1}
    value={[range?.startIndex ?? 0, range?.endIndex ?? Math.max(dates.length - 1, 1)]}
    onChange={(v) => {
      if (Array.isArray(v) && v[1] >= v[0]) onChange({ startIndex: v[0], endIndex: v[1] });
    }}
    tooltip={{ formatter: (v) => dates[Number(v)] ?? '' }}
    styles={{
      rail: { background: '#1a1a2e' },
      track: { background: '#38bdf8' },
      handle: { borderColor: '#38bdf8' },
    }}
    className="mt-1"
  />
);

// 线性插值分位数（0~1）
const _percentile = (values: number[], p: number): number | null => {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = (sorted.length - 1) * p;
  const lo = Math.floor(idx);
  const hi = Math.ceil(idx);
  return sorted[lo] + (sorted[hi] - sorted[lo]) * (idx - lo);
};

// 历史 10% / 90% 分位参考线（低位青色 / 高位橙色，同 VIX 3% 分位线风格）
// 标签放左侧：右侧常被最近月末的融资余额标注占用，放右会重叠
// 注意：recharts 的 ReferenceLine 会被 Y 轴 domain 裁剪，分位值需并入 YAxis domain 才能显示
const PercentileRefLines: React.FC<{ p10: number | null; p90: number | null }> = ({ p10, p90 }) => {
  if (p10 == null || p90 == null) return null;
  return (
    <>
      <ReferenceLine
        y={p10}
        stroke="#22d3ee"
        strokeDasharray="2 4"
        label={{ value: `10%分位 ${p10.toFixed(1)}`, position: 'insideBottomLeft', fill: '#22d3ee', fontSize: 11 }}
      />
      <ReferenceLine
        y={p90}
        stroke="#fb923c"
        strokeDasharray="2 4"
        label={{ value: `90%分位 ${p90.toFixed(1)}`, position: 'insideTopLeft', fill: '#fb923c', fontSize: 11 }}
      />
    </>
  );
};

// 两融趋势图自定义 Tooltip：每条线一行「余额（日环比）」，月末点位追加「当月变化」（红增绿跌）
// 兼容两种数据：单线（ETF 合计，chg/monthChg 直接在行上）与多线（行业，字段为 `${行业}__chg` 等后缀）
const MarginTrendTooltip: React.FC<{
  active?: boolean;
  payload?: { name?: unknown; color?: string; payload?: Record<string, unknown> }[];
  label?: string | number;
}> = ({ active, payload, label }) => {
  if (!active || !payload?.length) return null;
  const rows = payload
    .map((item) => {
      const name = String(item.name ?? '');
      const row = item.payload ?? {};
      const num = (v: unknown): number | null => (typeof v === 'number' ? v : null);
      const isMargin = name === '融资余额';
      return {
        name,
        color: item.color ?? '#ddd',
        value: num(item.value ?? row.value ?? row[name]),
        chg: isMargin ? num(row[`${name}__chg`] ?? row.chg) : null,
        monthChg: isMargin ? num(row[`${name}__monthChg`] ?? row.monthChg) : null,
        monthPct: isMargin ? num(row[`${name}__monthPct`] ?? row.monthPct) : null,
        idxPct: num(row.idxPct),
        peVal: num(row.peVal),
        pePct: num(row.pePct),
        peSrc: typeof row.peSrc === 'string' ? (row.peSrc as 'tushare' | 'dj') : null,
      };
    })
    .filter((r) => r.value != null);
  if (rows.length === 0) return null;
  return (
    <div
      style={{
        background: '#1a1a2e',
        border: '1px solid #2a2a3e',
        borderRadius: 4,
        fontSize: 12,
        padding: '6px 10px',
      }}
    >
      <div style={{ color: '#ccc', marginBottom: 2 }}>{label}</div>
      {rows.map((r) => (
        <div key={r.name}>
          <div style={{ color: r.color }}>
            {r.name}：
            {r.name === '融资余额'
              ? `${r.value!.toLocaleString('zh-CN', { maximumFractionDigits: 0 })} 亿`
              : r.value!.toLocaleString('zh-CN', { maximumFractionDigits: 2 })}
            {r.chg != null ? `（${r.chg > 0 ? '+' : ''}${r.chg.toFixed(2)}%）` : ''}
            {r.chg == null && r.idxPct != null ? `（历史分位 ${r.idxPct.toFixed(0)}%）` : ''}
            {r.chg == null && r.peVal != null
              ? ` · PE ${r.peVal.toFixed(1)}（${r.peSrc === 'dj' ? '近10年' : '全史'}分位 ${r.pePct != null ? `${r.pePct.toFixed(0)}%` : '--'}）`
              : ''}
          </div>
          {r.monthChg != null && (
            <div style={{ color: r.monthChg > 0 ? '#ef4444' : '#22c55e', paddingLeft: 8, fontSize: 11 }}>
              当月变化：{r.monthChg > 0 ? '+' : ''}
              {r.monthChg.toFixed(1)} 亿（{r.monthPct != null && r.monthPct > 0 ? '+' : ''}
              {(r.monthPct ?? 0).toFixed(1)}%）较上月末
            </div>
          )}
        </div>
      ))}
    </div>
  );
};

// 行业两融趋势：多折线，Select 多选控制展示（默认最新交易日融资余额前三行业）
const IndustryMarginTrendChart: React.FC = () => {
  const [resp, setResp] = useState<PublicFundIndustryMarginTrendResponse | null>(
    industryMarginTrendCache.get('default')?.resp ?? null,
  );
  const [isLoading, setIsLoading] = useState(!industryMarginTrendCache.has('default'));
  const [selected, setSelected] = useState<string[] | null>(null); // null = 默认前三行业
  const [brushRange, setBrushRange] = useState<{ startIndex: number; endIndex: number } | null>(null);

  useEffect(() => {
    const cached = industryMarginTrendCache.get('default');
    const stale = cached != null && Date.now() - cached.ts >= _TREND_STALE_MS;
    if (cached) {
      setResp(cached.resp);
      setIsLoading(false);
      if (!stale) return;
    }
    let alive = true;
    if (!cached) setIsLoading(true);
    fetchIndustryMarginTrend()
      .then((r) => {
        if (alive) {
          industryMarginTrendCache.set('default', { resp: r, ts: Date.now() });
          setResp(r);
        }
      })
      .catch(() => {})
      .finally(() => {
        if (alive) setIsLoading(false);
      });
    return () => {
      alive = false;
    };
  }, []);

  // 数据就绪后默认刷选近 1 年（下方滑块可调整区间）
  useEffect(() => {
    setBrushRange(resp ? _defaultBrushRange(resp.dates) : null);
  }, [resp]);

  // 默认展示：最新交易日融资余额前三的行业
  const defaultChosen = useMemo(() => {
    if (!resp) return [];
    const latest = resp.latest_date;
    return resp.items
      .map((i) => ({ industry: i.industry, v: i.values[latest] }))
      .filter((x): x is { industry: string; v: number } => x.v != null)
      .sort((a, b) => b.v - a.v)
      .slice(0, 3)
      .map((x) => x.industry);
  }, [resp]);
  const chosen = selected ?? defaultChosen;

  // 每行业月末（当月最后交易日）融资余额较上月末的变化（全行业计算，与所选行业无关，
  // 保证 data 引用稳定：切换行业不会重建数据数组，recharts Brush 才不会重置刷选窗口）
  const monthMarksAll = useMemo(() => {
    if (!resp) return [];
    const out: {
      date: string; industry: string; value: number; chg: number; pct: number; idx: number;
    }[] = [];
    for (const item of resp.items) {
      const values = item.values;
      const byMonth = new Map<string, { date: string; value: number; idx: number }>();
      for (let i = 0; i < resp.dates.length; i++) {
        const d = resp.dates[i];
        const v = values[d];
        if (v == null) continue;
        const key = d.slice(0, 7);
        const cur = byMonth.get(key);
        if (!cur || d > cur.date) byMonth.set(key, { date: d, value: v, idx: i });
      }
      let prev: number | null = null;
      const sorted = [...byMonth.values()].sort((a, b) => (a.date < b.date ? -1 : 1));
      for (const m of sorted) {
        if (prev != null && prev > 0) {
          out.push({
            date: m.date,
            industry: item.industry,
            value: m.value,
            chg: m.value - prev,
            pct: (m.value / prev - 1) * 100,
            idx: m.idx,
          });
        }
        prev = m.value;
      }
    }
    return out;
  }, [resp]);

  // 月末圆点：只保留所选行业 + 刷选窗口内的；行业较多时（>5）不画，避免杂乱
  const visibleMarks = useMemo(() => {
    if (!brushRange || chosen.length > 5) return [];
    const { startIndex, endIndex } = brushRange;
    return monthMarksAll.filter(
      (m) => chosen.includes(m.industry) && m.idx >= startIndex && m.idx <= endIndex,
    );
  }, [monthMarksAll, brushRange, chosen]);

  // 月末变化查询表：`${行业}|${日期}` → {chg,pct}
  const monthKeyMap = useMemo(() => {
    const map = new Map<string, { chg: number; pct: number }>();
    for (const m of monthMarksAll) map.set(`${m.industry}|${m.date}`, { chg: m.chg, pct: m.pct });
    return map;
  }, [monthMarksAll]);

  // 单选行业时的历史 10%/90% 分位参考线（多线时各行业分位不同，不显示避免混乱）
  const singleIndustryPct = useMemo(() => {
    if (!resp || chosen.length !== 1) return { p10: null, p90: null };
    const item = resp.items.find((i) => i.industry === chosen[0]);
    if (!item) return { p10: null, p90: null };
    const vals = Object.values(item.values).filter((v): v is number => v != null);
    return { p10: _percentile(vals, 0.1), p90: _percentile(vals, 0.9) };
  }, [resp, chosen]);
  // 全行业行数据（含各行业日环比与月末变化后缀字段），仅随 resp 变化重建
  const data = useMemo(() => {
    if (!resp) return [];
    const maps = new Map(resp.items.map((i) => [i.industry, i.values]));
    const rows = resp.dates.map((d) => {
      const row: Record<string, number | string | null> = { date: d };
      for (const [ind, values] of maps) row[ind] = values[d] ?? null;
      return row;
    });
    for (const [ind] of maps) {
      let prev: number | null = null;
      for (const row of rows) {
        const v = row[ind] as number | null;
        row[`${ind}__chg`] =
          v != null && prev != null && prev > 0 ? (v / prev - 1) * 100 : null;
        const mm = monthKeyMap.get(`${ind}|${row.date}`);
        row[`${ind}__monthChg`] = mm?.chg ?? null;
        row[`${ind}__monthPct`] = mm?.pct ?? null;
        if (v != null) prev = v;
      }
    }
    return rows;
  }, [resp, monthKeyMap]);

  // 月度融资余额比例涨幅前 5 行业（较上月末，按月倒序取 12 个月）
  const monthlyTop = useMemo(() => {
    const byMonth = new Map<string, { industry: string; pct: number; chg: number }[]>();
    for (const m of monthMarksAll) {
      const key = m.date.slice(0, 7);
      const list = byMonth.get(key) ?? [];
      list.push({ industry: m.industry, pct: m.pct, chg: m.chg });
      byMonth.set(key, list);
    }
    return [...byMonth.entries()]
      .sort((a, b) => (a[0] < b[0] ? 1 : -1))
      .slice(0, 12)
      .map(([month, list]) => ({
        month,
        top: [...list].sort((a, b) => b.pct - a.pct).slice(0, 5),
      }));
  }, [monthMarksAll]);

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载行业融资余额趋势…
      </div>
    );
  }
  if (!resp || resp.dates.length < 2) return null;
  return (
    <div className="rounded-lg border border-tertiary-text/10 px-3 py-2">
      <div className="mb-1 flex flex-wrap items-center justify-between gap-2">
        <span className="text-xs font-medium text-foreground">
          行业融资余额变化（亿元）· 数据自 {resp.start_date}，默认近 1 年 ·
          最新交易日 <span className="font-mono">{resp.latest_date}</span>
        </span>
        <Select<string[]>
          mode="multiple"
          size="small"
          value={chosen}
          onChange={(v) => setSelected(v)}
          placeholder="选择行业"
          maxTagCount="responsive"
          style={{ minWidth: 260 }}
          options={resp.items.map((i) => ({ label: i.industry, value: i.industry }))}
        />
      </div>
      <ResponsiveContainer width="100%" height={240}>
        <LineChart data={data} margin={{ top: 8, right: 16, bottom: 0, left: 0 }}>
          <XAxis
            dataKey="date"
            tick={{ fontSize: 10 }}
            tickFormatter={(v: string) => v.slice(2)}
            interval="preserveStartEnd"
            minTickGap={48}
          />
          <YAxis
            width={54}
            tick={{ fontSize: 10 }}
            tickFormatter={(v: number) => v.toLocaleString('zh-CN')}
            domain={[
              (min: number) => (singleIndustryPct.p10 != null ? Math.min(min, singleIndustryPct.p10) : min),
              (max: number) => (singleIndustryPct.p90 != null ? Math.max(max, singleIndustryPct.p90) : max),
            ]}
          />
          <Tooltip content={<MarginTrendTooltip />} cursor={{ stroke: '#3a3a52', strokeDasharray: '3 3' }} />
          <Legend wrapperStyle={{ fontSize: 10 }} iconSize={8} />
          {chosen.map((ind, i) => (
            <Line
              key={ind}
              type="monotone"
              dataKey={ind}
              stroke={TREND_COLORS[i % TREND_COLORS.length]}
              strokeWidth={1.6}
              dot={false}
              activeDot={{ r: 3 }}
              connectNulls
            />
          ))}
          {visibleMarks.map((m) => {
            const ci = chosen.indexOf(m.industry);
            return (
              <ReferenceDot
                key={`${m.industry}|${m.date}`}
                x={m.date}
                y={m.value}
                r={3}
                fill={ci >= 0 ? TREND_COLORS[ci % TREND_COLORS.length] : '#94a3b8'}
                stroke="none"
              />
            );
          })}
          {singleIndustryPct.p10 != null && singleIndustryPct.p90 != null && (
            <PercentileRefLines p10={singleIndustryPct.p10} p90={singleIndustryPct.p90} />
          )}
          <MarginTrendBrush range={brushRange} onChange={setBrushRange} />
        </LineChart>
      </ResponsiveContainer>
      {/* 月度融资余额比例涨幅前 5 行业 */}
      {monthlyTop.length > 0 && (
        <div className="mt-2 border-t border-tertiary-text/20 pt-2">
          <div className="mb-1 text-[11px] text-tertiary-text">
            月度融资余额涨幅前 5 行业（较上月末，按月倒序取近 12 个月）
          </div>
          <div className="space-y-1">
            {monthlyTop.map((mo) => (
              <div key={mo.month} className="flex items-start gap-3 text-[11px]">
                <span className="w-12 shrink-0 font-mono text-tertiary-text">{mo.month}</span>
                <div className="flex flex-1 flex-wrap gap-x-4 gap-y-0.5">
                  {mo.top.map((t, i) => (
                    <span key={t.industry} className="whitespace-nowrap">
                      <span className="text-tertiary-text">{i + 1}. </span>
                      <span className="text-foreground">{t.industry}</span>
                      <span style={{ color: t.pct > 0 ? '#ef4444' : '#22c55e' }}>
                        {' '}
                        {t.pct > 0 ? '+' : ''}
                        {t.pct.toFixed(1)}%
                      </span>
                    </span>
                  ))}
                </div>
              </div>
            ))}
          </div>
        </div>
      )}
    </div>
  );
};

// ETF 两融趋势：分类合计跟随顶部网格分组 Tab（不可切换），仅可切换该分类下的 ETF 细分（单只或合并指数）
export type EtfTrendCandidate = {
  key: string; // 候选唯一键：c:<code>（单只）或 m:<指数标签>（合并）
  label: string; // 下拉显示文本
  group: string; // 所属分类
  etfCount: number; // 产品数（合并指数 >1）
  codes: string[]; // 成员 ETF 代码列表
};
type EtfTrendSel = { kind: 'summary' } | { kind: 'etf'; key: string; codes: string[] };

// 合并指数标签 → 指数代码（融资余额曲线叠加宽基走势用；映射不到的指数不叠加）
const INDEX_LABEL_CODE_MAP: Record<string, string> = {
  沪深300: '000300.SH',
  上证50: '000016.SH',
  上证180: '000010.SH',
  中证500: '000905.SH',
  中证800: '000906.SH',
  中证1000: '000852.SH',
  中证2000: '932000.CSI',
  中证A500: '000510.SH',
  中证A50: '930050.CSI',
  中证100: '000903.SH',
  科创50: '000688.SH',
  科创100: '000698.SH',
  科创综指: '000680.SH',
  创业板50: '399673.SZ',
  创业板: '399006.SZ',
  深证100: '399330.SZ',
  北证50: '899050.BJ',
  双创: '931643.CSI',
  恒生: 'HSI',
  恒生科技: 'HKTECH',
  恒生互联网: 'H30455.CSI',
  中概互联: 'H30533.CSI',
  纳斯达克100: 'NDX',
  标普500: 'SPX',
  // 行业主题（键=两融合并行名称；代码为该行业 ETF 实际跟踪的主流指数，tushare index_daily 全部可得）
  半导体: 'H30184.CSI',
  证券: '399975.SZ',
  芯片: '980017.SZ',
  机器人: '930822.CSI',
  通信: '931160.CSI',
  创新药: '931152.CSI',
  医疗: '399989.SZ',
  人工智能: '931071.CSI',
  军工: '399967.SZ',
  消费: '000932.SH',
  '有色金属(行业)': '930708.CSI',
  医药: '000933.SH',
  黄金产业: '931238.CSI',
  游戏: '930901.CSI',
  银行: '399986.SZ',
  光伏: '931151.CSI',
  新能源车: '930997.CSI',
  电池: '931719.CSI',
  化工: '000813.CSI',
  养殖: '930707.CSI',
  电力: 'H30199.CSI',
  房地产: '931775.CSI',
  云计算: '930851.CSI',
  传媒: '399971.SZ',
  新能源: '399941.SZ',
};
// 指数收盘价缓存：code → { byDate, ts }（10 分钟保鲜）
const indexCloseCache = new Map<string, { byDate: Map<string, number>; ts: number }>();
const _INDEX_CLOSE_STALE_MS = 10 * 60_000;

// 宽基 PE 支持：tushare index_dailybasic 有全史日频序列的指数 / 仅有蛋卷快照的指数
const TUSHARE_PE_CODES = new Set([
  '000300.SH', '000016.SH', '000905.SH', '000852.SH', '932000.CSI',
  '000510.SH', '399006.SZ', '399673.SZ', '000688.SH',
  // 行业指数（index_dailybasic 有全史日频 PE）
  'H30184.CSI', // 半导体
  '399975.SZ', // 证券
  '399967.SZ', // 军工
  '399986.SZ', // 银行
]);
const DJ_SNAPSHOT_PE_CODES = new Set([
  '399330.SZ', '000010.SH', // 深证100 / 上证180（蛋卷近10年分位，无序列）
  '399989.SZ', // 医疗
  '399971.SZ', // 传媒
]); // 蛋卷快照（近10年分位，无序列）
// tushare PE 全史序列缓存：ts_code → { YYYY-MM-DD → [pe_ttm, 全史分位%] }
const wjPeSeriesCache = new Map<string, Map<string, [number, number]>>();
// 蛋卷快照 PE 缓存：ts_code → { pe, pct }
const wjPeDjCache = new Map<string, { pe: number; pct: number }>();

const EtfMarginTrendChart: React.FC<{
  candidates: EtfTrendCandidate[];
  merged: boolean;
  topGroup: string; // 顶部网格当前分组 Tab（分类合计跟随它，不可在图表内切换）
  selRequest?: { name: string; ts: number; scroll?: boolean } | null; // 外部点击请求（信号 chip / 网格行）切换到对应合并指数；scroll=false 不滚动
}> = ({ candidates, merged, topGroup, selRequest }) => {
  const [sel, setSel] = useState<EtfTrendSel>({ kind: 'summary' });
  const selKey = sel.kind === 'etf' ? `codes:${[...sel.codes].sort().join(',')}` : `group:${topGroup}`;
  const [resp, setResp] = useState<PublicFundEtfMarginTrendResponse | null>(
    etfMarginTrendCache.get('group:全部')?.resp ?? null,
  );
  const [isLoading, setIsLoading] = useState(!etfMarginTrendCache.has(selKey));
  const [brushRange, setBrushRange] = useState<{ startIndex: number; endIndex: number } | null>(null);

  // 顶部分组 Tab / 合并方式切换 → 回到该分类的合计视图（默认）；ETF 细分选择失效（不在候选中）也重置
  const candKeys = useMemo(() => new Set(candidates.map((c) => c.key)), [candidates]);
  const topKey = `${topGroup}|${merged}`;
  const prevTopRef = useRef(topKey);
  useEffect(() => {
    if (prevTopRef.current !== topKey) {
      prevTopRef.current = topKey;
      setSel({ kind: 'summary' });
      return;
    }
    setSel((cur) => (cur.kind === 'etf' && !candKeys.has(cur.key) ? { kind: 'summary' } : cur));
  }, [topKey, candKeys]);

  useEffect(() => {
    const cached = etfMarginTrendCache.get(selKey);
    const stale = cached != null && Date.now() - cached.ts >= _TREND_STALE_MS;
    if (cached) {
      setResp(cached.resp);
      setIsLoading(false);
      if (!stale) return;
    }
    let alive = true;
    if (!cached) setIsLoading(true);
    fetchEtfMarginTrend(
      topGroup,
      sel.kind === 'etf' ? { codes: sel.codes } : undefined,
    )
      .then((r) => {
        if (alive) {
          etfMarginTrendCache.set(selKey, { resp: r, ts: Date.now() });
          setResp(r);
        }
      })
      .catch(() => {})
      .finally(() => {
        if (alive) setIsLoading(false);
      });
    return () => {
      alive = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selKey]);

  // 信号 chip 点击请求：切换到对应合并指数（按 label 匹配候选）并平滑滚动到本图
  const rootRef = useRef<HTMLDivElement>(null);
  const selReqTsRef = useRef(0);
  useEffect(() => {
    if (!selRequest || selRequest.ts === selReqTsRef.current) return;
    selReqTsRef.current = selRequest.ts;
    const cand = candidates.find((c) => c.label === selRequest.name);
    if (cand) setSel({ kind: 'etf', key: cand.key, codes: cand.codes });
    if (selRequest.scroll !== false) rootRef.current?.scrollIntoView({ behavior: 'smooth', block: 'center' });
  }, [selRequest, candidates]);

  // 数据/分组变化后默认刷选近 1 年
  useEffect(() => {
    setBrushRange(resp ? _defaultBrushRange(resp.dates) : null);
  }, [resp]);

  // 叠加指数走势：选中具体合并指数且标签能映射到指数代码时，拉取指数收盘序列（右轴，起点=100）
  const [idxSeries, setIdxSeries] = useState<{ label: string; byDate: Map<string, number> } | null>(null);
  const respStartDate = resp?.start_date;
  useEffect(() => {
    if (sel.kind !== 'etf') {
      setIdxSeries(null);
      return;
    }
    const cand = candidates.find((c) => c.key === sel.key);
    const idxCode = cand ? INDEX_LABEL_CODE_MAP[cand.label] : undefined;
    if (!idxCode || !cand) {
      setIdxSeries(null);
      return;
    }
    let alive = true;
    const apply = (byDate: Map<string, number>) => {
      if (alive) setIdxSeries({ label: cand.label, byDate });
    };
    const cached = indexCloseCache.get(idxCode);
    if (cached && Date.now() - cached.ts < _INDEX_CLOSE_STALE_MS) {
      apply(cached.byDate);
      return;
    }
    // 多拉 10 年历史：tooltip 的指数历史分位需要足够长的扩展窗口（曲线只画融资余额区间，不受影响）
    const sd = respStartDate ? new Date(respStartDate) : null;
    const fetchStart = sd
      ? `${sd.getFullYear() - 10}0101`
      : '20160101';
    fetchIndexClose(idxCode, fetchStart)
      .then((r) => {
        const byDate = new Map<string, number>(r.dates.map((d, i) => [d, r.closes[i]] as const));
        indexCloseCache.set(idxCode, { byDate, ts: Date.now() });
        apply(byDate);
      })
      .catch(() => {
        if (alive) setIdxSeries(null);
      });
    return () => {
      alive = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selKey, candidates, respStartDate]);

  // 叠加指数的 PE：tushare 全史序列（按日对齐 tooltip）/ 蛋卷快照（仅最新值+近10年分位）
  const [peInfo, setPeInfo] = useState<
    { src: 'tushare'; byDate: Map<string, [number, number]> } | { src: 'dj'; pe: number; pct: number } | null
  >(null);
  useEffect(() => {
    const load = (code: string | undefined) => {
      if (!code) {
        setPeInfo(null);
        return;
      }
      if (TUSHARE_PE_CODES.has(code)) {
        const cached = wjPeSeriesCache.get(code);
        if (cached) {
          setPeInfo({ src: 'tushare', byDate: cached });
          return;
        }
        fetchIndexPeBasic([code], true)
          .then((r) => {
            const s = r.series?.find((h) => h.ts_code === code);
            if (!s?.points?.length) return;
            const m = new Map<string, [number, number]>(
              s.points.map(([d, v, p]) => [normDate(String(d)), [Number(v), Number(p)] as [number, number]]),
            );
            wjPeSeriesCache.set(code, m);
            setPeInfo({ src: 'tushare', byDate: m });
          })
          .catch(() => {});
      } else if (DJ_SNAPSHOT_PE_CODES.has(code)) {
        const cached = wjPeDjCache.get(code);
        if (cached) {
          setPeInfo({ src: 'dj', ...cached });
          return;
        }
        const [num, mkt] = code.split('.');
        fetchIndexPeDj([`${mkt}${num}`])
          .then((r) => {
            const it = r.items.find((i) => i.index_code === `${mkt}${num}`);
            if (it?.pe != null && it.pe_pct != null) {
              const snap = { pe: it.pe, pct: it.pe_pct };
              wjPeDjCache.set(code, snap);
              setPeInfo({ src: 'dj', ...snap });
            }
          })
          .catch(() => {});
      } else {
        setPeInfo(null);
      }
    };
    if (sel.kind !== 'etf') {
      setPeInfo(null);
      return;
    }
    const cand = candidates.find((c) => c.key === sel.key);
    load(cand ? INDEX_LABEL_CODE_MAP[cand.label] : undefined);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selKey, candidates]);

  // 每月末（当月最后一个交易日）融资余额较上月末的变化
  const monthMarks = useMemo(() => {
    if (!resp) return [];
    const byMonth = new Map<string, { date: string; value: number; idx: number }>();
    for (let i = 0; i < resp.dates.length; i++) {
      const d = resp.dates[i];
      const v = resp.values[d];
      if (v == null) continue;
      const key = d.slice(0, 7);
      const cur = byMonth.get(key);
      if (!cur || d > cur.date) byMonth.set(key, { date: d, value: v, idx: i });
    }
    const marks: { date: string; value: number; chg: number; pct: number; idx: number }[] = [];
    let prev: number | null = null;
    const sorted = [...byMonth.values()].sort((a, b) => (a.date < b.date ? -1 : 1));
    for (const m of sorted) {
      if (prev != null && prev > 0) {
        marks.push({
          date: m.date,
          value: m.value,
          chg: m.value - prev,
          pct: (m.value / prev - 1) * 100,
          idx: m.idx,
        });
      }
      prev = m.value;
    }
    return marks;
  }, [resp]);

  // 月末日期 → 月度变化（供 tooltip 展示）
  const monthByDate = useMemo(() => {
    const map = new Map<string, { chg: number; pct: number }>();
    for (const m of monthMarks) map.set(m.date, { chg: m.chg, pct: m.pct });
    return map;
  }, [monthMarks]);

  const data = useMemo(() => {
    if (!resp) return [];
    const rows = resp.dates.map((d) => {
      const mm = monthByDate.get(d);
      return {
        date: d,
        value: resp.values[d],
        chg: null as number | null,
        monthChg: mm?.chg ?? null,
        monthPct: mm?.pct ?? null,
        idxVal: null as number | null,
        idxPct: null as number | null,
        peVal: null as number | null,
        pePct: null as number | null,
        peSrc: null as 'tushare' | 'dj' | null,
      };
    });
    let prev: number | null = null;
    for (const row of rows) {
      row.chg =
        row.value != null && prev != null && prev > 0
          ? (row.value / prev - 1) * 100
          : null;
      if (row.value != null) prev = row.value;
    }
    // 叠加指数走势：直接使用指数实际点位（右轴独立刻度）；
    // 历史分位在指数全序列（含融资余额窗口之前的多拉历史）上按扩展窗口计算，再按日查表
    if (idxSeries) {
      const sorted: number[] = [];
      const pctByDate = new Map<string, number>();
      const bisect = (v: number) => {
        let lo = 0;
        let hi = sorted.length;
        while (lo < hi) {
          const mid = (lo + hi) >> 1;
          if (sorted[mid] < v) lo = mid + 1;
          else hi = mid;
        }
        return lo;
      };
      for (const [d, c] of idxSeries.byDate) {
        const i = bisect(c);
        sorted.splice(i, 0, c);
        pctByDate.set(d, ((i + 1) / sorted.length) * 100);
      }
      for (const row of rows) {
        const c = idxSeries.byDate.get(row.date) ?? null;
        row.idxVal = c;
        row.idxPct = pctByDate.get(row.date) ?? null;
      }
    }
    // PE：tushare 按日对齐（全史分位）；蛋卷快照所有行统一填最新值（近10年分位）
    if (peInfo) {
      for (const row of rows) {
        if (peInfo.src === 'tushare') {
          const hit = peInfo.byDate.get(row.date);
          if (hit) {
            row.peVal = hit[0];
            row.pePct = hit[1];
            row.peSrc = 'tushare';
          }
        } else {
          row.peVal = peInfo.pe;
          row.pePct = peInfo.pct;
          row.peSrc = 'dj';
        }
      }
    }
    return rows;
  }, [resp, monthByDate, idxSeries, peInfo]);

  // 主图数据 = 当前时间窗口切片（窗口由底部 Slider 控制，切换指数时重置为近 1 年）
  const visibleData = useMemo(() => {
    if (!data.length || !brushRange) return data;
    return data.slice(brushRange.startIndex, brushRange.endIndex + 1);
  }, [data, brushRange]);

  // 该分组全历史 10%/90% 分位参考线
  const etfHistVals = useMemo(
    () => (resp ? Object.values(resp.values).filter((v): v is number => v != null) : []),
    [resp],
  );
  const etfPct = useMemo(
    () => ({ p10: _percentile(etfHistVals, 0.1), p90: _percentile(etfHistVals, 0.9) }),
    [etfHistVals],
  );

  // 只保留当前时间窗口内的月末圆点（按日期过滤——主图 data 已按窗口切片）
  const visibleMarks = useMemo(() => {
    if (!brushRange || !resp) return monthMarks;
    const from = resp.dates[brushRange.startIndex];
    const to = resp.dates[brushRange.endIndex];
    if (!from || !to) return monthMarks;
    return monthMarks.filter((m) => m.date >= from && m.date <= to);
  }, [monthMarks, brushRange, resp]);

  // 十字光标 overlay：recharts v3 自定义 cursor 拿不到鼠标 Y，用容器级 overlay div 自绘十字线。
  // 绘图区边界 = 主图两条轴线（YAxis 竖线 + XAxis 横线）的 bbox 并集，排除 Brush 内部的轴线。
  const cursorWrapRef = useRef<HTMLDivElement>(null);
  const vCursorRef = useRef<HTMLDivElement>(null);
  const hCursorRef = useRef<HTMLDivElement>(null);
  const plotBoundsRef = useRef<{ left: number; right: number; top: number; bottom: number } | null>(null);

  const measurePlotBounds = useCallback(() => {
    const wrap = cursorWrapRef.current;
    if (!wrap) return null;
    const bs = Array.from(wrap.querySelectorAll('.recharts-cartesian-axis-line'))
      .filter((l) => !l.closest('.recharts-brush'))
      .map((l) => l.getBoundingClientRect());
    if (bs.length === 0) {
      const svg = wrap.querySelector('svg.recharts-surface');
      if (!svg) return null;
      const b = svg.getBoundingClientRect();
      return { left: b.left, right: b.right, top: b.top, bottom: b.bottom };
    }
    return {
      left: Math.min(...bs.map((b) => b.left)),
      right: Math.max(...bs.map((b) => b.right)),
      top: Math.min(...bs.map((b) => b.top)),
      bottom: Math.max(...bs.map((b) => b.bottom)),
    };
  }, []);

  const handleCursorMove = useCallback((e: React.MouseEvent) => {
    const wrap = cursorWrapRef.current;
    if (!wrap || !vCursorRef.current || !hCursorRef.current) return;
    const bounds = plotBoundsRef.current ?? (plotBoundsRef.current = measurePlotBounds());
    if (!bounds) return;
    const wb = wrap.getBoundingClientRect();
    const x = Math.min(Math.max(e.clientX, bounds.left), bounds.right) - wb.left;
    const y = Math.min(Math.max(e.clientY, bounds.top), bounds.bottom) - wb.top;
    const v = vCursorRef.current;
    v.style.display = 'block';
    v.style.left = `${x}px`;
    v.style.top = `${bounds.top - wb.top}px`;
    v.style.height = `${bounds.bottom - bounds.top}px`;
    const h = hCursorRef.current;
    h.style.display = 'block';
    h.style.top = `${y}px`;
    h.style.left = `${bounds.left - wb.left}px`;
    h.style.width = `${bounds.right - bounds.left}px`;
  }, [measurePlotBounds]);

  const handleCursorLeave = useCallback(() => {
    if (vCursorRef.current) vCursorRef.current.style.display = 'none';
    if (hCursorRef.current) hCursorRef.current.style.display = 'none';
    plotBoundsRef.current = null;
  }, []);

  // 选择器：默认项 = 顶部当前分组的合计（不可切换分类），其余为该分类下的 ETF 细分（可搜索）
  const summaryLabel = topGroup === '全部' ? '全量（全部 ETF 合计）' : `${topGroup}合计`;
  const selValue = sel.kind === 'summary' ? 'summary' : `s:${sel.key}`;
  const handleSelChange = useCallback(
    (v: string) => {
      if (v === 'summary') setSel({ kind: 'summary' });
      else {
        const cand = candidates.find((c) => c.key === v.slice(2));
        if (cand) setSel({ kind: 'etf', key: cand.key, codes: cand.codes });
      }
    },
    [candidates],
  );
  const selOptions = useMemo(
    () => [
      { label: summaryLabel, value: 'summary' },
      {
        label: merged ? '合并指数' : '单只 ETF',
        options: candidates.map((c) => ({ label: c.label, value: `s:${c.key}` })),
      },
    ],
    [candidates, merged, summaryLabel],
  );
  const selCand = sel.kind === 'etf' ? candidates.find((c) => c.key === sel.key) : null;
  const selName =
    sel.kind === 'summary'
      ? summaryLabel
      : selCand
        ? merged
          ? `合并「${selCand.label}」（${selCand.etfCount} 只）`
          : `单只 ${selCand.label}`
        : summaryLabel;

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载{selName}融资余额趋势…
      </div>
    );
  }
  if (!resp || resp.dates.length < 2) return null;
  return (
    <div ref={rootRef} className="rounded-lg border border-tertiary-text/10 px-3 py-2">
      <div className="mb-1 flex flex-wrap items-center gap-2">
        <Select<string>
          value={selValue}
          onChange={handleSelChange}
          options={selOptions}
          showSearch
          optionFilterProp="label"
          size="small"
          style={{ minWidth: 230 }}
          popupMatchSelectWidth={320}
        />
        <span className="text-xs font-medium text-foreground">
          {selName}融资余额变化（亿元）· {resp.etf_count} 只 ETF · 数据自 {resp.start_date} ·
          最新交易日 <span className="font-mono">{resp.latest_date}</span>
        </span>
        {idxSeries && (
          <span className="text-xs text-tertiary-text">
            · 已叠加<span style={{ color: '#f59e0b' }}>{idxSeries.label}指数</span>（右轴，指数点位）
          </span>
        )}
        <span className="ml-auto text-[10px] text-tertiary-text">月末圆点（红增绿跌）· 悬停查看精确值、日环比与月度变化</span>
      </div>
      <div ref={cursorWrapRef} className="relative" onMouseMove={handleCursorMove} onMouseLeave={handleCursorLeave}>
        <div className="relative z-[1]">
        <ResponsiveContainer width="100%" height={240}>
        <LineChart data={visibleData} margin={{ top: 8, right: 16, bottom: 0, left: 0 }}>
          <XAxis
            dataKey="date"
            tick={{ fontSize: 10 }}
            tickFormatter={(v: string) => v.slice(2)}
            interval="preserveStartEnd"
            minTickGap={48}
          />
          <YAxis
            width={58}
            tick={{ fontSize: 10 }}
            tickFormatter={(v: number) => v.toLocaleString('zh-CN')}
            domain={[
              (min: number) => (etfPct.p10 != null ? Math.min(min, etfPct.p10) : min),
              (max: number) => (etfPct.p90 != null ? Math.max(max, etfPct.p90) : max),
            ]}
          />
          {idxSeries && (
            <YAxis
              yAxisId="right"
              orientation="right"
              width={48}
              tick={{ fontSize: 10 }}
              tickFormatter={(v: number) => v.toLocaleString('zh-CN', { maximumFractionDigits: 0 })}
              domain={['auto', 'auto']}
            />
          )}
          <Tooltip content={<MarginTrendTooltip />} cursor={false} />
          <Line
            type="monotone"
            dataKey="value"
            name="融资余额"
            stroke="#38bdf8"
            strokeWidth={1.8}
            dot={false}
            activeDot={{ r: 3 }}
            connectNulls
          />
          {idxSeries && (
            <Line
              yAxisId="right"
              type="monotone"
              dataKey="idxVal"
              name={`${idxSeries.label}指数`}
              stroke="#f59e0b"
              strokeWidth={1.5}
              dot={false}
              activeDot={{ r: 3 }}
              connectNulls
            />
          )}
          {visibleMarks.map((m) => (
            <ReferenceDot
              key={m.date}
              x={m.date}
              y={m.value}
              r={3}
              fill={m.chg > 0 ? '#ef4444' : '#22c55e'}
              stroke="none"
            />
          ))}
          {etfPct.p10 != null && etfPct.p90 != null && (
            <PercentileRefLines p10={etfPct.p10} p90={etfPct.p90} />
          )}
        </LineChart>
        </ResponsiveContainer>
        {/* 时间窗口滑块：antd Slider 受控（替代 recharts Brush——其受控窗口在数据热切换时内部状态错位） */}
        <EtfMarginSlider dates={resp.dates} range={brushRange} onChange={setBrushRange} />
        </div>
        {/* 十字光标 overlay：pointer-events-none，层级低于图表（tooltip/曲线在其上方） */}
        <div
          ref={vCursorRef}
          className="pointer-events-none absolute hidden z-0"
          style={{ width: 0, borderLeft: '1px dashed #6b6b88' }}
        />
        <div
          ref={hCursorRef}
          className="pointer-events-none absolute hidden z-0"
          style={{ height: 0, borderTop: '1px dashed #6b6b88' }}
        />
      </div>
      {/* 全量月度变化列表：不受上方刷选窗口限制，2023-01 起每月一行，按月倒序 */}
      {monthMarks.length > 0 && (
        <div className="mt-1 border-t border-tertiary-text/15 pt-2">
          <div className="mb-1.5 text-xs font-medium text-foreground">
            月度融资余额变化（全量 {monthMarks.length} 个月，较上月末，按月倒序）
          </div>
          <div className="max-h-56 overflow-y-auto">
            <table className="w-full text-xs">
              <thead className="sticky top-0 bg-[#141422]">
                <tr className="text-tertiary-text">
                  <th className="px-2 py-1.5 text-left font-normal">月份</th>
                  <th className="px-2 py-1.5 text-right font-normal">月末日期</th>
                  <th className="px-2 py-1.5 text-right font-normal">月末融资余额（亿）</th>
                  <th className="px-2 py-1.5 text-right font-normal">较上月末</th>
                </tr>
              </thead>
              <tbody className="font-mono">
                {[...monthMarks].reverse().map((m) => (
                  <tr key={m.date} className="border-t border-white/5">
                    <td className="px-2 py-1.5 text-left text-tertiary-text">{m.date.slice(0, 7)}</td>
                    <td className="px-2 py-1.5 text-right text-secondary-text">{m.date}</td>
                    <td className="px-2 py-1.5 text-right text-foreground">
                      {m.value.toLocaleString('zh-CN', { maximumFractionDigits: 1 })}
                    </td>
                    <td
                      className="px-2 py-1.5 text-right"
                      style={{ color: m.chg > 0 ? '#ef4444' : '#22c55e' }}
                    >
                      {m.chg > 0 ? '+' : ''}
                      {m.chg.toFixed(1)} 亿（{m.pct > 0 ? '+' : ''}
                      {m.pct.toFixed(1)}%）
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
};

// ── 行业两融余额网格（x 轴日期 / y 轴行业，红涨绿跌背景） ──────────
type MarginRow = { industry: string; values: Record<string, number>; chg: Record<string, number | null> };

// 行业展开：行业内所有个股逐日融资余额（与外层网格同款红涨绿跌）
// 客户端缓存：避免重复展开同一行业时重复请求
const industryStocksMarginCache = new Map<string, PublicFundIndustryStocksMarginResponse>();

const IndustryStocksPanel: React.FC<{ industry: string; days: number }> = ({ industry, days }) => {
  const [data, setData] = useState<PublicFundIndustryStocksMarginResponse | null>(
    industryStocksMarginCache.get(industry) ?? null,
  );
  const [isLoading, setIsLoading] = useState(!industryStocksMarginCache.has(industry));
  const [error, setError] = useState<string | null>(null);
  const wrapRef = useRef<HTMLDivElement>(null);

  // 默认水平滚动到最新日期（最右列），数据加载完成后执行一次
  useEffect(() => {
    if (!data) return;
    const raf = requestAnimationFrame(() => {
      const el = wrapRef.current?.querySelector<HTMLElement>('.ant-table-body');
      if (el) el.scrollLeft = el.scrollWidth;
    });
    return () => cancelAnimationFrame(raf);
  }, [data]);

  useEffect(() => {
    const cached = industryStocksMarginCache.get(industry);
    if (cached) {
      setData(cached);
      setIsLoading(false);
      setError(null);
      return;
    }
    let alive = true;
    setIsLoading(true);
    setError(null);
    fetchIndustryMarginStocks(industry, days)
      .then((d) => {
        industryStocksMarginCache.set(industry, d);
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
  }, [industry, days]);

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载行业内个股融资余额…
      </div>
    );
  }
  if (error) {
    return <div className="py-3 text-xs text-tertiary-text">个股融资余额加载失败：{error}</div>;
  }
  if (!data || data.items.length === 0) {
    return <div className="py-3 text-xs text-tertiary-text">该行业暂无已映射个股</div>;
  }

  const columns: ColumnsType<PublicFundIndustryStocksMarginResponse['items'][number]> = [
    {
      title: '代码',
      dataIndex: 'code',
      key: 'code',
      fixed: 'left' as const,
      width: 90,
      sorter: (a, b) => a.code.localeCompare(b.code),
      render: (c: string) => <span className="font-mono text-xs">{c}</span>,
    },
    {
      title: '名称',
      dataIndex: 'name',
      key: 'name',
      fixed: 'left' as const,
      width: 110,
      sorter: (a, b) => (a.name ?? '').localeCompare(b.name ?? ''),
      render: (n: string | null | undefined, row) => (
        <span className="text-sm text-foreground" title={row.code}>{n || row.code}</span>
      ),
    },
    ...data.dates.map((date) => ({
      title: <span className="font-mono">{date.slice(5)}</span>,
      key: date,
      width: 84,
      align: 'right' as const,
      onCell: (row: PublicFundIndustryStocksMarginResponse['items'][number]) => ({
        style: { backgroundColor: marginCellBg(row.changes[date], 6) },
      }),
      render: (_: unknown, row: PublicFundIndustryStocksMarginResponse['items'][number]) => {
        const v = row.values[date];
        const chg = row.changes[date];
        return (
          <span
            className="font-mono text-xs text-foreground"
            title={chg != null ? `${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
          >
            {v != null ? v.toFixed(1) : '--'}
          </span>
        );
      },
    })),
  ];

  return (
    <div ref={wrapRef} className="px-1 py-1">
      <div className="mb-1.5 text-xs text-secondary-text">
        <span className="font-medium text-foreground">{data.industry}</span>
        {' · '}{data.items.length} 只个股逐日融资余额（亿元，按最新余额降序）·
        无两融标的显示 -- · 悬停单元格可看精确涨跌
      </div>
      <Table<PublicFundIndustryStocksMarginResponse['items'][number]>
        rowKey="code"
        columns={columns}
        dataSource={data.items}
        size="small"
        pagination={false}
        scroll={{ x: 200 + data.dates.length * 84, y: 320 }}
      />
    </div>
  );
};

const IndustryMarginGrid: React.FC<{
  data: PublicFundIndustryMarginResponse;
  locate?: { name: string; ts: number } | null; // 信号 chip 点击定位（name+ts 保证重复点击也触发）
}> = ({ data, locate }) => {
  const wrapRef = useRef<HTMLDivElement>(null);

  // 默认水平滚动到最新日期（最右列）
  useEffect(() => {
    const raf = requestAnimationFrame(() => {
      const el = wrapRef.current?.querySelector<HTMLElement>('.ant-table-body');
      if (el) el.scrollLeft = el.scrollWidth;
    });
    return () => cancelAnimationFrame(raf);
  }, [data]);

  // 信号 chip 定位：滚动到目标行业行并闪烁描边
  useEffect(() => {
    if (!locate || !wrapRef.current) return;
    const el = wrapRef.current.querySelector<HTMLElement>(
      `.ant-table-body tr[data-row-key="${locate.name}"]`,
    );
    if (!el) return;
    el.scrollIntoView({ behavior: 'smooth', block: 'center' });
    el.style.outline = '2px solid rgba(245, 158, 11, 0.9)';
    el.style.outlineOffset = '-2px';
    el.style.borderRadius = '4px';
    const timer = setTimeout(() => {
      el.style.outline = '';
    }, 2000);
    return () => {
      clearTimeout(timer);
      el.style.outline = '';
    };
  }, [locate]);

  const lastDate = data.dates[data.dates.length - 1];
  const rows: MarginRow[] = data.industries.map((ind) => ({
    industry: ind,
    values: data.values[ind] ?? {},
    chg: data.changes[ind] ?? {},
  }));

  // 每日合计：统计当前过滤后的行业（随搜索关键词联动）；
  // 首列环比基于基准日合计（base_date），后续列由相邻合计环比
  const totals = useMemo(() => {
    const values: Record<string, number | null> = {};
    for (const d of data.dates) {
      let s = 0;
      let has = false;
      for (const row of rows) {
        const v = row.values[d];
        if (v != null) {
          s += v;
          has = true;
        }
      }
      values[d] = has ? s : null;
    }
    const changes: Record<string, number | null> = {};
    let prev: number | null = null;
    if (data.base_date) {
      let s = 0;
      let has = false;
      for (const row of rows) {
        const v = row.values[data.base_date];
        if (v != null) {
          s += v;
          has = true;
        }
      }
      prev = has ? s : null;
    }
    for (const d of data.dates) {
      const cur = values[d];
      changes[d] = cur != null && prev != null && prev > 0 ? (cur / prev - 1) * 100 : null;
      if (cur != null) prev = cur;
    }
    return { values, changes };
  }, [rows, data]);

  const columns: ColumnsType<MarginRow> = [
    {
      title: '行业',
      dataIndex: 'industry',
      key: 'industry',
      fixed: 'left',
      width: 130,
      sorter: (a, b) => (a.values[lastDate] ?? 0) - (b.values[lastDate] ?? 0),
      render: (ind: string, row) => (
        <div className="flex flex-col leading-tight">
          <span className="text-sm font-medium text-foreground">{ind}</span>
          <span className="font-mono text-xs text-secondary-text">
            {row.values[lastDate] != null ? `${row.values[lastDate].toLocaleString('zh-CN')} 亿` : '--'}
          </span>
        </div>
      ),
    },
    ...data.dates.map((date) => ({
      title: <span className="font-mono">{date.slice(5)}</span>,
      key: date,
      width: 84,
      align: 'right' as const,
      onCell: (row: MarginRow) => ({ style: { backgroundColor: marginCellBg(row.chg[date], 6) } }),
      render: (_: unknown, row: MarginRow) => {
        const v = row.values[date];
        const chg = row.chg[date];
        return (
          <span
            className="font-mono text-xs text-foreground"
            title={chg != null ? `${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
          >
            {v != null ? v.toFixed(1) : '--'}
          </span>
        );
      },
    })),
  ];
  return (
    <div ref={wrapRef} className="space-y-2">
      <div className="text-xs text-secondary-text">
        行业融资余额网格（亿元）· <span className="text-red-400">红</span> = 较上一交易日上涨，
        <span className="text-green-400">绿</span> = 下降，颜色深浅代表幅度 ·
        数据来源：Tushare margin_detail（按同花顺行业聚合，仅统计已映射个股，ETF/未映射标的不计入）·
        底部「每日合计」统计当前筛选的行业（随搜索联动）·
        两融数据 T+1 公布，最新交易日 <span className="font-mono">{data.latest_date}</span>，
        悬停单元格可看精确涨跌 · 点击行首箭头展开行业内个股明细
      </div>
      <Table<MarginRow>
        rowKey="industry"
        columns={columns}
        dataSource={rows}
        size="small"
        sticky
        pagination={false}
        expandable={{
          defaultExpandAllRows: false,
          expandedRowRender: (record) => (
            <IndustryStocksPanel industry={record.industry} days={data.dates.length} />
          ),
        }}
        scroll={{ x: 130 + data.dates.length * 84, y: 'calc(100vh - 320px)' }}
        summary={() => (
          <Table.Summary fixed>
            <Table.Summary.Row>
              {/* 展开箭头列占位（antd 为 expandable 表格自动插入，约 48px），否则合计行整体左移一列 */}
              <Table.Summary.Cell index={0} />
              <Table.Summary.Cell index={1} align="left">
                <span className="text-sm font-medium text-foreground">
                  每日合计
                </span>
              </Table.Summary.Cell>
              {data.dates.map((date) => {
                const chg = totals.changes[date];
                const v = totals.values[date];
                return (
                  <Table.Summary.Cell
                    key={date}
                    index={data.dates.indexOf(date) + 2}
                    align="right"
                  >
                    {/* antd v6 Summary.Cell 不透传 style，用内层填充铺满背景 */}
                    <div
                      className="-m-2 p-2"
                      style={{ backgroundColor: marginCellBg(chg, 6) }}
                    >
                      <span
                        className="font-mono text-xs font-medium text-foreground"
                        title={chg != null ? `较上一交易日 ${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
                      >
                        {v != null ? v.toFixed(1) : '--'}
                      </span>
                    </div>
                  </Table.Summary.Cell>
                );
              })}
            </Table.Summary.Row>
          </Table.Summary>
        )}
      />
    </div>
  );
};

// ── ETF 两融余额网格（按品种分组，红涨绿跌背景） ──────────────────
// ETF 两融隐藏分组：债券/货币不展示（网格行、分组 Tab、每日合计、趋势候选全部过滤）
const ETF_MARGIN_HIDDEN_GROUPS = new Set(['债券', '货币']);

const EtfMarginGrid: React.FC<{
  data: PublicFundEtfMarginResponse;
  keyword: string;
  merged: boolean; // 恒为 true（仅保留按指数合并，单只已取消）
  group: string;
  onGroupChange: (g: string) => void;
  onRowClick?: (row: PublicFundEtfMarginItem) => void; // 点击行 → 切换底部趋势图曲线
  signalPanel?: React.ReactNode; // 插入在分组 Tab 栏之下、表格之上（宽基信号看板）
}> = ({ data, keyword, merged, group, onGroupChange, onRowClick, signalPanel }) => {
  const wrapRef = useRef<HTMLDivElement>(null);

  // 默认水平滚动到最新日期（最右列）
  useEffect(() => {
    const raf = requestAnimationFrame(() => {
      const el = wrapRef.current?.querySelector<HTMLElement>('.ant-table-body');
      if (el) el.scrollLeft = el.scrollWidth;
    });
    return () => cancelAnimationFrame(raf);
  }, [data, group, keyword]);

  const lastDate = data.dates[data.dates.length - 1];
  const kw = keyword.toLowerCase();
  const rows = data.items.filter((it) => {
    if (ETF_MARGIN_HIDDEN_GROUPS.has(it.group)) return false; // 债券/货币不展示
    if (group !== '全部' && it.group !== group) return false;
    if (kw && !it.code.toLowerCase().includes(kw) && !matchKw(kw, it.name)) return false;
    return true;
  });

  // 每日合计：统计当前过滤后的行（随分组 Tab / 搜索关键词联动）；
  // 首列环比基于基准日合计（各行 base_value 加总），后续列由相邻合计环比
  const totals = useMemo(() => {
    const values: Record<string, number | null> = {};
    for (const d of data.dates) {
      let s = 0;
      let has = false;
      for (const it of rows) {
        const v = it.values[d];
        if (v != null) {
          s += v;
          has = true;
        }
      }
      values[d] = has ? s : null;
    }
    const changes: Record<string, number | null> = {};
    let prev: number | null = null;
    for (const it of rows) {
      if (it.base_value != null) prev = (prev ?? 0) + it.base_value;
    }
    for (const d of data.dates) {
      const cur = values[d];
      changes[d] = cur != null && prev != null && prev > 0 ? (cur / prev - 1) * 100 : null;
      if (cur != null) prev = cur;
    }
    return { values, changes };
  }, [rows, data]);

  const groupCounts = useMemo(() => {
    const kw2 = keyword.toLowerCase();
    const cnt: Record<string, number> = { 全部: 0 };
    for (const it of data.items) {
      if (ETF_MARGIN_HIDDEN_GROUPS.has(it.group)) continue; // 债券/货币不展示
      if (kw2 && !it.code.toLowerCase().includes(kw2) && !matchKw(kw2, it.name)) continue;
      cnt['全部'] = (cnt['全部'] ?? 0) + 1;
      cnt[it.group] = (cnt[it.group] ?? 0) + 1;
    }
    return cnt;
  }, [data, keyword]);

  const columns: ColumnsType<PublicFundEtfMarginItem> = [
    {
      title: '代码',
      dataIndex: 'code',
      key: 'code',
      fixed: 'left',
      width: 92,
      sorter: (a, b) => a.code.localeCompare(b.code),
      render: (c: string) => <span className="font-mono text-sm text-foreground">{c}</span>,
    },
    {
      title: '名称',
      dataIndex: 'name',
      key: 'name',
      fixed: 'left',
      width: 170,
      sorter: (a, b) => (a.values[lastDate] ?? 0) - (b.values[lastDate] ?? 0),
      render: (n: string | null | undefined, row) => (
        <div className="flex flex-col leading-tight">
          <span className="text-sm text-foreground">
            {n ?? '--'}
            {merged && row.etf_count > 1 ? (
              <span className="ml-1 text-xs text-secondary-text">({row.etf_count}只)</span>
            ) : null}
          </span>
          <span className="font-mono text-xs text-secondary-text">
            {row.values[lastDate] != null ? `${row.values[lastDate].toLocaleString('zh-CN')} 亿` : '--'}
            {' · '}{row.group}
          </span>
        </div>
      ),
    },
    ...data.dates.map((date) => ({
      title: <span className="font-mono">{date.slice(5)}</span>,
      key: date,
      width: 84,
      align: 'right' as const,
      onCell: (row: PublicFundEtfMarginItem) => ({
        style: { backgroundColor: marginCellBg(row.changes[date], 6) },
      }),
      render: (_: unknown, row: PublicFundEtfMarginItem) => {
        const v = row.values[date];
        const chg = row.changes[date];
        return (
          <span
            className="font-mono text-xs text-foreground"
            title={chg != null ? `${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
          >
            {v != null ? v.toFixed(1) : '--'}
          </span>
        );
      },
    })),
  ];

  return (
    <div ref={wrapRef} className="space-y-2">
      <div className="flex flex-wrap items-center gap-2">
        <Segmented<string>
          value={group}
          onChange={(v) => onGroupChange(v)}
          options={[{ label: `全部 (${groupCounts['全部'] ?? 0})`, value: '全部' },
            ...data.groups
              .filter((g) => !ETF_MARGIN_HIDDEN_GROUPS.has(g))
              .map((g) => ({ label: `${g} (${groupCounts[g] ?? 0})`, value: g }))]}
        />
        <span className="text-xs text-secondary-text">
          ETF 融资余额网格（亿元）· <span className="text-red-400">红</span> = 较上一交易日上涨，
          <span className="text-green-400">绿</span> = 下降，颜色深浅代表幅度 ·
          底部「每日合计」统计当前筛选的数据（随分组与搜索联动）·
          两融数据 T+1 公布，最新交易日 <span className="font-mono">{data.latest_date}</span>，
          悬停单元格可看精确涨跌{onRowClick ? '，点击行可切换底部趋势曲线' : ''}
        </span>
      </div>
      {signalPanel}
      <Table<PublicFundEtfMarginItem>
        rowKey="code"
        columns={columns}
        dataSource={rows}
        size="small"
        sticky
        pagination={false}
        onRow={onRowClick ? (row) => ({ onClick: () => onRowClick(row), style: { cursor: 'pointer' } }) : undefined}
        scroll={{ x: 270 + data.dates.length * 84, y: 'calc(100vh - 360px)' }}
        summary={() => (
          <Table.Summary fixed>
            <Table.Summary.Row>
              <Table.Summary.Cell index={0} align="left">
                <span className="text-xs font-medium text-foreground">Σ</span>
              </Table.Summary.Cell>
              <Table.Summary.Cell index={1} align="left">
                <span className="text-sm font-medium text-foreground">
                  每日合计（当前 {rows.length} 条）
                </span>
              </Table.Summary.Cell>
              {data.dates.map((date) => {
                const chg = totals.changes[date];
                const v = totals.values[date];
                return (
                  <Table.Summary.Cell
                    key={date}
                    index={data.dates.indexOf(date) + 2}
                    align="right"
                  >
                    {/* antd v6 Summary.Cell 不透传 style，用内层填充铺满背景 */}
                    <div
                      className="-m-2 p-2"
                      style={{ backgroundColor: marginCellBg(chg, 6) }}
                    >
                      <span
                        className="font-mono text-xs font-medium text-foreground"
                        title={chg != null ? `较上一交易日 ${chg > 0 ? '+' : ''}${chg.toFixed(2)}%` : ''}
                      >
                        {v != null ? v.toFixed(1) : '--'}
                      </span>
                    </div>
                  </Table.Summary.Cell>
                );
              })}
            </Table.Summary.Row>
          </Table.Summary>
        )}
      />
    </div>
  );
};

// 宽基指数融资余额信号：MA3 方向（3 日均线转向）+ 连续 3 日方向。
// 独立拉合并明细（按跟踪指数合并），只看宽基内的合并指数行（etf_count > 1），不展示具体某只 ETF。
type MarginSignal = {
  code: string;
  name: string;
  etfCount: number; // 该指数下 ETF 产品数
  members: string[]; // 成员 ETF 代码列表
  latest: number; // 最新一日余额（亿）
  chg: number | null; // 最新一日余额变化（亿）
  chgPct: number | null; // 最新一日余额变化（%）
  ma3Diff: number; // 最新 MA3 与前一日 MA3 之差（亿）
  ma3DiffPct: number | null; // 最新 MA3 较前一日 MA3 变化（%）
  latestDate: string;
  ma3Dir: 'up' | 'down' | 'flat';
  prevMa3Dir: 'up' | 'down' | 'flat'; // 前一日 MA3 方向（用于判断「转」）
  consec: number; // 连续同方向天数，正=连续上升，负=连续下降
};

let marginSignalCache: { resp: MarginSignal[]; ts: number } | null = null;
const _SIGNAL_STALE_MS = 5 * 60_000;

// 单序列信号分析：MA3 方向 + 连续同方向天数 + 当日/MA3 变化（绝对值与百分比），行业与 ETF 共用
const analyzeMarginSeries = (series: number[]) => {
  const n = series.length;
  const ma3 = (i: number) => (series[i] + series[i - 1] + series[i - 2]) / 3;
  const a = ma3(n - 1);
  const b = ma3(n - 2);
  const c = ma3(n - 3);
  const ma3Dir: MarginSignal['ma3Dir'] = a < b ? 'down' : a > b ? 'up' : 'flat';
  const prevMa3Dir: MarginSignal['ma3Dir'] = b < c ? 'down' : b > c ? 'up' : 'flat';
  let consec = 0;
  for (let i = n - 1; i > 0; i--) {
    const dv = series[i] - series[i - 1];
    if (dv < 0) {
      if (consec <= 0) consec--; else break;
    } else if (dv > 0) {
      if (consec >= 0) consec++; else break;
    } else break;
  }
  return {
    latest: series[n - 1],
    chg: series[n - 1] - series[n - 2],
    chgPct: series[n - 2] > 0 ? ((series[n - 1] / series[n - 2] - 1) * 100) : null,
    ma3Diff: a - b,
    ma3DiffPct: b > 0 ? ((a / b - 1) * 100) : null,
    ma3Dir,
    prevMa3Dir,
    consec,
  };
};

const computeMarginSignals = (items: PublicFundEtfMarginResponse['items']): MarginSignal[] => {
  const out: MarginSignal[] = [];
  for (const it of items) {
    if (it.group !== '宽基' || (it.etf_count ?? 1) <= 1) continue; // 只看合并指数行
    const series = Object.entries(it.values)
      .filter(([, v]) => v != null)
      .sort(([a], [b]) => (a < b ? -1 : 1))
      .map(([, v]) => v as number);
    if (series.length < 5) continue;
    out.push({
      code: it.code,
      name: it.name ?? '',
      etfCount: it.etf_count ?? 1,
      members: it.member_codes ?? [],
      ...analyzeMarginSeries(series),
      latestDate: Object.keys(it.values).sort().slice(-1)[0] ?? '',
    });
  }
  return out.sort((x, y) => y.latest - x.latest);
};

// 行业融资余额信号：与宽基指数同一套 MA3/连续 3 日口径，直接复用父组件已加载的行业两融数据
const computeIndustryMarginSignals = (resp: PublicFundIndustryMarginResponse): MarginSignal[] => {
  const out: MarginSignal[] = [];
  for (const ind of resp.industries) {
    const values = resp.values[ind] ?? {};
    const series = Object.entries(values)
      .filter(([, v]) => v != null)
      .sort(([a], [b]) => (a < b ? -1 : 1))
      .map(([, v]) => v as number);
    if (series.length < 5) continue;
    out.push({
      code: ind,
      name: ind,
      etfCount: 1,
      members: [],
      ...analyzeMarginSeries(series),
      latestDate: Object.keys(values).sort().slice(-1)[0] ?? '',
    });
  }
  return out.sort((x, y) => y.latest - x.latest);
};

// 信号卡片（通用）：chip 数字口径 metric —— MA3 卡=MA3 较前一日差值；连续日卡=当日余额变化
// borderClass 由看板按方向语义（redWhen）下发；onChipClick 提供时 chip 可点击（定位到网格行）
// flipColor：负相关口径（ETF）配色翻转——下降=红、上升=绿（行业正相关保持 上升=红、下降=绿）
const MarginSignalCard: React.FC<{
  title: string;
  hint: string;
  list: MarginSignal[];
  tone: 'down' | 'up';
  metric: 'ma3' | 'daily';
  borderClass: string;
  onChipClick?: (s: MarginSignal) => void;
  flipColor?: boolean;
}> = ({ title, hint, list, tone, metric, borderClass, onChipClick, flipColor }) => {
  const metricOf = (s: MarginSignal) => (metric === 'ma3' ? s.ma3Diff : s.chg);
  const upCls = flipColor ? 'border-emerald-500/30 bg-emerald-500/5' : 'border-red-500/30 bg-red-500/5';
  const downCls = flipColor ? 'border-red-500/30 bg-red-500/5' : 'border-emerald-500/30 bg-emerald-500/5';
  const upClsDual = flipColor ? 'border-emerald-500/60 bg-emerald-500/20' : 'border-red-500/60 bg-red-500/20';
  const downClsDual = flipColor ? 'border-red-500/60 bg-red-500/20' : 'border-emerald-500/60 bg-emerald-500/20';
  const numCls = (v: number) =>
    v > 0
      ? flipColor ? 'text-emerald-400' : 'text-red-400'
      : flipColor ? 'text-red-400' : 'text-emerald-400';
  return (
    <div className={`rounded-lg border px-3 py-2 ${borderClass}`}>
      <div className="mb-1.5 flex items-baseline justify-between">
        <span className="text-xs font-medium text-foreground">
          {title}
          <span className="ml-1 font-mono text-tertiary-text">({list.length})</span>
        </span>
        <span className="text-[10px] text-tertiary-text">{hint}</span>
      </div>
      {list.length === 0 ? (
        <div className="py-1 text-[11px] text-tertiary-text">无</div>
      ) : (
        <div className="flex flex-wrap gap-1">
          {list.map((s) => {
            const v = metricOf(s);
            // 双信号确认：MA3 方向与连续 3 日方向同时出现 → chip 底色加重
            const dual =
              tone === 'down'
                ? s.ma3Dir === 'down' && s.consec <= -3
                : s.ma3Dir === 'up' && s.consec >= 3;
            const head =
              s.etfCount > 1
                ? `${s.name}（${s.etfCount} 只 ETF）\n成员：${s.members.length > 0 ? s.members.join('、') : '—'}`
                : s.name;
            return (
              <span
                key={s.code}
                title={`${head}
最新余额 ${s.latest.toFixed(2)} 亿${s.chg != null ? `（${s.chg > 0 ? '+' : ''}${s.chg.toFixed(2)} 亿${s.chgPct != null ? ` / ${s.chgPct > 0 ? '+' : ''}${s.chgPct.toFixed(2)}%` : ''}）` : ''}${metric === 'ma3' ? ` · MA3 ${v != null ? `${v > 0 ? '+' : ''}${v.toFixed(2)}` : '—'} 亿/日${s.ma3DiffPct != null ? `（${s.ma3DiffPct > 0 ? '+' : ''}${s.ma3DiffPct.toFixed(2)}%）` : ''}` : ''}${s.consec !== 0 ? ` · 连续${Math.abs(s.consec)}日${s.consec > 0 ? '上升' : '下降'}` : ''}${dual ? ' · 双信号确认' : ''}`}
                className={`inline-flex max-w-[180px] items-baseline gap-1 rounded border px-1.5 py-0.5 text-[11px] ${
                  dual
                    ? tone === 'down' ? downClsDual : upClsDual
                    : tone === 'down' ? downCls : upCls
                }${onChipClick ? ' cursor-pointer transition hover:brightness-125' : ''}`}
                onClick={onChipClick ? () => onChipClick(s) : undefined}
              >
                <span className="truncate text-foreground">{s.name}</span>
                {s.etfCount > 1 && <span className="font-mono text-tertiary-text">×{s.etfCount}</span>}
                {v != null && (
                  <span className={`font-mono ${numCls(v)}`}>
                    {v > 0 ? '+' : ''}
                    {v.toFixed(2)}
                  </span>
                )}
              </span>
            );
          })}
        </div>
      )}
    </div>
  );
};

// 信号看板（通用）：MA3 转降/转升 + 连续 3 日下降/上升 四象限
// redWhen：卡片边框的红色方向（行业正相关→'up' 余额升看多；ETF 负相关→'down' 余额降逆势看多）
// freshOnly：只展示新发信号——MA3 今日转方向（前一日方向不同）、连续升降恰满 3 日
const MarginSignalBoard: React.FC<{
  title: string;
  countLabel: string;
  signals: MarginSignal[];
  latestDate: string;
  redWhen: 'up' | 'down';
  corrNote: string;
  onChipClick?: (s: MarginSignal) => void;
  freshOnly?: boolean;
}> = ({ title, countLabel, signals, latestDate, redWhen, corrNote, onChipClick, freshOnly }) => {
  const ma3Down = signals.filter((s) => s.ma3Dir === 'down' && (!freshOnly || s.prevMa3Dir !== 'down'));
  const ma3Up = signals.filter((s) => s.ma3Dir === 'up' && (!freshOnly || s.prevMa3Dir !== 'up'));
  const consecDown = freshOnly ? signals.filter((s) => s.consec === -3) : signals.filter((s) => s.consec <= -3);
  const consecUp = freshOnly ? signals.filter((s) => s.consec === 3) : signals.filter((s) => s.consec >= 3);
  const borderOf = (dir: 'up' | 'down') =>
    dir === redWhen ? 'border-red-500/50' : 'border-emerald-500/50';
  return (
    <div className="rounded-lg border border-tertiary-text/10 px-3 py-2">
      <div className="mb-2 flex flex-wrap items-baseline justify-between gap-2">
        <span className="text-xs font-medium text-foreground">
          {title}
          <span className="ml-2 text-[11px] font-normal text-tertiary-text">
            {signals.length} {countLabel} · 最新交易日 <span className="font-mono">{latestDate}</span> · 悬停查看明细
          </span>
        </span>
        <span className="text-[10px] text-tertiary-text">
          {corrNote} · chip 数字：MA3 卡为 3 日均值较前一日差值、连续日卡为当日余额变化（亿）· 深色底 chip = 双信号同时出现
        </span>
      </div>
      <div className="grid grid-cols-1 gap-2 md:grid-cols-2">
        <MarginSignalCard title="MA3 转降" hint={freshOnly ? 'MA3 今日由升/平转降 · 数字为 MA3 日差' : '3 日平均余额向下 · 数字为 MA3 日差'} list={ma3Down} tone="down" metric="ma3" borderClass={borderOf('down')} onChipClick={onChipClick} flipColor={redWhen === 'down'} />
        <MarginSignalCard title="连续 3 日下降" hint={freshOnly ? '原始余额连降恰满 3 天' : '原始余额连降 ≥3 天'} list={consecDown} tone="down" metric="daily" borderClass={borderOf('down')} onChipClick={onChipClick} flipColor={redWhen === 'down'} />
        <MarginSignalCard title="MA3 转升" hint={freshOnly ? 'MA3 今日由降/平转升 · 数字为 MA3 日差' : '3 日平均余额向上 · 数字为 MA3 日差'} list={ma3Up} tone="up" metric="ma3" borderClass={borderOf('up')} onChipClick={onChipClick} flipColor={redWhen === 'down'} />
        <MarginSignalCard title="连续 3 日上升" hint={freshOnly ? '原始余额连升恰满 3 天' : '原始余额连升 ≥3 天'} list={consecUp} tone="up" metric="daily" borderClass={borderOf('up')} onChipClick={onChipClick} flipColor={redWhen === 'down'} />
      </div>
    </div>
  );
};

// 风格比值曲线（两指数收盘比值，观察风格轮动）：仅 ETF 两融「全部」Tab 下展示。
// 模块级缓存 5 分钟，按「分子|分母」指数对分键（创业板/红利、科创50/红利共用一套组件）。
const _STYLE_RATIO_STALE_MS = 5 * 60_000;
const styleRatioCacheMap: Record<string, { resp: PublicFundStyleRatioResponse; ts: number }> = {};

// 指数 PE 估值缓存（ts_code → 数据；null=后端确认不支持），跨面板共享避免重复请求
const indexPeCacheMap: Record<string, IndexPeBasicItem | null> = {};
// 指数 PE 历史序列缓存（ts_code → { YYYY-MM-DD → [pe_ttm, 全史分位%] }），供 tooltip 按日查询
const indexPeSeriesCacheMap: Record<string, Record<string, [number, number]>> = {};

// 蛋卷基金估值快照缓存（面板代码 → 数据；null=蛋卷也没有），tushare 不支持的指数（中概互联等）走这里
const indexPeDjCacheMap: Record<string, IndexPeDjItem | null> = {};
// 面板指数代码 → 蛋卷 index_code 映射
const DJ_INDEX_CODE_MAP: Record<string, string> = {
  'H30533.CSI': 'CSIH30533', // 中概互联50
  'H11136.CNI': 'CSIH11136', // 中国互联网
};

// 日期归一化：兼容 YYYYMMDD / YYYY-MM-DD
const normDate = (s: string): string =>
  s.includes('-') ? s : `${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6, 8)}`;

// PE 序列按日查询：先精确匹配，落空则回退最近一个 ≤8 天前的采样点（蛋卷序列为周频）
const lookupPePoint = (
  m: Record<string, [number, number]> | undefined,
  d: string,
): [number, number] | undefined => {
  if (!m) return undefined;
  if (m[d]) return m[d];
  const target = new Date(d).getTime();
  if (!Number.isFinite(target)) return undefined;
  let best: [number, number] | undefined;
  let bestGap = 8 * 86_400_000;
  for (const k of Object.keys(m)) {
    const gap = target - new Date(k).getTime();
    if (gap >= 0 && gap < bestGap) {
      bestGap = gap;
      best = m[k];
    }
  }
  return best;
};

// 默认视图：近 1 年（按交易日日期推算起点），完整数据仍可滚轮缩放查看
// 泛化版 windowViewOf：按任意年数推算视图窗口（起点=最早满足 cutoff 的交易日，终点=最新）
const windowViewOf = (dates: string[], years: number): { s: number; e: number } | null => {
  const n = dates.length;
  if (n < 2) return null;
  const last = dates[n - 1];
  const iso = normDate(last);
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return null;
  d.setFullYear(d.getFullYear() - years);
  const cutoff = d.toISOString().slice(0, 10);
  let s = dates.findIndex((x) => normDate(x) >= cutoff);
  if (s < 0) s = 0;
  return { s, e: n - 1 };
};
const defaultViewOf = (dates: string[]): { s: number; e: number } | null =>
  windowViewOf(dates, 1);

type StyleRatioPanelProps = {
  title: string; // 展示名，如「创业板指 / 中证红利」
  nameA: string; // 分子指数简称
  nameB: string; // 分母指数简称
  codeA?: string; // 分子指数 ts_code（默认 399006.SZ）
  codeB?: string; // 分母指数 ts_code（默认 000922.CSI）
  note?: string; // 策略说明（如切换阈值）
  refLines?: [number, number, string, string] | null; // [阈值高, 阈值低, 高标签, 低标签]，null=不画横线
  quantileLines?: boolean; // 按全量数据在分位处画参考线（默认 5% / 95%）
  quantileLevels?: [number, number]; // 自定义分位水平（0~1），如 [0.10, 0.90]
  showRollPct?: boolean; // 是否显式展示 3 年滚动分位（右轴副曲线 + tooltip 条目），默认不展示
  dropMarks?: boolean; // 是否标注单日下跌超 20% 的点位（如 VIX 恐慌跳升日），默认关闭
  lineColor?: string; // 曲线/最新值标注颜色
  onRank?: (key: string, pct1y: number | null, pct3y: number | null) => void; // 上报最新值近 1 年/近 3 年滚动分位（供父容器排序模块）
};

// 底部滚动条（参考港股页 K 线的 ECharts dataZoom slider）：
// 全量数据缩影 + 可拖动窗口 —— 中间拖动=平移、两端拖动=缩放、点击空白=窗口居中跳转
const StyleZoomSlider: React.FC<{
  dates: string[];
  values: (number | null)[];
  total: number;
  color: string;
  view: { s: number; e: number };
  onChange: (v: { s: number; e: number }) => void;
}> = ({ dates, values, total, color, view, onChange }) => {
  const trackRef = useRef<HTMLDivElement>(null);
  const dragRef = useRef<{ mode: 'move' | 'l' | 'r'; x: number; s: number; e: number } | null>(null);

  useEffect(() => {
    const onMove = (ev: PointerEvent) => {
      const d = dragRef.current;
      if (!d) return;
      const w = trackRef.current?.clientWidth || 1;
      const days = Math.round(((ev.clientX - d.x) / w) * (total - 1));
      const minSpan = 20;
      if (d.mode === 'move') {
        const span = d.e - d.s;
        const s = Math.max(0, Math.min(d.s + days, total - 1 - span));
        onChange({ s, e: s + span });
      } else if (d.mode === 'l') {
        const s = Math.max(0, Math.min(d.s + days, d.e - minSpan));
        onChange({ s, e: d.e });
      } else {
        const e = Math.max(d.s + minSpan, Math.min(d.e + days, total - 1));
        onChange({ s: d.s, e });
      }
    };
    const onUp = () => {
      dragRef.current = null;
    };
    window.addEventListener('pointermove', onMove);
    window.addEventListener('pointerup', onUp);
    return () => {
      window.removeEventListener('pointermove', onMove);
      window.removeEventListener('pointerup', onUp);
    };
  }, [total, onChange]);

  // 全量数据缩影折线（null 断开成多段）
  const miniPath = (() => {
    const nums = values.filter((v): v is number => v != null);
    if (!nums.length || total < 2) return '';
    const lo = Math.min(...nums);
    const hi = Math.max(...nums);
    const rng = hi - lo || 1;
    let d = '';
    let pen = false;
    for (let i = 0; i < total; i++) {
      const v = values[i];
      if (v == null) {
        pen = false;
        continue;
      }
      const x = (i / (total - 1)) * 1000;
      const y = 38 - ((v - lo) / rng) * 34;
      d += `${pen ? 'L' : 'M'}${x.toFixed(1)},${y.toFixed(1)} `;
      pen = true;
    }
    return d;
  })();

  const l = (view.s / (total - 1)) * 100;
  const r = (view.e / (total - 1)) * 100;

  return (
    <div
      ref={trackRef}
      className="relative mt-1 h-8 w-full select-none rounded border border-tertiary-text/10 bg-secondary-text/5"
      style={{ cursor: 'ew-resize' }}
      title="拖动窗口平移 · 拖两端缩放 · 点击空白跳转（与主图滚轮缩放/键盘 ←/→ 联动）"
      onPointerDown={(ev) => {
        ev.preventDefault();
        const rect = trackRef.current!.getBoundingClientRect();
        const px = Math.min(rect.width, Math.max(0, ev.clientX - rect.left));
        const rel = px / rect.width;
        const i = Math.round(rel * (total - 1));
        const span = view.e - view.s;
        const leftPx = (view.s / (total - 1)) * rect.width;
        const rightPx = (view.e / (total - 1)) * rect.width;
        const edgePx = 7; // 两端 7px 内视为缩放手柄
        if (i < view.s || i > view.e) {
          // 点击空白：窗口中心对准点击处，并可继续按住拖动
          const s = Math.max(0, Math.min(i - Math.round(span / 2), total - 1 - span));
          onChange({ s, e: s + span });
          dragRef.current = { mode: 'move', x: ev.clientX, s, e: s + span };
        } else if (px - leftPx <= edgePx) {
          dragRef.current = { mode: 'l', x: ev.clientX, s: view.s, e: view.e };
        } else if (rightPx - px <= edgePx) {
          dragRef.current = { mode: 'r', x: ev.clientX, s: view.s, e: view.e };
        } else {
          dragRef.current = { mode: 'move', x: ev.clientX, s: view.s, e: view.e };
        }
      }}
    >
      <svg className="absolute inset-0 h-full w-full" viewBox="0 0 1000 40" preserveAspectRatio="none">
        <path d={miniPath} fill="none" stroke={color} strokeWidth={1.2} opacity={0.4} vectorEffect="non-scaling-stroke" />
      </svg>
      {/* 窗口外两侧遮暗 */}
      <div className="pointer-events-none absolute inset-y-0 left-0 bg-secondary-text/15" style={{ width: `${l}%` }} />
      <div className="pointer-events-none absolute inset-y-0 right-0 bg-secondary-text/15" style={{ width: `${100 - r}%` }} />
      {/* 窗口 filler：左右边框即缩放手柄 */}
      <div
        className="pointer-events-none absolute inset-y-0 cursor-grab active:cursor-grabbing"
        style={{
          left: `${l}%`,
          width: `${Math.max(0.5, r - l)}%`,
          background: `${color}1f`,
          borderLeft: `2px solid ${color}`,
          borderRight: `2px solid ${color}`,
        }}
      />
      {/* 窗口两端日期 */}
      <span className="pointer-events-none absolute left-1 top-0.5 font-mono text-[9px] text-tertiary-text">
        {normDate(dates[view.s] ?? '').slice(2)}
      </span>
      <span className="pointer-events-none absolute right-1 top-0.5 font-mono text-[9px] text-tertiary-text">
        {normDate(dates[view.e] ?? '').slice(2)}
      </span>
    </div>
  );
};

const StyleRatioPanel: React.FC<StyleRatioPanelProps> = ({
  title,
  nameA,
  nameB,
  codeA = '399006.SZ',
  codeB = '000922.CSI',
  note,
  refLines = null,
  quantileLines = false,
  quantileLevels = [0.05, 0.95],
  showRollPct = false,
  dropMarks = false,
  lineColor = '#fb923c',
  onRank,
}) => {
  const cacheKey = `${codeA}|${codeB}`;
  const cached0 = styleRatioCacheMap[cacheKey];
  const [resp, setResp] = useState<PublicFundStyleRatioResponse | null>(
    cached0 ? cached0.resp : null,
  );
  const [isLoading, setIsLoading] = useState(!cached0);

  useEffect(() => {
    const cached = styleRatioCacheMap[cacheKey];
    const stale = cached != null && Date.now() - cached.ts >= _STYLE_RATIO_STALE_MS;
    if (cached && !stale) {
      setResp(cached.resp);
      setIsLoading(false);
      return;
    }
    let alive = true;
    const start = (() => {
      const d = new Date();
      d.setFullYear(d.getFullYear() - 10);
      return d.toISOString().slice(0, 10).replace(/-/g, '');
    })();
    fetchStyleRatio(start, codeA, codeB)
      .then((r) => {
        styleRatioCacheMap[cacheKey] = { resp: r, ts: Date.now() };
        if (alive) {
          setResp(r);
          setIsLoading(false);
        }
      })
      .catch(() => {
        if (alive) setIsLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [cacheKey, codeA, codeB]);

  // 指数 PE 估值（分子/分母能取到的才显示，港股/全球指数后端不返回）；附带历史序列供 tooltip 按日查询
  const [peInfo, setPeInfo] = useState<Record<string, IndexPeBasicItem | null> | null>(null);
  const [peSeries, setPeSeries] = useState<Record<string, Record<string, [number, number]>> | null>(null);
  useEffect(() => {
    const codes = [codeA, codeB];
    const apply = () => {
      setPeInfo(Object.fromEntries(codes.map((c) => [c, indexPeCacheMap[c] ?? null])));
      setPeSeries(
        Object.fromEntries(codes.map((c) => [c, indexPeSeriesCacheMap[c] ?? null])) as Record<
          string,
          Record<string, [number, number]>
        >,
      );
    };
    apply();
    const missing = codes.filter((c) => !(c in indexPeCacheMap));
    if (!missing.length) return;
    let alive = true;
    fetchIndexPeBasic(missing, true)
      .then((r) => {
        for (const it of r.items) indexPeCacheMap[it.ts_code] = it;
        for (const s of r.series ?? []) {
          indexPeSeriesCacheMap[s.ts_code] = Object.fromEntries(
            s.points.map(([d, v, p]) => [normDate(d), [v, p]]),
          );
        }
        for (const c of missing) if (!(c in indexPeCacheMap)) indexPeCacheMap[c] = null;
        if (alive) apply();
      })
      .catch(() => {
        for (const c of missing) indexPeCacheMap[c] = null;
        if (alive) apply();
      });
    return () => {
      alive = false;
    };
  }, [codeA, codeB]);

  // 蛋卷估值快照（中概互联等 tushare 不支持的指数）：PE + 自 begin_at 起的分位（一般约 10 年口径）
  const [peDjInfo, setPeDjInfo] = useState<Record<string, IndexPeDjItem | null> | null>(null);
  useEffect(() => {
    const panelCodes = [codeA, codeB].filter((c) => DJ_INDEX_CODE_MAP[c]);
    if (!panelCodes.length) {
      setPeDjInfo(null);
      return;
    }
    const apply = () => {
      setPeDjInfo(Object.fromEntries(panelCodes.map((c) => [c, indexPeDjCacheMap[c] ?? null])));
    };
    apply();
    const missing = panelCodes.filter((c) => !(c in indexPeDjCacheMap));
    if (!missing.length) return;
    let alive = true;
    fetchIndexPeDj(missing.map((c) => DJ_INDEX_CODE_MAP[c]), true)
      .then((r) => {
        const byDj = Object.fromEntries(r.items.map((it) => [it.index_code, it]));
        for (const c of missing) indexPeDjCacheMap[c] = byDj[DJ_INDEX_CODE_MAP[c]] ?? null;
        for (const s of r.history ?? []) {
          const panelCode = missing.find((c) => DJ_INDEX_CODE_MAP[c] === s.ts_code);
          if (!panelCode) continue;
          indexPeSeriesCacheMap[panelCode] = Object.fromEntries(
            s.points.map(([d, v, p]) => [normDate(String(d)), [Number(v), Number(p)]]),
          );
        }
        if (alive) apply();
      })
      .catch(() => {
        for (const c of missing) indexPeDjCacheMap[c] = null;
        if (alive) apply();
      });
    return () => {
      alive = false;
    };
  }, [codeA, codeB]);

  // 视图窗口（滚轮缩放 / 拖拽平移），默认展示近 1 年；双击切换全量 ↔ 默认
  const [view, setView] = useState<{ s: number; e: number } | null>(
    cached0 ? defaultViewOf(cached0.resp.dates) : null,
  );
  const chartWrapRef = useRef<HTMLDivElement>(null);
  const viewRef = useRef<{ s: number; e: number } | null>(null);
  viewRef.current = view;
  const dragRef = useRef<{ x: number; s: number; e: number } | null>(null);
  const respRef = useRef(resp);
  respRef.current = resp;

  useEffect(() => {
    if (!resp) return;
    setView(defaultViewOf(resp.dates));
  }, [resp]);

  // 滚轮缩放：以鼠标横向位置为锚点缩放时间窗口（下滚展示更大范围 / 上滚放大细节）
  useEffect(() => {
    const el = chartWrapRef.current;
    const r = respRef.current;
    if (!el || !r || r.dates.length < 2) return;
    const n = r.dates.length;
    const handler = (ev: WheelEvent) => {
      ev.preventDefault();
      const cur = viewRef.current ?? { s: 0, e: n - 1 };
      const span = cur.e - cur.s;
      const factor = ev.deltaY > 0 ? 1.2 : 1 / 1.2;
      let newSpan = Math.round(span * factor);
      if (newSpan >= n - 1) {
        setView({ s: 0, e: n - 1 });
        return;
      }
      newSpan = Math.max(20, newSpan);
      const rect = el.getBoundingClientRect();
      const relX = Math.min(1, Math.max(0, (ev.clientX - rect.left) / rect.width));
      const anchor = cur.s + span * relX;
      let s = Math.round(anchor - newSpan * relX);
      s = Math.max(0, Math.min(s, n - 1 - newSpan));
      setView({ s, e: s + newSpan });
    };
    el.addEventListener('wheel', handler, { passive: false });
    return () => el.removeEventListener('wheel', handler);
  }, [resp, isLoading]);

  // 拖拽平移：按住左右拖动时间窗口
  useEffect(() => {
    const move = (ev: MouseEvent) => {
      const d = dragRef.current;
      const r = respRef.current;
      if (!d || !r) return;
      const span = d.e - d.s;
      const w = chartWrapRef.current?.clientWidth || 1;
      const days = Math.round((-(ev.clientX - d.x) / w) * span);
      let s = d.s + days;
      s = Math.max(0, Math.min(s, r.dates.length - 1 - span));
      setView({ s, e: s + span });
    };
    const up = () => {
      dragRef.current = null;
    };
    window.addEventListener('mousemove', move);
    window.addEventListener('mouseup', up);
    return () => {
      window.removeEventListener('mousemove', move);
      window.removeEventListener('mouseup', up);
    };
  }, []);

  // 键盘 ←/→ 平移视图窗口（每次移动当前跨度的 20%）
  const shiftView = (dir: 1 | -1) => {
    const r = respRef.current;
    if (!r || r.dates.length < 2) return;
    const n = r.dates.length;
    const cur = viewRef.current ?? defaultViewOf(r.dates) ?? { s: 0, e: n - 1 };
    const span = cur.e - cur.s;
    const step = Math.max(1, Math.round(span * 0.2));
    let s = cur.s + dir * step;
    s = Math.max(0, Math.min(s, n - 1 - span));
    setView({ s, e: s + span });
  };

  // 上报最新比值在近 1 年与近 3 年滚动窗口的分位（供父容器按「两者均值」升序排列各面板）
  // 注：不使用全量历史分位参与排序——趋势资产（如伦敦金）的全量分位会被长周期上涨趋势
  // 的「起点效应」系统性抬高，混入趋势信息而非周期位置信息，短滚动窗口对择时更有效
  useEffect(() => {
    if (!resp || !onRank) return;
    const m = resp.ratio.length;
    const lastVal = resp.ratio[m - 1];
    const lastDate = new Date(normDate(resp.dates[m - 1]));
    const pctOf = (yearsBack: number): number | null => {
      if (lastVal == null || Number.isNaN(lastDate.getTime())) return null;
      const d = new Date(normDate(resp.dates[m - 1]));
      d.setFullYear(d.getFullYear() - yearsBack);
      const cutoff = d.toISOString().slice(0, 10);
      const vals: number[] = [];
      for (let i = 0; i < m; i++) {
        if (resp.ratio[i] != null && normDate(resp.dates[i]) >= cutoff) vals.push(resp.ratio[i] as number);
      }
      if (!vals.length) return null;
      return (vals.reduce((acc, v) => acc + (v <= lastVal ? 1 : 0), 0) / vals.length) * 100;
    };
    onRank(cacheKey, pctOf(1), pctOf(3));
  }, [resp, cacheKey, onRank]);

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载风格比值曲线…
      </div>
    );
  }
  if (!resp || resp.dates.length < 2) return null;

  const n = resp.ratio.length;
  // 每日比值在全量数据中的历史分位（升序 + 二分上界，count(<=v)/n）
  const sortedRatios = resp.ratio.filter((v): v is number => v != null).sort((a, b) => a - b);
  const pctRank = resp.ratio.map((v) => {
    if (v == null) return null;
    let lo = 0;
    let hi = sortedRatios.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (sortedRatios[mid] <= v) lo = mid + 1;
      else hi = mid;
    }
    return (lo / sortedRatios.length) * 100;
  });
  // 滚动 3 年分位曲线：每个时点与自身过去 3 年的窗口比较（count(<=v)/窗口长度）
  // 趋势资产（如伦敦金）的全量分位被长周期上涨的「起点效应」系统性抬高，滚动窗口更贴近周期位置
  const ROLL_MS = 3 * 365.25 * 86400000;
  const tsArr = resp.dates.map((d) => new Date(normDate(d)).getTime());
  const rollPct: (number | null)[] = new Array(n).fill(null);
  {
    const winVals: number[] = []; // 有序窗口值
    let ws = 0;
    const lowerBound = (arr: number[], v: number) => {
      let lo = 0;
      let hi = arr.length;
      while (lo < hi) {
        const mid = (lo + hi) >> 1;
        if (arr[mid] < v) lo = mid + 1;
        else hi = mid;
      }
      return lo;
    };
    for (let i = 0; i < n; i++) {
      // 淘汰超出 3 年窗口的旧值（按时间序推进）
      while (ws < i && tsArr[i] - tsArr[ws] > ROLL_MS) {
        const ov = resp.ratio[ws];
        if (ov != null) winVals.splice(lowerBound(winVals, ov), 1);
        ws++;
      }
      const v = resp.ratio[i];
      if (v != null) {
        const k = lowerBound(winVals, v); // 窗口内 <= v 的旧值个数
        winVals.splice(k, 0, v);
        rollPct[i] = ((k + 1) / winVals.length) * 100;
      }
    }
  }
  const data = resp.dates.map((d, i) => ({
    date: d,
    ratio: resp.ratio[i],
    aPct: resp.a_pct[i],
    bPct: resp.b_pct[i],
    pctile: pctRank[i],
    rollPct: rollPct[i],
    idx: i,
  }));
  const latest = resp.ratio[n - 1];
  // 分位分级高亮：<5% 红色加粗（极端低位），5~10% 浅红（低位预警）
  const pctStyle = (p: number | null | undefined) => {
    if (p == null) return undefined;
    if (p < 5) return { color: '#ef4444', fontWeight: 700 };
    if (p < 10) return { color: '#f87171' };
    return undefined;
  };
  // 当前值在近 1/3/5/10 年窗口的分位（基于全量数据计算）
  const winPcts =
    latest != null && !Number.isNaN(new Date(normDate(resp.dates[n - 1])).getTime())
      ? [1, 3, 5, 10].map((y) => {
          const d = new Date(normDate(resp.dates[n - 1]));
          d.setFullYear(d.getFullYear() - y);
          const cutoff = d.toISOString().slice(0, 10);
          const vals: number[] = [];
          for (let i = 0; i < n; i++) {
            if (resp.ratio[i] != null && normDate(resp.dates[i]) >= cutoff) vals.push(resp.ratio[i] as number);
          }
          if (!vals.length) return null;
          const cnt = vals.reduce((acc, v) => acc + (v <= (latest as number) ? 1 : 0), 0);
          return { y, pct: (cnt / vals.length) * 100 };
        })
        .filter((x): x is { y: number; pct: number } => x != null)
      : [];
  const viewS = view?.s ?? 0;
  const viewE = view?.e ?? n - 1;
  const viewData = data.slice(viewS, viewE + 1);
  const dft = defaultViewOf(resp.dates) ?? { s: 0, e: n - 1 };
  const atDefault = view != null && view.s === dft.s && view.e === dft.e;
  const zoomed = !atDefault;
  // 区间统计跟随当前视图窗口
  const wFirst = viewData.find((d) => d.ratio != null)?.ratio;
  const wLast = [...viewData].reverse().find((d) => d.ratio != null)?.ratio;
  const chgPct = wFirst != null && wLast != null ? (wLast / wFirst - 1) * 100 : null;
  const ratios = viewData.map((d) => d.ratio).filter((v): v is number => v != null);
  const hi = ratios.length ? Math.max(...ratios) : 0;
  const lo = ratios.length ? Math.min(...ratios) : 0;
  const hiIdx = viewData.findIndex((d) => d.ratio === hi);
  const loIdx = viewData.findIndex((d) => d.ratio === lo);
  // 单日暴跌点位：比值较前一交易日跌幅超 20%（对应 VIX 恐慌跳升日，如 2020-03、2024-08-05）
  const crashMarks: { i: number; drop: number }[] = [];
  if (dropMarks) {
    for (let i = 1; i < n; i++) {
      const a = resp.ratio[i - 1];
      const b = resp.ratio[i];
      if (a == null || b == null || !a) continue;
      const chg = b / a - 1;
      if (chg <= -0.2) crashMarks.push({ i, drop: -chg * 100 });
    }
  }
  // 视图窗口内跌幅最大的 5 个点显示数值标签，其余只画红点（全量 26 年有 ~77 个点，全标会拥挤）
  const viewCrashes = crashMarks.filter((m) => m.i >= viewS && m.i <= viewE);
  const labeledCrash = new Set(
    [...viewCrashes].sort((a, b) => b.drop - a.drop).slice(0, 5).map((m) => m.i),
  );
  // 前高：从当前值往前数最近的一个「高峰」——到该点后比值又回落 ≥5% 才确认（zigzag 摆动法），
  // 即最近一个已确认的摆动高点；5% 阈值过滤日常小幅波动造成的假峰
  const SWING_PCT = 0.05;
  let prevHigh: { i: number; v: number } | null = null;
  {
    let dir: 'up' | 'down' = 'up'; // up=正在寻找高峰 / down=高峰已确认、正在寻找低点
    let hiI = -1;
    let hiV = -Infinity;
    let loV = Infinity;
    for (let i = 0; i < n; i++) {
      const v = resp.ratio[i];
      if (v == null) continue;
      if (dir === 'up') {
        if (v > hiV) {
          hiV = v;
          hiI = i;
        } else if (v <= hiV * (1 - SWING_PCT)) {
          prevHigh = { i: hiI, v: hiV }; // 高峰确认：其后回落已超 5%
          dir = 'down';
          loV = v;
        }
      } else if (v < loV) {
        loV = v;
      } else if (v >= loV * (1 + SWING_PCT)) {
        dir = 'up'; // 低点确认，开始寻找下一个高峰
        hiV = v;
        hiI = i;
      }
    }
  }
  const prevHighBroken = prevHigh != null && latest != null && latest >= prevHigh.v;
  const prevHighNear =
    !prevHighBroken && prevHigh != null && latest != null && latest >= prevHigh.v * 0.95;
  // 全量数据分位参考线（线性插值，与 numpy percentile 同口径）
  const quantileOf = (sorted: number[], p: number): number | null => {
    const m = sorted.length;
    if (!m) return null;
    const k = (m - 1) * p;
    const f = Math.floor(k);
    return sorted[f] + (sorted[Math.min(f + 1, m - 1)] - sorted[f]) * (k - f);
  };
  const sortedAll = quantileLines
    ? resp.ratio.filter((v): v is number => v != null).sort((a, b) => a - b)
    : [];
  const [qLoLvl, qHiLvl] = quantileLevels;
  const q5 = quantileLines ? quantileOf(sortedAll, qLoLvl) : null;
  const q95 = quantileLines ? quantileOf(sortedAll, qHiLvl) : null;
  // 可选阈值参考线（如 0.75/0.35）；并入 domain，上下各留 ~7% 空间容纳竖放标签
  const [refHi, refLo, refHiLabel, refLoLabel] = refLines ?? [null, null, '', ''];
  const domMin =
    Math.min(lo, ...(refLo != null ? [refLo] : []), ...(q5 != null ? [q5] : [])) * 0.93;
  const domMax =
    Math.max(hi, ...(refHi != null ? [refHi] : []), ...(q95 != null ? [q95] : [])) * 1.07;
  // 极值标签：竖放在峰上/谷下（天然避开曲线），贴近左右缘时水平内移防出界
  const spanLen = Math.max(1, viewData.length - 1);
  const extremeLabelDx = (idx: number) => {
    const rel = idx / spanLen;
    return rel > 0.85 ? -60 : rel < 0.15 ? 60 : 0;
  };
  const hiLabelDx = extremeLabelDx(hiIdx);
  const loLabelDx = extremeLabelDx(loIdx);
  // 最新值标签：按曲线进入末端的方向垂直避让（升势文字放上方、跌势放下方），贴近上下缘时反向
  const lastPrev = n >= 2 ? resp.ratio[n - 2] : null;
  const lastRising = latest != null && lastPrev != null ? latest >= lastPrev : true;
  const relLast = latest != null ? (latest - domMin) / (domMax - domMin) : 0.5;
  const lastDy0 = lastRising ? -12 : 12;
  const lastDy =
    latest != null && ((lastRising && relLast > 0.85) || (!lastRising && relLast < 0.15))
      ? -lastDy0
      : lastDy0;

  return (
    <div className="rounded-lg border border-tertiary-text/10 px-3 py-2">
      <div className="mb-1 flex flex-col gap-0.5">
        <div className="flex flex-wrap items-baseline justify-between gap-2">
          <span className="text-xs font-medium text-foreground">
            <span style={{ color: lineColor }}>
              {title}
            </span>
            <span className="ml-2 text-[11px] font-normal text-tertiary-text">
              最新 <span className="font-mono">{latest?.toFixed(4)}</span>
              {prevHigh && latest != null && (
                <span
                  className="ml-1 whitespace-nowrap"
                  style={
                    prevHighNear || prevHighBroken
                      ? { color: '#ef4444', fontWeight: 700 }
                      : undefined
                  }
                >
                  · 前高 <span className="font-mono">{prevHigh.v.toFixed(3)}</span>
                  （{resp.dates[prevHigh.i].slice(2)}）
                  {prevHighBroken ? '，已突破' : '，相差 '}
                  {!prevHighBroken && (
                    <span className="font-mono">
                      {((latest / prevHigh.v - 1) * 100).toFixed(1)}%
                    </span>
                  )}
                </span>
              )}
              {chgPct != null && (
                <>
                  {' '}· 区间{' '}
                  <span
                    className="font-mono"
                    style={
                      chgPct > 20
                        ? { color: '#ef4444', fontWeight: 700 }
                        : chgPct < -20
                          ? { color: '#22c55e', fontWeight: 700 }
                          : undefined
                    }
                  >
                    {chgPct > 0 ? '+' : ''}
                    {chgPct.toFixed(1)}%
                  </span>
                </>
              )}{' '}
              · 区间高 <span className="font-mono">{hi.toFixed(3)}</span>（
              {viewData[hiIdx]?.date}）低 <span className="font-mono">{lo.toFixed(3)}</span>（
              {viewData[loIdx]?.date}）
              {peInfo &&
                [codeA, codeB].map((c, i) => {
                  const dj = peDjInfo?.[c];
                  const it = dj ? { pe_ttm: dj.pe, pct: dj.pe_pct } : peInfo[c];
                  if (!it?.pe_ttm) return null;
                  return (
                    <span key={c} className="whitespace-nowrap">
                      {' '}· {i === 0 ? nameA : nameB} PE{' '}
                      <span className="font-mono">{it.pe_ttm.toFixed(1)}</span>
                      {it.pct != null && (
                        <>
                          （{dj ? '近10年分位' : '分位'}{' '}
                          <span className="font-mono" style={pctStyle(it.pct)}>
                            {it.pct.toFixed(it.pct < 1 ? 1 : 0)}%
                          </span>
                          ）
                        </>
                      )}
                    </span>
                  );
                })}
            </span>
          </span>
          {zoomed && (
            <span className="text-[10px] text-tertiary-text">
              视图 <span className="font-mono">{data[viewS]?.date.slice(2)} ~ {data[viewE]?.date.slice(2)}</span>
              <button
                type="button"
                className="ml-1 text-secondary-text underline decoration-dotted hover:text-foreground"
                onClick={() => setView(dft)}
              >
                回近 1 年
              </button>
            </span>
          )}
        </div>
        <div className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-0.5">
          <span className="text-[10px] text-tertiary-text">
            比值升 = {nameA} 占优，降 = {nameB} 占优{note ? ` · ${note}` : ''} · 数据{' '}
            <span className="font-mono" style={{ color: lineColor }}>
              {resp.start_date} ~ {resp.latest_date}
            </span>
            （默认近 1 年，双击全量；点击右上分位年份可框选对应区间）
          </span>
          {winPcts.length > 0 && (
            <span className="text-xs font-medium text-foreground">
              当前值分位
              {winPcts.map((w) => {
                const win = windowViewOf(resp.dates, w.y);
                const active = view != null && win != null && view.s === win.s && view.e === win.e;
                return (
                  <button
                    key={w.y}
                    type="button"
                    className={`ml-1.5 whitespace-nowrap ${
                      active
                        ? 'underline decoration-solid underline-offset-2'
                        : 'cursor-pointer hover:underline decoration-dotted underline-offset-2'
                    }`}
                    onClick={() => win && setView(win)}
                    title={`框选近 ${w.y} 年视图（与滚轮缩放/底部滚动条联动）`}
                  >
                    {w.y}年{' '}
                    <span className="font-mono" style={pctStyle(w.pct)}>
                      {w.pct.toFixed(1)}%
                    </span>
                  </button>
                );
              })}
            </span>
          )}
        </div>
      </div>
      <div
        ref={chartWrapRef}
        tabIndex={0}
        className={zoomed ? 'cursor-grab outline-none active:cursor-grabbing' : 'outline-none'}
        onKeyDown={(ev) => {
          if (ev.key === 'ArrowLeft') {
            ev.preventDefault();
            shiftView(-1);
          } else if (ev.key === 'ArrowRight') {
            ev.preventDefault();
            shiftView(1);
          }
        }}
        onMouseDown={(ev) => {
          if (!zoomed) return;
          ev.preventDefault();
          dragRef.current = { x: ev.clientX, s: viewS, e: viewE };
        }}
        onDoubleClick={() => setView(atDefault ? { s: 0, e: n - 1 } : dft)}
        title="滚轮缩放 · 按住拖动平移 · 双击切换全量/近 1 年 · 键盘 ←/→ 平移（点击图表聚焦后生效）· 底部滚动条可拖动"
      >
        <ResponsiveContainer width="100%" height={170}>
          <LineChart data={viewData} margin={{ top: 6, right: 12, bottom: 0, left: 0 }}>          <XAxis
            dataKey="date"
            tick={{ fontSize: 10, fill: '#888' }}
            tickFormatter={(v: string) => v.slice(2, 7)}
            minTickGap={40}
          />
          <YAxis
            width={58}
            domain={[domMin, domMax]}
            tick={{ fontSize: 10, fill: '#888' }}
            tickFormatter={(v: number) => v.toFixed(2)}
          />
          <Tooltip
            cursor={{ stroke: '#666', strokeDasharray: '3 3' }}
            content={({ active, payload, label }) => {
              if (!active || !payload?.length) return null;
              const row = (payload[0]?.payload ?? {}) as {
                ratio?: number | null;
                aPct?: number | null;
                bPct?: number | null;
                pctile?: number | null;
                rollPct?: number | null;
                idx?: number;
              };
              // 较前一交易日差值（涨红跌绿）
              const prev = row.idx != null && row.idx > 0 ? resp.ratio[row.idx - 1] : null;
              const diff = row.ratio != null && prev != null ? row.ratio - prev : null;
              const diffPct = diff != null && prev ? (diff / prev) * 100 : null;
              const diffColor = diff == null || diff === 0 ? '#aaa' : diff > 0 ? '#ef4444' : '#22c55e';
              return (
                <div
                  style={{
                    background: '#1a1a2e',
                    border: '1px solid #2a2a3e',
                    borderRadius: 4,
                    fontSize: 12,
                    padding: '6px 10px',
                  }}
                >
                  <div style={{ color: '#ddd', marginBottom: 2 }}>{label}</div>
                  <div style={{ color: lineColor }}>
                    比值 {row.ratio != null ? row.ratio.toFixed(4) : '--'}
                    {row.pctile != null && (
                      <span style={{ color: '#aaa', fontSize: 11 }}>
                        {' '}· 历史分位{' '}
                        <span style={pctStyle(row.pctile) ?? undefined}>
                          {row.pctile.toFixed(1)}%
                        </span>
                      </span>
                    )}
                    {showRollPct && row.rollPct != null && (
                      <span style={{ color: '#aaa', fontSize: 11 }}>
                        {' '}· 3年滚动分位{' '}
                        <span style={pctStyle(row.rollPct) ?? undefined}>
                          {row.rollPct.toFixed(1)}%
                        </span>
                      </span>
                    )}
                  </div>
                  {diff != null && (
                    <div style={{ color: diffColor, fontSize: 11 }}>
                      较前日 {diff > 0 ? '+' : ''}
                      {diff.toFixed(4)}
                      {diffPct != null && `（${diffPct > 0 ? '+' : ''}${diffPct.toFixed(2)}%）`}
                    </div>
                  )}
                  <div style={{ color: '#aaa', fontSize: 11 }}>
                    {nameA}{' '}
                    <span
                      style={{
                        color:
                          row.aPct == null || row.aPct === 0 ? '#aaa' : row.aPct > 0 ? '#ef4444' : '#22c55e',
                      }}
                    >
                      {row.aPct != null ? `${row.aPct > 0 ? '+' : ''}${row.aPct.toFixed(2)}%` : '--'}
                    </span>
                    {' · '}
                    {nameB}{' '}
                    <span
                      style={{
                        color:
                          row.bPct == null || row.bPct === 0 ? '#aaa' : row.bPct > 0 ? '#ef4444' : '#22c55e',
                      }}
                    >
                      {row.bPct != null ? `${row.bPct > 0 ? '+' : ''}${row.bPct.toFixed(2)}%` : '--'}
                    </span>
                  </div>
                  {(() => {
                    // 当日 PE 及全史分位（A股指数=日频全史；蛋卷指数=周频近10年，取最近采样点）
                    if (!peSeries) return null;
                    const d = String(label ?? '');
                    const entries = [codeA, codeB]
                      .map((c, i) => ({ it: lookupPePoint(peSeries[c], d), label: i === 0 ? nameA : nameB }))
                      .filter((e) => e.it != null);
                    if (!entries.length) return null;
                    return (
                      <div style={{ color: '#aaa', fontSize: 11, marginTop: 2 }}>
                        {entries.map((e, i) => (
                          <span key={e.label}>
                            {i > 0 && ' · '}
                            {e.label} PE{' '}
                            <span style={{ color: '#ddd', fontFamily: 'monospace' }}>{e.it![0].toFixed(1)}</span>
                            {e.it![1] != null && (
                              <>
                                {' '}（分位{' '}
                                <span style={pctStyle(e.it![1])}>{e.it![1].toFixed(0)}%</span>）
                              </>
                            )}
                          </span>
                        ))}
                      </div>
                    );
                  })()}
                </div>
              );
            }}
          />
          {q5 != null && (
            <ReferenceLine
              y={q5}
              stroke="#94a3b8"
              strokeDasharray="6 4"
              label={{ value: `${Math.round(qLoLvl * 100)}% 分位 ${q5.toFixed(3)}`, position: 'insideBottomLeft', fill: '#94a3b8', fontSize: 10 }}
            />
          )}
          {q95 != null && (
            <ReferenceLine
              y={q95}
              stroke="#c084fc"
              strokeDasharray="6 4"
              label={{ value: `${Math.round(qHiLvl * 100)}% 分位 ${q95.toFixed(3)}`, position: 'insideTopLeft', fill: '#c084fc', fontSize: 10 }}
            />
          )}
          {/* 前高信息已改为图表上方文字描述（头部「前高 x.xxx（yy-mm-dd），相差 x.x%」），不再画参考线 */}
          {refHi != null && (
            <ReferenceLine
              y={refHi}
              stroke="#f87171"
              strokeDasharray="4 4"
              label={{ value: refHiLabel, position: 'insideTopRight', fill: '#f87171', fontSize: 10 }}
            />
          )}
          {refLo != null && (
            <ReferenceLine
              y={refLo}
              stroke="#22d3ee"
              strokeDasharray="4 4"
              label={{ value: refLoLabel, position: 'insideBottomRight', fill: '#22d3ee', fontSize: 10 }}
            />
          )}
          {/* 视图窗口内极值点显式标注数值（高=红 / 低=绿，跟随窗口缩放平移变化） */}
          {ratios.length > 0 && viewData[hiIdx] && (
            <ReferenceDot
              x={viewData[hiIdx].date}
              y={hi}
              r={2.5}
              fill="#f87171"
              isFront
              label={{
                value: `高 ${hi.toFixed(3)}（${viewData[hiIdx]?.date.slice(2)}）`,
                position: 'top',
                dx: hiLabelDx,
                fill: '#f87171',
                fontSize: 10,
                fontWeight: 700,
              }}
            />
          )}
          {ratios.length > 0 && viewData[loIdx] && (
            <ReferenceDot
              x={viewData[loIdx].date}
              y={lo}
              r={2.5}
              fill="#4ade80"
              isFront
              label={{
                value: `低 ${lo.toFixed(3)}（${viewData[loIdx]?.date.slice(2)}）`,
                position: 'bottom',
                dx: loLabelDx,
                fill: '#4ade80',
                fontSize: 10,
                fontWeight: 700,
              }}
            />
          )}
          {/* 单日暴跌点位（跌幅 >20%，VIX 恐慌跳升日）：红点标注，窗口内跌幅最大的 5 个显示标签 */}
          {viewCrashes.map((m) => {
            const d = data[m.i];
            if (!d || d.ratio == null) return null;
            const labeled = labeledCrash.has(m.i);
            return (
              <ReferenceDot
                key={m.i}
                x={d.date}
                y={d.ratio}
                r={labeled ? 3 : 2.2}
                fill="#ef4444"
                isFront
                label={
                  labeled
                    ? {
                        value: `↓${m.drop.toFixed(1)}%（${d.date.slice(2)}）`,
                        position: 'top',
                        dx: extremeLabelDx(m.i - viewS),
                        fill: '#ef4444',
                        fontSize: 10,
                        fontWeight: 700,
                      }
                    : undefined
                }
              />
            );
          })}
          {/* 曲线末端显式标注最新比值（末点不在视图内时隐藏） */}
          {viewE >= n - 1 && latest != null && (
            <ReferenceDot
              x={data[n - 1].date}
              y={latest}
              r={2.5}
              fill={lineColor}
              isFront
              label={{
                value: latest.toFixed(4),
                position: 'left',
                dy: lastDy,
                fill: lineColor,
                fontSize: 10,
                fontWeight: 700,
              }}
            />
          )}
          <Line
            type="monotone"
            dataKey="ratio"
            stroke={lineColor}
            strokeWidth={1.6}
            dot={false}
            isAnimationActive={false}
          />
          {/* 滚动 3 年分位副曲线（右轴 0-100%）：仅按需展示（如黄金等趋势资产） */}
          {showRollPct && (
            <>
              <YAxis
                yAxisId="roll"
                orientation="right"
                width={34}
                domain={[0, 100]}
                ticks={[0, 50, 100]}
                tick={{ fontSize: 9, fill: '#777' }}
                tickFormatter={(v: number) => `${v}%`}
              />
              <Line
                yAxisId="roll"
                type="monotone"
                dataKey="rollPct"
                stroke="#94a3b8"
                strokeDasharray="4 3"
                strokeWidth={1.2}
                dot={false}
                isAnimationActive={false}
              />
            </>
          )}
        </LineChart>
      </ResponsiveContainer>
      </div>
      {/* 底部滚动条：全量缩影 + 拖动窗口平移/缩放（参考港股 K 线 dataZoom slider） */}
      {n >= 30 && view != null && (
        <StyleZoomSlider
          dates={resp.dates}
          values={resp.ratio}
          total={n}
          color={lineColor}
          view={view}
          onChange={setView}
        />
      )}
    </div>
  );
};

// 宽基指数融资余额信号：独立拉合并明细（不随网格合并方式切换），5 分钟模块级缓存
// onChipClick：点击宽基 chip → 父组件切换底部折线图到该宽基并滚动定位
const MarginSignalPanel: React.FC<{ onChipClick?: (s: MarginSignal) => void }> = ({ onChipClick }) => {
  const [signals, setSignals] = useState<MarginSignal[] | null>(
    marginSignalCache ? marginSignalCache.resp : null,
  );
  const [isLoading, setIsLoading] = useState(!marginSignalCache);

  useEffect(() => {
    const cached = marginSignalCache;
    const stale = cached != null && Date.now() - cached.ts >= _SIGNAL_STALE_MS;
    if (cached && !stale) {
      setSignals(cached.resp);
      setIsLoading(false);
      return;
    }
    let alive = true;
    fetchEtfMargin(30, true)
      .then((r) => {
        const s = computeMarginSignals(r.items);
        marginSignalCache = { resp: s, ts: Date.now() };
        if (alive) {
          setSignals(s);
          setIsLoading(false);
        }
      })
      .catch(() => {
        if (alive) setIsLoading(false);
      });
    return () => {
      alive = false;
    };
  }, []);

  if (isLoading) {
    return (
      <div className="flex items-center py-3 text-xs text-secondary-text">
        <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
        加载宽基指数融资余额信号…
      </div>
    );
  }
  if (!signals || signals.length === 0) return null;
  return (
    <MarginSignalBoard
      title="宽基指数融资余额信号"
      countLabel="个宽基指数"
      signals={signals}
      latestDate={signals[0]?.latestDate ?? ''}
      redWhen="down"
      corrNote="ETF 两融与指数负相关：余额下降 = 逆势看多（抄底观察），余额上升 = 获利/顺势确认"
      onChipClick={onChipClick}
    />
  );
};

// 行业融资余额信号：直接复用父组件已加载的行业两融数据（随 Tab 5 分钟重拉节奏刷新）
// 点击 chip 定位到下方网格中的行业行
const IndustryMarginSignalPanel: React.FC<{
  data: PublicFundIndustryMarginResponse;
  onLocate?: (industry: string) => void;
}> = ({ data, onLocate }) => {
  // 行业卡片只展示新发信号：MA3 今日转降/转升，或连续升降恰满 3 日
  const signals = useMemo(() => {
    const all = computeIndustryMarginSignals(data);
    return all.filter(
      (s) =>
        (s.ma3Dir === 'down' && s.prevMa3Dir !== 'down') ||
        (s.ma3Dir === 'up' && s.prevMa3Dir !== 'up') ||
        s.consec === -3 ||
        s.consec === 3,
    );
  }, [data]);
  if (signals.length === 0) return null;
  return (
    <MarginSignalBoard
      title="行业融资余额信号"
      countLabel="个行业"
      signals={signals}
      latestDate={signals[0]?.latestDate ?? ''}
      redWhen="up"
      corrNote="行业两融与行业指数正相关：余额上升 = 顺势看多确认，余额下降 = 资金离场"
      onChipClick={onLocate ? (s) => onLocate(s.name) : undefined}
      freshOnly
    />
  );
};

// A 股总市值看板（中证全指蜡烛图，近 10 年）：固定在风格比值面板最上方
type MvKlineRow = {
  date: string;
  open: number;
  high: number;
  low: number;
  close: number;
  mv: number | null;
  pe: number | null;
};

const MV_DRAW_LINES_KEY = 'mv-board-draw-lines-v1';

const AshareMvBoard: React.FC = () => {
  const [rows, setRows] = useState<MvKlineRow[] | null>(null);
  const [error, setError] = useState(false);
  // 画线：模式开关 + 已画线段（localStorage 持久化，跨刷新保留）；删线模式点击单条删除
  const [drawMode, setDrawMode] = useState(false);
  const [deleteLineMode, setDeleteLineMode] = useState(false);
  const [drawLines, setDrawLines] = useState<DrawLine[]>(() => {
    try {
      const raw = localStorage.getItem(MV_DRAW_LINES_KEY);
      return raw ? (JSON.parse(raw) as DrawLine[]) : [];
    } catch {
      return [];
    }
  });

  const persistDrawLines = (next: DrawLine[]) => {
    try {
      localStorage.setItem(MV_DRAW_LINES_KEY, JSON.stringify(next));
    } catch {
      /* ignore */
    }
  };

  const addDrawLine = (line: DrawLine) => {
    setDrawLines((prev) => {
      const next = [...prev, line];
      persistDrawLines(next);
      return next;
    });
  };
  const removeDrawLine = (index: number) => {
    setDrawLines((prev) => {
      const next = prev.filter((_, i) => i !== index);
      persistDrawLines(next);
      return next;
    });
  };
  const clearDrawLines = () => {
    if (!window.confirm(`确定清除全部 ${drawLines.length} 条画线？清除后不可恢复。`)) return;
    setDrawLines([]);
    setDeleteLineMode(false);
    try {
      localStorage.removeItem(MV_DRAW_LINES_KEY);
    } catch {
      /* ignore */
    }
  };

  useEffect(() => {
    let alive = true;
    // 近 20 年：起点按当前日期回推
    const end = new Date();
    const start = new Date(end);
    start.setFullYear(start.getFullYear() - 20);
    const fmt = (d: Date) => d.toISOString().slice(0, 10);
    fetchAshareMvKline(fmt(start), fmt(end))
      .then((resp) => {
        if (alive) {
          setRows(
            (resp.points ?? []).map((p) => ({
              date: p.date,
              open: p.open,
              high: p.high,
              low: p.low,
              close: p.close,
              mv: p.mv,
              pe: p.pe,
            })),
          );
        }
      })
      .catch(() => {
        if (alive) setError(true);
      });
    return () => {
      alive = false;
    };
  }, []);

  // 统计：最新总市值 / 峰值 / 距峰值回撤 / 区间涨幅（基于总市值序列，2011-08 起）
  const stats = useMemo(() => {
    if (!rows?.length) return null;
    const withMv = rows.filter((r) => r.mv != null);
    if (!withMv.length) return null;
    const latest = withMv[withMv.length - 1];
    const peak = withMv.reduce((a, b) => (b.mv! > a.mv! ? b : a), withMv[0]);
    const first = withMv[0];
    return {
      latestMv: latest.mv!,
      latestPe: latest.pe,
      peakMv: peak.mv!,
      peakDate: peak.date,
      drawdown: ((latest.mv! / peak.mv! - 1) * 100),
      totalChg: first.mv! > 0 ? (latest.mv! / first.mv! - 1) * 100 : null,
      firstDate: first.date,
    };
  }, [rows]);

  // tooltip 附加行：与数据对齐的「总市值 · PE」
  const tooltipExtra = useMemo(
    () =>
      rows?.map(
        (r) =>
          r.mv != null
            ? `总市值 <b>${r.mv.toFixed(2)}</b> 万亿${r.pe != null ? `&nbsp;&nbsp;PE <b>${r.pe.toFixed(1)}</b>` : ''}`
            : null,
      ) ?? undefined,
    [rows],
  );

  // 全历史收盘价 90% 分位（水平参考线）
  const quantiles = useMemo(() => {
    if (!rows?.length) return null;
    const sorted = rows
      .map((r) => r.close)
      .filter((v): v is number => v != null)
      .sort((a, b) => a - b);
    if (!sorted.length) return null;
    const q = (p: number) => {
      const k = (sorted.length - 1) * p;
      const f = Math.floor(k);
      return sorted[f] + (sorted[Math.min(f + 1, sorted.length - 1)] - sorted[f]) * (k - f);
    };
    return { p90: q(0.9) };
  }, [rows]);

  // 近 20 年主要底部的 PE 平均值（zigzag 摆动法：回撤/反弹 ≥15% 才确认峰谷，与风格比值前高算法同思路）
  const bottomPeAvg = useMemo(() => {
    if (!rows?.length) return null;
    const closes = rows.map((r) => r.close);
    const n = closes.length;
    const SWING = 0.15;
    const pivots: Array<{ i: number; t: 'H' | 'L' }> = [];
    let extremeI = 0;
    let trend: 'U' | 'D' | null = null;
    for (let i = 1; i < n; i++) {
      const chg = closes[i] / closes[extremeI] - 1;
      if (trend === null) {
        if (chg >= SWING) { pivots.push({ i: extremeI, t: 'L' }); trend = 'U'; extremeI = i; }
        else if (chg <= -SWING) { pivots.push({ i: extremeI, t: 'H' }); trend = 'D'; extremeI = i; }
        else if (closes[i] > closes[extremeI]) extremeI = i;
      } else if (trend === 'U') {
        if (closes[i] > closes[extremeI]) extremeI = i;
        else if (chg <= -SWING) { pivots.push({ i: extremeI, t: 'H' }); trend = 'D'; extremeI = i; }
      } else {
        if (closes[i] < closes[extremeI]) extremeI = i;
        else if (chg >= SWING) { pivots.push({ i: extremeI, t: 'L' }); trend = 'U'; extremeI = i; }
      }
    }
    if (trend !== 'U') pivots.push({ i: extremeI, t: 'L' });
    const pes: number[] = [];
    for (const p of pivots) {
      // 排除过近（<60 日）尚未确认的底；PE 数据 2011-08 起，此前底部无 PE 自动跳过
      if (p.t !== 'L' || p.i > n - 60) continue;
      const row = rows[p.i];
      if (row?.pe != null) pes.push(row.pe);
    }
    if (!pes.length) return null;
    return pes.reduce((a, b) => a + b, 0) / pes.length;
  }, [rows]);

  // 默认展示近 3 年：按日期计算 dataZoom 初始起点（可手动缩放回看全量 20 年）
  const initialStartPct = useMemo(() => {
    if (!rows?.length) return 0;
    const cutoff = new Date();
    cutoff.setFullYear(cutoff.getFullYear() - 3);
    const first3 = rows.findIndex((r) => new Date(r.date) >= cutoff);
    if (first3 <= 0) return 0;
    return Math.min(100, Math.round((first3 / rows.length) * 100));
  }, [rows]);

  if (error) return null;
  return (
    <Card
      title="A股总市值走势（近 20 年，中证全指）"
      extra={
        <div className="flex items-center gap-2">
          <Button
            size="xsm"
            variant={drawMode ? 'primary' : 'outline'}
            onClick={() => {
              setDrawMode((v) => !v);
              setDeleteLineMode(false);
            }}
          >
            {drawMode ? '完成画线' : '画线'}
          </Button>
          {drawLines.length > 0 && (
            <>
              <Button
                size="xsm"
                variant={deleteLineMode ? 'danger' : 'danger-subtle'}
                onClick={() => {
                  setDeleteLineMode((v) => !v);
                  setDrawMode(false);
                }}
              >
                {deleteLineMode ? '退出删线' : '删线'}
              </Button>
              <Button size="xsm" variant="danger-subtle" onClick={clearDrawLines}>
                清除 {drawLines.length} 条
              </Button>
            </>
          )}
        </div>
      }
    >
      {stats && (
        <div className="mb-1 flex flex-wrap items-baseline gap-x-4 gap-y-1 text-xs">
          <span className="text-secondary-text">
            最新总市值{' '}
            <span className="font-mono font-medium" style={{ color: '#2dd4bf' }}>
              {stats.latestMv.toFixed(2)} 万亿
            </span>
            {stats.latestPe != null && (
              <span className="ml-1 text-tertiary-text">PE {stats.latestPe.toFixed(1)}</span>
            )}
            {stats.latestPe != null && bottomPeAvg != null && (
              <span className="ml-2 text-tertiary-text">
                底部PE均值 <span className="font-mono">{bottomPeAvg.toFixed(1)}</span>
                {(() => {
                  const diff = (stats.latestPe / bottomPeAvg - 1) * 100;
                  return (
                    <span
                      className="ml-1 font-mono"
                      style={{ color: diff > 0 ? '#fb923c' : '#22c55e' }}
                    >
                      距均值 {diff > 0 ? '+' : ''}
                      {diff.toFixed(0)}%
                    </span>
                  );
                })()}
              </span>
            )}
          </span>
          <span className="text-secondary-text">
            峰值{' '}
            <span className="font-mono">
              {stats.peakMv.toFixed(2)} 万亿（{stats.peakDate.slice(0, 7)}）
            </span>
            <span className="ml-1 font-mono" style={{ color: '#f87171' }}>
              距峰值 {stats.drawdown > 0 ? '+' : ''}
              {stats.drawdown.toFixed(1)}%
            </span>
          </span>
          {stats.totalChg != null && (
            <span className="text-secondary-text">
              {stats.firstDate.slice(0, 7)} 至今{' '}
              <span className="font-mono font-medium" style={{ color: stats.totalChg > 0 ? '#ef4444' : '#22c55e' }}>
                {stats.totalChg > 0 ? '+' : ''}
                {stats.totalChg.toFixed(0)}%
              </span>
            </span>
          )}
        </div>
      )}
      {drawMode && (
        <div className="mb-1 text-tertiary-text text-xs">在图上点击两个点画一条线，可连续画多段</div>
      )}
      {deleteLineMode && (
        <div className="mb-1 text-tertiary-text text-xs">点击图中要删除的线（红色加粗），可连续删多条</div>
      )}
      {rows ? (
        <CandlestickMiniChart
          data={rows.map((r) => ({ date: r.date, price: r.close, open: r.open, high: r.high, low: r.low }))}
          height={280}
          initialStart={initialStartPct}
          tooltipExtra={tooltipExtra}
          drawMode={drawMode}
          drawLines={drawLines}
          onDrawLine={addDrawLine}
          deleteMode={deleteLineMode}
          onDeleteLine={removeDrawLine}
          refLines={
            quantiles
              ? [{ value: quantiles.p90, label: `90%分位 ${quantiles.p90.toFixed(0)}`, color: '#fb923c', labelSide: 'top' }]
              : undefined
          }
        />
      ) : (
        <div className="flex items-center justify-center py-12 text-secondary-text">
          <Loader2 className="mr-2 h-4 w-4 animate-spin" />
          加载 A 股总市值 K 线…
        </div>
      )}
      <p className="text-secondary-text mt-1 text-xs">
        蜡烛 = 中证全指日 K 线（MA20），红涨绿跌；默认展示近 3 年，可拖动缩放回看 20 年全量。悬停查看当日总市值与 PE。总市值口径 ≈ 全 A 剔除 ST/上市不满 3 个月的次新股；总市值/PE 自 2011-08 起（此前无该数据），90% 分位横线按全历史收盘价计算，底部 PE 均值 = 回撤 ≥15% 确认的主要底部的 PE 平均
      </p>
    </Card>
  );
};

// 全市场平均维持担保比例面板（担保比例 tab）：担保物总价值 / 两融债务，中证数据每日披露。
// 高=杠杆缓冲垫厚（可加杠杆），低=杠杆风险逼近 130% 平仓警戒线；2012-09-27 起有数据。
// 叠加：线性回归趋势线 + ±2σ 上/下轨通道（左轴）、上证指数收盘（右轴）
const SH_CLOSE_CACHE: Record<string, number> = {}; // YYYY-MM-DD → 上证收盘
let shCloseReady: Promise<void> | null = null;

const loadShClose = (): Promise<void> => {
  if (!shCloseReady) {
    shCloseReady = fetchIndexClose('000001.SH', '20120901')
      .then((resp) => {
        for (let i = 0; i < resp.dates.length; i++) SH_CLOSE_CACHE[resp.dates[i]] = resp.closes[i];
      })
      .catch(() => {
        shCloseReady = null; // 允许重试
      });
  }
  return shCloseReady;
};

const MarginRatioPanel: React.FC = () => {
  const [points, setPoints] = useState<MarginMktRatioPoint[] | null>(null);
  const [error, setError] = useState(false);
  const [shVersion, setShVersion] = useState(0); // 上证指数缓存就绪信号

  useEffect(() => {
    let alive = true;
    fetchMarginMktRatio()
      .then((resp) => {
        if (alive) setPoints(resp.points);
      })
      .catch(() => {
        if (alive) setError(true);
      });
    loadShClose().then(() => {
      if (alive) setShVersion((v) => v + 1);
    });
    return () => {
      alive = false;
    };
  }, []);

  // 线性回归趋势线 + ±2σ 通道（全史 OLS）+ 上证指数按日对齐（右轴）
  const channel = useMemo(() => {
    if (!points?.length) return null;
    const n = points.length;
    const ys = points.map((p) => p.ratio);
    const meanI = (n - 1) / 2;
    const meanY = ys.reduce((s, v) => s + v, 0) / n;
    let num = 0;
    let den = 0;
    for (let i = 0; i < n; i++) {
      num += (i - meanI) * (ys[i] - meanY);
      den += (i - meanI) ** 2;
    }
    const b = den ? num / den : 0;
    const a = meanY - b * meanI;
    const trend = ys.map((_, i) => a + b * i);
    const resids = ys.map((v, i) => v - trend[i]).sort((x, y) => x - y);
    // 上轨 = 趋势线 + 残差 97% 分位；下轨 = 趋势线 + 残差 1% 分位
    const upperOffset = resids[Math.floor((n - 1) * 0.97)];
    const lowerOffset = resids[Math.floor((n - 1) * 0.01)];
    const upper = trend.map((t) => t + upperOffset);
    const lower = trend.map((t) => t + lowerOffset);
    const sh = points.map((p) => SH_CLOSE_CACHE[p.date] ?? null);
    return { trend, upper, lower, sh };
  }, [points, shVersion]);

  // 统计：最新比例 + 全史分位 + 区间极值（日期）+ 相对趋势线偏离/分位/距轨道
  const stats = useMemo(() => {
    if (!points?.length) return null;
    const ratios = points.map((p) => p.ratio);
    const latest = points[points.length - 1];
    const sorted = [...ratios].sort((a, b) => a - b);
    let lo = 0;
    let hi = sorted.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (sorted[mid] <= latest.ratio) lo = mid + 1;
      else hi = mid;
    }
    const min = sorted[0];
    const max = sorted[sorted.length - 1];
    const base = {
      latest,
      pct: (lo / sorted.length) * 100,
      min,
      minDate: points[ratios.indexOf(min)].date,
      max,
      maxDate: points[ratios.indexOf(max)].date,
    };
    if (!channel) return base;
    const m = points.length;
    const latestDev = latest.ratio - channel.trend[m - 1];
    const devs = points.map((p, i) => p.ratio - channel.trend[i]).sort((x, y) => x - y);
    let lo2 = 0;
    let hi2 = devs.length;
    while (lo2 < hi2) {
      const mid = (lo2 + hi2) >> 1;
      if (devs[mid] <= latestDev) lo2 = mid + 1;
      else hi2 = mid;
    }
    return {
      ...base,
      latestTrend: channel.trend[m - 1],
      latestDev,
      devPct: (lo2 / devs.length) * 100,
      latestUpper: channel.upper[m - 1],
      latestLower: channel.lower[m - 1],
      latestSh: channel.sh[m - 1] ?? null,
    };
  }, [points, channel]);

  // 可见窗口（dataZoom 缩放联动）：null 表示默认窗口（近 1.5 年，与图表 initialStart 一致）
  const [visible, setVisible] = useState<[number, number] | null>(null);
  const onVisibleRangeChange = useCallback((s: number, e: number) => {
    setVisible((prev) => (prev && prev[0] === s && prev[1] === e ? prev : [s, e]));
  }, []);

  // 默认可见窗口起点 = 近 1.5 年（最近交易日往前推 18 个月的首个交易日下标）
  const defaultStartIdx = useMemo(() => {
    if (!points?.length) return 0;
    const from = new Date(points[points.length - 1].date);
    from.setMonth(from.getMonth() - 18);
    const fromStr = from.toISOString().slice(0, 10);
    const idx = points.findIndex((p) => p.date >= fromStr);
    return idx >= 0 ? idx : 0;
  }, [points]);

  // 可见窗口统计（对齐参考图顶部卡片口径）：相对趋势线/分位、可见区间分位、距下轨、极端时段
  const visibleStats = useMemo(() => {
    if (!points?.length || !channel) return null;
    const n = points.length;
    const si = Math.max(0, Math.min(visible?.[0] ?? defaultStartIdx, n - 1));
    const ei = Math.max(si, Math.min(visible?.[1] ?? n - 1, n - 1));
    const ratios = points.map((p) => p.ratio);
    const devs = points.map((p, i) => p.ratio - channel.trend[i]);
    const vr = ratios.slice(si, ei + 1);
    const vd = devs.slice(si, ei + 1);
    const latestRatio = vr[vr.length - 1];
    const latestDev = vd[vd.length - 1];
    const pctOf = (arr: number[], v: number) => {
      const sorted = [...arr].sort((a, b) => a - b);
      let lo = 0;
      let hi = sorted.length;
      while (lo < hi) {
        const mid = (lo + hi) >> 1;
        if (sorted[mid] <= v) lo = mid + 1;
        else hi = mid;
      }
      return { pct: (lo / sorted.length) * 100, min: sorted[0], max: sorted[sorted.length - 1] };
    };
    const devS = pctOf(vd, latestDev);
    const ratioS = pctOf(vr, latestRatio);
    // 极端时段：连续跌破下轨 / 升破上轨的段数
    let belowSegs = 0;
    let aboveSegs = 0;
    let inBelow = false;
    let inAbove = false;
    for (let i = si; i <= ei; i++) {
      const isBelow = ratios[i] < channel.lower[i];
      const isAbove = ratios[i] > channel.upper[i];
      if (isBelow && !inBelow) belowSegs++;
      if (isAbove && !inAbove) aboveSegs++;
      inBelow = isBelow;
      inAbove = isAbove;
    }
    return {
      si,
      ei,
      latestRatio,
      latestDev,
      devPct: devS.pct,
      ratioPct: ratioS.pct,
      ratioMin: ratioS.min,
      ratioMax: ratioS.max,
      belowSegs,
      aboveSegs,
      latestTrend: channel.trend[ei],
      latestLower: channel.lower[ei],
      latestUpper: channel.upper[ei],
      latestDate: points[ei]?.date ?? '',
    };
  }, [points, channel, visible, defaultStartIdx]);

  // 极端时段区域背景：升破上轨 → 绿色背景；跌破下轨 → 红色背景（全史连续段）
  const extremeAreas = useMemo(() => {
    if (!points?.length || !channel) return undefined;
    const areas: { from: string; to: string; color: string }[] = [];
    let cur: { from: string; to: string; color: string } | null = null;
    let curKind: 'above' | 'below' | null = null;
    for (let i = 0; i < points.length; i++) {
      const kind: 'above' | 'below' | null =
        points[i].ratio > channel.upper[i] ? 'above' : points[i].ratio < channel.lower[i] ? 'below' : null;
      if (kind !== curKind) {
        if (cur) areas.push(cur);
        cur = kind
          ? {
              from: points[i].date,
              to: points[i].date,
              color: kind === 'above' ? 'rgba(34, 197, 94, 0.14)' : 'rgba(239, 68, 68, 0.14)',
            }
          : null;
        curKind = kind;
      } else if (cur && kind) {
        cur.to = points[i].date;
      }
    }
    if (cur) areas.push(cur);
    return areas.length ? areas : undefined;
  }, [points, channel]);

  // 极端点位标注（随可见窗口动态变化）：每个突破段的极值都标注——
  // 升破上轨段取段内最高点（绿色字体，上标），跌破下轨段取段内最低点（红色字体，下标）；
  // 窗口内无突破段时回退标注全局最高/最低点
  const extremePoints = useMemo(() => {
    if (!points?.length || !channel) return undefined;
    const n = points.length;
    const si = Math.max(0, Math.min(visible?.[0] ?? defaultStartIdx, n - 1));
    const ei = Math.max(si, Math.min(visible?.[1] ?? n - 1, n - 1));
    const pts: { x: string; y: number; label: string; color: string; position: 'top' | 'bottom'; offset?: [number, number] }[] = [];
    let i = si;
    while (i <= ei) {
      const isAbove = points[i].ratio > channel.upper[i];
      const isBelow = points[i].ratio < channel.lower[i];
      if (!isAbove && !isBelow) {
        i++;
        continue;
      }
      const kind = isAbove ? 'above' : 'below';
      let extI = i;
      let end = i;
      for (let j = i; j <= ei; j++) {
        const inSeg = kind === 'above' ? points[j].ratio > channel.upper[j] : points[j].ratio < channel.lower[j];
        if (!inSeg) break;
        end = j;
        if (kind === 'above' ? points[j].ratio > points[extI].ratio : points[j].ratio < points[extI].ratio) extI = j;
      }
      pts.push({
        x: points[extI].date,
        y: points[extI].ratio,
        label: `${points[extI].ratio.toFixed(2)}%`,
        color: kind === 'above' ? '#22c55e' : '#ef4444',
        position: kind === 'above' ? 'top' : 'bottom',
      });
      i = end + 1;
    }
    if (!pts.length) {
      // 回退：无突破段时标窗口全局最高/最低
      let hiI = si;
      let loI = si;
      for (let k = si; k <= ei; k++) {
        if (points[k].ratio > points[hiI].ratio) hiI = k;
        if (points[k].ratio < points[loI].ratio) loI = k;
      }
      if (hiI !== loI) {
        pts.push({ x: points[hiI].date, y: points[hiI].ratio, label: `${points[hiI].ratio.toFixed(2)}%`, color: '#ef4444', position: 'top' });
        pts.push({ x: points[loI].date, y: points[loI].ratio, label: `${points[loI].ratio.toFixed(2)}%`, color: '#10b981', position: 'bottom' });
      }
    }
    // 临近（<15 个交易日）的同色极值点只展示最极端的一个：升破段取更高值、跌破段取更低值
    const dateIndex = new Map(points.map((p, k) => [p.date, k]));
    const filtered: typeof pts = [];
    for (const p of pts) {
      const idx = dateIndex.get(p.x) ?? 0;
      const prev = filtered[filtered.length - 1];
      if (prev && prev.color === p.color && idx - (dateIndex.get(prev.x) ?? 0) < 15) {
        const keepNew = p.color === '#22c55e' ? p.y >= prev.y : p.y <= prev.y;
        if (keepNew) filtered[filtered.length - 1] = p;
      } else {
        filtered.push(p);
      }
    }
    return filtered.length ? filtered : undefined;
  }, [points, channel, visible, defaultStartIdx]);

  // 图上标注曲线最新值（与顶部「最新担保比例」卡片同口径，取可见窗口末端点）
  const chartMarkPoints = useMemo(() => {
    if (!points?.length || !visibleStats) return extremePoints;
    const latest = points[visibleStats.ei];
    if (!latest) return extremePoints;
    const others = (extremePoints ?? []).filter((p) => p.x !== latest.date);
    // 贴近上缘时标签放下方，避免被画布裁剪
    const span = visibleStats.ratioMax - visibleStats.ratioMin;
    const nearTop = span > 0 && (visibleStats.latestRatio - visibleStats.ratioMin) / span > 0.9;
    return [
      ...others,
      {
        x: latest.date,
        y: latest.ratio,
        label: `${latest.ratio.toFixed(2)}%`,
        color: '#38bdf8',
        position: (nearTop ? 'bottom' : 'top') as 'top' | 'bottom',
        offset: [-8, 0] as [number, number],
      },
    ];
  }, [points, visibleStats, extremePoints]);

  // tooltip 附加行（对齐参考图数据结构）：趋势线 / 偏离趋势线 / 下轨-上轨 / 上证收盘（值+涨跌%）
  const tooltipExtra = useMemo(
    () =>
      points?.map((p, i) => {
        const rows: string[] = [];
        const row = (label: string, valueHtml: string) =>
          rows.push(
            `<div style="display:flex;justify-content:space-between;gap:18px;font-family:monospace;font-size:10px;line-height:1.7"><span style="color:#94a3b8">${label}</span><span>${valueHtml}</span></div>`,
          );
        if (channel) {
          const t = channel.trend[i];
          const dev = p.ratio - t;
          row('趋势线', `<b>${t.toFixed(2)}</b>`);
          row(
            '偏离趋势线',
            `<b style="color:${dev >= 0 ? '#ef4444' : '#10b981'}">${dev >= 0 ? '+' : ''}${dev.toFixed(2)}</b>`,
          );
          row('下轨 / 上轨', `<b>${channel.lower[i].toFixed(1)} / ${channel.upper[i].toFixed(1)}</b>`);
        }
        const sh = SH_CLOSE_CACHE[p.date];
        if (sh != null) {
          const shPrev = i > 0 ? SH_CLOSE_CACHE[points[i - 1].date] : null;
          const shChg = shPrev != null && shPrev !== 0 ? ((sh - shPrev) / shPrev) * 100 : null;
          row(
            '上证收盘',
            `<b style="color:#fde68a">${sh.toFixed(2)}</b>${
              shChg != null
                ? `&nbsp;<span style="color:${shChg >= 0 ? '#ef4444' : '#10b981'}">${shChg >= 0 ? '+' : ''}${shChg.toFixed(2)}%</span>`
                : ''
            }`,
          );
        }
        return rows.length ? rows.join('') : null;
      }) ?? undefined,
    [points, channel, shVersion],
  );

  // 附加曲线：趋势线 / 上轨 / 下轨（左轴）+ 上证指数（右轴）
  const extraLines: MiniExtraLine[] | undefined =
    points && channel
      ? [
          { name: '趋势线', values: channel.trend, color: '#f472b6', width: 1.2, dashed: true },
          { name: '上轨', values: channel.upper, color: '#94a3b8', width: 1, dashed: true },
          { name: '下轨', values: channel.lower, color: '#94a3b8', width: 1, dashed: true },
          { name: '上证指数', values: channel.sh, color: '#fde68a', width: 1, yAxisIndex: 1 },
        ]
      : undefined;

  if (error) {
    return <EmptyState title="担保比例数据加载失败" description="后端 /market/margin-mkt-ratio 请求异常，请稍后重试" />;
  }
  // 图表数据数组引用稳定：随缩放联动重渲染时不触发图表 option 重建（否则打断滑块拖动手势）
  const chartData = useMemo(() => points?.map((p) => ({ date: p.date, price: p.ratio })) ?? [], [points]);
  return (
    <Card title="全市场平均维持担保比例（2012 年至今，中证数据）">
      {stats ? (
        <div className="mb-2 flex flex-wrap gap-2 text-xs">
          {[
            {
              label: '最新担保比例',
              value: (
                <span className="font-mono text-lg font-bold" style={{ color: '#38bdf8' }}>
                  {(visibleStats?.latestRatio ?? stats.latest.ratio).toFixed(2)}%
                </span>
              ),
              sub: `${(visibleStats?.latestDate ?? stats.latest.date).slice(0, 10)} · 全史分位 ${stats.pct.toFixed(1)}%`,
            },
            ...(visibleStats
              ? [
                  {
                    label: '相对趋势线',
                    value: (
                      <span
                        className="font-mono text-lg font-bold"
                        style={{ color: visibleStats.latestDev >= 0 ? '#ef4444' : '#10b981' }}
                      >
                        {visibleStats.latestDev >= 0 ? '+' : ''}
                        {visibleStats.latestDev.toFixed(2)} 点
                      </span>
                    ),
                    sub: `${visibleStats.latestDate.slice(0, 10)}，趋势线 ${visibleStats.latestTrend.toFixed(1)}`,
                  },
                  {
                    label: '相对趋势线分位',
                    value: (
                      <span className="font-mono text-lg font-bold" style={{ color: '#e2e8f0' }}>
                        {visibleStats.devPct.toFixed(1)}%
                      </span>
                    ),
                    sub: `可见范围内，${
                      visibleStats.devPct < 20
                        ? '偏离带下轨附近'
                        : visibleStats.devPct > 80
                          ? '偏离带上轨附近'
                          : '偏离处于中性区间'
                    }`,
                  },
                  {
                    label: '可见区间分位',
                    value: (
                      <span className="font-mono text-lg font-bold" style={{ color: '#e2e8f0' }}>
                        {visibleStats.ratioPct.toFixed(1)}%
                      </span>
                    ),
                    sub: `${visibleStats.ratioMin.toFixed(1)} ~ ${visibleStats.ratioMax.toFixed(1)}`,
                  },
                  {
                    label: '距下轨',
                    value: (
                      <span className="font-mono text-lg font-bold" style={{ color: '#e2e8f0' }}>
                        +{(visibleStats.latestRatio - visibleStats.latestLower).toFixed(2)} 点
                      </span>
                    ),
                    sub: `上轨 ${visibleStats.latestUpper.toFixed(1)}`,
                  },
                  {
                    label: '极端时段',
                    value: (
                      <span className="font-mono text-lg font-bold" style={{ color: '#e2e8f0' }}>
                        {visibleStats.belowSegs + visibleStats.aboveSegs} 段
                      </span>
                    ),
                    sub: `${visibleStats.belowSegs} 段跌破下轨，${visibleStats.aboveSegs} 段升破上轨`,
                  },
                ]
              : []),
          ].map((card) => (
            <div key={card.label} className="min-w-[140px] flex-1 rounded-md border border-white/10 bg-black/20 px-3 py-2">
              <div className="text-[10px] text-tertiary-text">{card.label}</div>
              <div className="mt-0.5">{card.value}</div>
              <div className="mt-0.5 text-[10px] text-tertiary-text">{card.sub}</div>
            </div>
          ))}
        </div>
      ) : null}
      {points ? (
        <>
          <div className="mb-1 flex flex-wrap items-center gap-x-3 gap-y-0.5 text-[10px] text-secondary-text">
            <span><span className="mr-1 inline-block h-[2px] w-4 align-middle" style={{ background: '#38bdf8' }} />担保比例(左轴)</span>
            <span><span className="mr-1 inline-block h-[2px] w-4 align-middle" style={{ background: '#f472b6' }} />趋势线</span>
            <span><span className="mr-1 inline-block h-[2px] w-4 align-middle" style={{ background: '#94a3b8' }} />上轨/下轨</span>
            <span><span className="mr-1 inline-block h-[2px] w-4 align-middle" style={{ background: '#fde68a' }} />上证指数(右轴)</span>
            <span><span className="mr-1 inline-block h-2.5 w-3 rounded-sm align-middle" style={{ background: 'rgba(34, 197, 94, 0.35)' }} />升破上轨</span>
            <span><span className="mr-1 inline-block h-2.5 w-3 rounded-sm align-middle" style={{ background: 'rgba(239, 68, 68, 0.35)' }} />跌破下轨</span>
          </div>
          <CandlestickMiniChart
            lineMode
            lineLabel="平均担保比例"
            onVisibleRangeChange={onVisibleRangeChange}
            lineColor="#38bdf8"
            extraLines={extraLines}
            markAreas={extremeAreas}
            markPoints={chartMarkPoints}
            data={chartData}
            height={300}
            initialStart={(defaultStartIdx / Math.max(1, points.length - 1)) * 100}
            tooltipExtra={tooltipExtra}
          />
        </>
      ) : (
        <div className="flex items-center justify-center py-12 text-secondary-text">
          <Loader2 className="mr-2 h-4 w-4 animate-spin" />
          加载担保比例序列…
        </div>
      )}
      <p className="text-secondary-text mt-1 text-xs">
        平均维持担保比例 = 全市场信用账户担保物总价值 / 融资融券债务（中证数据每日披露，tushare margin_mkt_d）。比例越高说明杠杆持仓的
        安全缓冲越厚，越低说明担保品对债务的覆盖趋紧；130% 为平仓警戒线（历史最低 208.8%，2013-06 钱荒）。趋势线 = 全史线性回归；上轨 =
        趋势线 + 残差 97% 分位，下轨 = 趋势线 + 残差 1% 分位。偏离为负且贴近下轨代表杠杆情绪过冷，反之过热。
        右轴黄色曲线叠加上证指数（右轴 1000 起步进 1000），观察杠杆与行情的领先/滞后关系。绿色背景 = 升破上轨（过热），红色背景 = 跌破下轨（过冷）。
        默认展示近 1.5 年，可拖动缩放查看 2012 年至今全量。
      </p>
    </Card>
  );
};

// 风格比值面板配置：渲染顺序按「最新值近 1 年分位」升序动态排列（分位低的排前面）
type StylePanelConfig = {
  key: string;
  title: string;
  nameA: string;
  nameB: string;
  note?: string;
  codeA: string;
  codeB: string;
  quantileLines?: boolean; // 是否画分位水平参考线（默认 true）
  quantileLevels: [number, number];
  showRollPct?: boolean; // 是否展示 3 年滚动分位副曲线（默认 false）
  dropMarks?: boolean; // 是否标注单日下跌超 20% 的点位（默认 false）
  hidden?: boolean; // 隐藏面板（配置保留便于恢复）
  lineColor: string;
};
const STYLE_PANELS: StylePanelConfig[] = [
  {
    key: '399006.SZ|000922.CSI',
    title: '创业板指 / 中证红利',
    nameA: '创业板指',
    nameB: '中证红利',
    note: '比值到 0.35 切换创业板、到 0.75 切换红利',
    codeA: '399006.SZ',
    codeB: '000922.CSI',
    quantileLevels: [0.05, 0.95] as [number, number],
    lineColor: '#fb923c',
  },
  {
    key: '000688.SH|000922.CSI',
    title: '科创50 / 中证红利',
    nameA: '科创50',
    nameB: '中证红利',
    note: undefined,
    codeA: '000688.SH',
    codeB: '000922.CSI',
    quantileLevels: [0.05, 0.95] as [number, number],
    lineColor: '#60a5fa',
  },
  {
    key: '000852.SH|000300.SH',
    title: '中证1000 / 沪深300',
    nameA: '中证1000',
    nameB: '沪深300',
    note: '比值升 = 小盘占优，降 = 大盘占优（大小盘风格轮动）',
    codeA: '000852.SH',
    codeB: '000300.SH',
    quantileLevels: [0.1, 0.9] as [number, number],
    lineColor: '#34d399',
  },
  {
    // 暂时隐藏（保留配置便于恢复）
    key: 'HKTECH|DXY.ECB',
    title: '恒生科技 / 美元指数',
    nameA: '恒生科技',
    nameB: '美元指数',
    note: '比值升 = 科技上涨 + 美元走弱组合，降 = 科技走弱 + 美元走强',
    codeA: 'HKTECH',
    codeB: 'DXY.ECB',
    quantileLevels: [0.1, 0.9] as [number, number],
    lineColor: '#f472b6',
    hidden: true,
  },
  {
    key: '987018.CNI|DXY.ECB',
    title: '港股创新药 / 美元指数',
    nameA: '港股创新药',
    nameB: '美元指数',
    note: '比值升 = 创新药上涨 + 美元走弱，降反之',
    codeA: '987018.CNI',
    codeB: 'DXY.ECB',
    quantileLevels: [0.1, 0.9] as [number, number],
    lineColor: '#22d3ee',
  },
  {
    key: '931239.CSI|DXY.ECB',
    title: '港股通汽车 / 美元指数',
    nameA: '港股通汽车',
    nameB: '美元指数',
    note: '比值升 = 车企上涨 + 美元走弱，降反之',
    codeA: '931239.CSI',
    codeB: 'DXY.ECB',
    quantileLevels: [0.1, 0.9] as [number, number],
    lineColor: '#e879f9', // 原与伦敦金同为 #facc15，曲线难以区分；改为亮紫红
  },
  {
    key: 'H30533.CSI|DXY.ECB',
    title: '中概互联 / 美元指数',
    nameA: '中概互联',
    nameB: '美元指数',
    note: '比值升 = 中概互联上涨 + 美元走弱，降反之；',
    codeA: 'H30533.CSI',
    codeB: 'DXY.ECB',
    quantileLevels: [0.1, 0.9] as [number, number],
    lineColor: '#a3e635',
  },
  {
    key: 'IXIC|VIX.TS',
    title: '纳斯达克 / VIX恐慌指数',
    nameA: '纳斯达克',
    nameB: 'VIX',
    note: '比值升 = 股涨 + 恐慌降温（risk-on），降 = 股跌 + 恐慌升温（risk-off）；',
    codeA: 'IXIC',
    codeB: 'VIX.TS',
    quantileLevels: [0.1, 0.9] as [number, number],
    dropMarks: true, // VIX 跳升日比值单日可跌 20%+（如 2020-03、2024-08-05），红点标注
    lineColor: '#a78bfa',
  },
  {
    key: 'XAU.SINA|DXY.ECB',
    title: '伦敦金 / 美元指数',
    nameA: '伦敦金',
    nameB: '美元指数',
    note: '比值升 = 金价涨 + 美元走弱，降 = 金价跌 + 美元走强',
    codeA: 'XAU.SINA',
    codeB: 'DXY.ECB',
    quantileLines: false, // 金价长周期上行，固定分位横线意义不大，不画
    quantileLevels: [0.1, 0.9] as [number, number],
    showRollPct: true, // 趋势资产用 3 年滚动分位观察周期位置
    lineColor: '#facc15',
  },
];

// 侧边栏切换到其他页面会卸载本组件，搜索词与当前 Tab 随之丢失；
// 用模块级变量保留最近一次状态，返回本页时恢复（刷新浏览器不保留）
const lastPageState: { view: ViewKey | null; searchText: string } = { view: null, searchText: '' };

const PublicFundPage: React.FC = () => {
  const navigate = useNavigate();
  const [view, setView] = useState<ViewKey>(() => lastPageState.view ?? 'style');
  const [data, setData] = useState<PublicFundPortfolioTopResponse | null>(null);
  const [industryData, setIndustryData] = useState<PublicFundIndustryResponse | null>(null);
  // 行业仓位：持仓视角 / 全市场视角（all = 展开各行业全部已映射个股）
  const [industryUniverse, setIndustryUniverse] = useState<'holdings' | 'all'>('all');
  // 个股全量：持仓视角 / 全市场视角（all = 全量 A 股，含非持仓股）
  const [universe, setUniverse] = useState<'holdings' | 'all'>('all');
  // 个股全量：风险等级筛选（后端按公告风险标签过滤，all=不过滤）
  const [riskFilter, setRiskFilter] = useState<'all' | 'high' | 'mid' | 'low'>('all');
  // 个股全量子 Tab：A 股（原列表）/ 港股通成份
  const [stockMarket, setStockMarket] = useState<'a' | 'hk'>('a');
  const [hkStocks, setHkStocks] = useState<HkStockListResponse | null>(null);
  const [hkLoading, setHkLoading] = useState(false);
  const [hkError, setHkError] = useState<string | null>(null);
  // 风险公告弹窗（点击风险徽标打开）
  const [riskModalReq, setRiskModalReq] = useState<RiskAnnouncementRequest | null>(null);
  // 全行业 KDJ 评分（批量端点一次拉齐，列表评分列 + 展开行卡片共用）
  const [industryKdjAll, setIndustryKdjAll] = useState<IndustryKdjAllResponse | null>(null);
  const industryKdjAllFetchedRef = useRef(false);
  const [stockKdjLatest, setStockKdjLatest] = useState<StockKdjLatestResponse | null>(null);
  const stockKdjLatestFetchedRef = useRef(false);
  // 行业仓位「今日个股推荐」（机会/趋势/过热三分项 + 风险值环比↑、机会值环比↓；支持历史回看）
  const [stockKdjRecommend, setStockKdjRecommend] = useState<StockKdjRecommendResponse | null>(null);
  const stockKdjRecommendFetchedRef = useRef(false);
  const [recDate, setRecDate] = useState<string | null>(null); // null=今日推荐；否则为回看基准日
  const [recLoading, setRecLoading] = useState(false);

  // 拉取推荐（date=null → 今日；否则回看该日并计算效果）
  const loadRecommend = useCallback(async (d?: string | null) => {
    setRecLoading(true);
    try {
      const resp = await fetchStockKdjRecommend(d ?? undefined);
      setStockKdjRecommend(resp);
      setRecDate(d ?? null);
    } catch {
      // 保持现有数据
    } finally {
      setRecLoading(false);
    }
  }, []);
  // 推荐个股定位：受控行业展开 + 高亮个股行
  const [expandedIndustries, setExpandedIndustries] = useState<readonly React.Key[]>([]);
  const [highlightSymbol, setHighlightSymbol] = useState<string | null>(null);
  const [locateHint, setLocateHint] = useState<string | null>(null);
  const locateHintTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  // 行业展开行是否展示仓位占比变化曲线（默认关闭）
  const [showIndustryTrend, setShowIndustryTrend] = useState(false);
  const [navData, setNavData] = useState<PublicFundNavResponse | null>(null);
  const [marginData, setMarginData] = useState<PublicFundIndustryMarginResponse | null>(null);
  // 行业信号 chip 点击定位（传给下方网格滚动到对应行）
  const [marginLocate, setMarginLocate] = useState<{ name: string; ts: number } | null>(null);
  // ETF 宽基信号 chip 点击 → 底部折线图切换到对应宽基
  const [etfTrendReq, setEtfTrendReq] = useState<{ name: string; ts: number; scroll?: boolean } | null>(null);
  const [etfData, setEtfData] = useState<PublicFundEtfMarginResponse | null>(null);
  const [etfLoading, setEtfLoading] = useState(false);
  const etfMerged = true; // 仅保留按指数合并（单只视图已取消）
  const [etfMarginGroup, setEtfMarginGroup] = useState<string>('宽基');
  const [isLoading, setIsLoading] = useState(true);
  const [navLoading, setNavLoading] = useState(false);
  const [marginLoading, setMarginLoading] = useState(false);
  const [pageErrors, setPageErrors] = useState<Partial<Record<PageErrorKey, string>>>({});
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(50);
  const [sortBy, setSortBy] = useState<string | null>(null);
  const [sortOrder, setSortOrder] = useState<'asc' | 'desc'>('desc');
  // 基金全量视图独立分页/排序状态
  const [navPage, setNavPage] = useState(1);
  const [navPageSize, setNavPageSize] = useState(50);
  const [navSortBy, setNavSortBy] = useState<string | null>('chg_ytd');
  const [navSortOrder, setNavSortOrder] = useState<'asc' | 'desc'>('desc');
  // 散点图（基金全量表格上方）：全量点集
  const [devScatter, setDevScatter] = useState<PublicFundNavDevScatterResponse | null>(null);
  const [devScatterLoading, setDevScatterLoading] = useState(false);
  // 散点图选中的基金（点击散点筛选下方表格，点击同一点或 × 取消）
  const [selectedDevPoint, setSelectedDevPoint] = useState<PublicFundNavDevScatterPoint | null>(null);
  // 模糊搜索（所有视图共用一个输入框）：searchText 即时回显，keyword 防抖后生效
  // 个股全量/基金全量走服务端过滤；行业仓位/行业两融数据全量在内存，前端过滤
  const [searchText, setSearchText] = useState(() => lastPageState.searchText);
  const [keyword, setKeyword] = useState('');
  // 行业两融/ETF 数据最近拉取时间（ref 不触发渲染；切回 Tab 超 5 分钟自动重拉）
  const marginFetchedAtRef = useRef(0);
  const etfFetchedAtRef = useRef(0);
  // 个股全量最近拉取时间（用于定时自动刷新 KDJ 评分/评级等最新数据）
  const stocksFetchedAtRef = useRef(0);
  const hkStocksFetchedAtRef = useRef(0);
  // 搜索自动切换市场：每个关键词只判定一次，避免筛选条件变化后反复切 Tab
  const lastStockSearchAutoSwitchRef = useRef('');
  const setPageError = useCallback((key: PageErrorKey, message: string | null) => {
    setPageErrors((prev) => {
      if ((prev[key] ?? null) === message) return prev;
      const next = { ...prev };
      if (message) next[key] = message;
      else delete next[key];
      return next;
    });
  }, []);
  const { begin: beginLoad, isCurrent: isLoadCurrent } = useRequestGuard();
  const { begin: beginFundsNav, isCurrent: isFundsNavCurrent } = useRequestGuard(view === 'funds');
  const { begin: beginFundsScatter, isCurrent: isFundsScatterCurrent } = useRequestGuard(view === 'funds');
  const { begin: beginMargin, isCurrent: isMarginCurrent } = useRequestGuard(view === 'margin');
  const { begin: beginEtf, isCurrent: isEtfCurrent } = useRequestGuard(view === 'etf');
  const isHkStockView = view === 'stocks' && stockMarket === 'hk';
  // 港股列表同时用于 A 股页搜索时判断是否应切到港股，因此只要在个股全量页就保持请求有效
  const { begin: beginHkStocks, isCurrent: isHkStocksCurrent } = useRequestGuard(view === 'stocks');
  // 各风格比值面板最新值的分位（key=面板缓存键 → {近1年分位%, 近3年分位%}），按两者均值升序排列面板
  // 排序弃用全量分位：趋势资产的全量分位被长周期上涨的「起点效应」抬高，短滚动窗口更贴近周期位置
  const [stylePcts, setStylePcts] = useState<Record<string, { p1: number | null; p3: number | null }>>({});
  const handleStyleRank = useCallback((key: string, p1: number | null, p3: number | null) => {
    setStylePcts((prev) => {
      const cur = prev[key];
      if (cur && cur.p1 === p1 && cur.p3 === p3) return prev;
      return { ...prev, [key]: { p1, p3 } };
    });
  }, []);
  // 面板渲染顺序：排序键 = 近 1 年分位与近 3 年分位的均值（两者齐全才参与，未加载的保持原序在后）
  const orderedStylePanels = useMemo(() => {
    const rankOf = (key: string): number | null => {
      const p = stylePcts[key];
      if (!p) return null;
      if (p.p1 != null && p.p3 != null) return (p.p1 + p.p3) / 2;
      return p.p1 ?? p.p3;
    };
    const ranked = STYLE_PANELS.filter((p) => !p.hidden && rankOf(p.key) != null);
    const rest = STYLE_PANELS.filter((p) => !p.hidden && rankOf(p.key) == null);
    ranked.sort((a, b) => (rankOf(a.key) as number) - (rankOf(b.key) as number));
    return [...ranked, ...rest];
  }, [stylePcts]);

  useEffect(() => {
    const timer = setTimeout(() => {
      setKeyword(searchText.trim());
      setPage(1);
      setNavPage(1);
    }, 400);
    return () => clearTimeout(timer);
  }, [searchText]);

  // 切换 Tab 时自动清空搜索框；首次挂载恢复的搜索词不清；
  // 个股跳转（行业仓位点个股 → 个股全量）需要保留填入的代码，跳过清空
  const firstViewRef = useRef(true);
  const skipClearSearchRef = useRef(false);
  useEffect(() => {
    if (firstViewRef.current) {
      firstViewRef.current = false;
      return;
    }
    if (skipClearSearchRef.current) {
      skipClearSearchRef.current = false;
      return;
    }
    setSearchText('');
  }, [view]);

  // 记录最近一次视图与搜索词：侧边栏切走再切回时恢复，避免搜索框被清空
  useEffect(() => {
    lastPageState.view = view;
    lastPageState.searchText = searchText;
  }, [view, searchText]);

  const load = useCallback(async (silent = false) => {
    stocksFetchedAtRef.current = Date.now();
    const ticket = beginLoad();
    if (!silent) {
      setIsLoading(true);
      setPageError('data', null);
    }
    try {
      const shouldFetchIndustry = !(view === 'stocks' && industryData);
      const [topResp, indResp] = await Promise.all([
        fetchPortfolioTop(
          page, pageSize, sortBy, sortOrder, keyword || null, universe,
          riskFilter === 'all' ? null : riskFilter, ticket.signal,
        ),
        shouldFetchIndustry
          ? fetchPortfolioIndustry(0, industryUniverse, ticket.signal).catch(() => null)
          : Promise.resolve(industryData),
      ]);
      if (!isLoadCurrent(ticket.seq)) return;
      setData(topResp);
      if (shouldFetchIndustry) setIndustryData(indResp);
      if (silent) setPageError('data', null);
    } catch (err) {
      if (isAbortedRequest(err) || !isLoadCurrent(ticket.seq)) return;
      if (!silent) setPageError('data', err instanceof Error ? err.message : '加载失败');
    } finally {
      if (isLoadCurrent(ticket.seq)) setIsLoading(false);
    }
    // industryData 仅用于判断是否已加载，避免翻页时重复请求
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [page, pageSize, sortBy, sortOrder, keyword, universe, riskFilter, industryUniverse, beginLoad, isLoadCurrent, setPageError]);

  const loadHkStocks = useCallback(async (refresh = false, silent = false) => {
    const ticket = beginHkStocks();
    if (!silent) {
      setHkLoading(true);
      setHkError(null);
    }
    try {
      const resp = await hkStockApi.list({ refresh });
      if (!isHkStocksCurrent(ticket.seq)) return;
      setHkStocks(resp);
      hkStocksFetchedAtRef.current = Date.now();
      setHkError(null);
    } catch (err) {
      if (isAbortedRequest(err) || !isHkStocksCurrent(ticket.seq)) return;
      if (!silent) setHkError(err instanceof Error ? err.message : '加载失败');
    } finally {
      if (isHkStocksCurrent(ticket.seq)) setHkLoading(false);
    }
  }, [beginHkStocks, isHkStocksCurrent]);

  useEffect(() => {
    // 港股页带搜索词时也查询一次 A 股结果，用于判断「搜到的是 A 股还是港股」并自动切换；
    // 无搜索词时保持原行为，浏览港股不额外请求 A 股。
    if (isHkStockView && !keyword.trim()) return;
    void load();
  }, [load, isHkStockView, keyword]);

  // 个股全量：数据更新（如盘后 KDJ 评分）后自动静默刷新，页面不可见时跳过
  useEffect(() => {
    if (view !== 'stocks' || isHkStockView) return;
    const refresh = () => {
      if (document.visibilityState === 'visible' && Date.now() - stocksFetchedAtRef.current > 5 * 60_000) {
        void load(true);
      }
    };
    refresh();
    const timer = setInterval(refresh, 60_000);
    document.addEventListener('visibilitychange', refresh);
    return () => {
      clearInterval(timer);
      document.removeEventListener('visibilitychange', refresh);
    };
  }, [view, load, isHkStockView]);

  // 个股全量·港股：进入港股子 Tab 拉取一次；A 股页带搜索词时静默预加载，
  // 供搜索自动切换 A 股/港股时判断匹配。无搜索词时不在 A 股页请求港股列表。
  useEffect(() => {
    if (view !== 'stocks') return;
    if (!isHkStockView && !keyword.trim()) return;
    if (hkStocks) return;
    void loadHkStocks(false, !isHkStockView);
  }, [view, isHkStockView, keyword, hkStocks, loadHkStocks]);

  // 搜索自动切换 A 股 / 港股：当前市场没有匹配、另一市场有匹配时才切换。
  // 5 位港股代码（含 HK 前缀）与 6 位 A 股代码按明确代码优先，
  // 同名股票两个市场都有匹配时保留当前市场；每个关键词只判定一次。
  useEffect(() => {
    if (view !== 'stocks') {
      lastStockSearchAutoSwitchRef.current = '';
      return;
    }
    const trimmed = keyword.trim();
    const kw = trimmed.toLowerCase();
    if (!kw) {
      lastStockSearchAutoSwitchRef.current = '';
      return;
    }
    if (lastStockSearchAutoSwitchRef.current === kw) return;
    if (!hkStocks) return;
    const aMatches = data && (data.keyword ?? '').toLowerCase() === kw
      ? data.total_symbols
      : null;
    if (aMatches == null) return;
    const hkMatches = filterHkStockItems(hkStocks.items, trimmed).length;
    const target = resolveStockSearchMarket({
      current: stockMarket,
      query: trimmed,
      aMatches,
      hkMatches,
      hkCodes: new Set(hkStocks.items.map((item) => item.hk_code)),
    });
    lastStockSearchAutoSwitchRef.current = kw;
    if (target) {
      // 搜索结果驱动的必要副作用：仅在明确命中另一市场时切换一次
      // eslint-disable-next-line react-hooks/set-state-in-effect
      setStockMarket(target);
      setPage(1);
    }
  }, [view, stockMarket, keyword, data, hkStocks]);

  // 个股全量·港股：与 A 股相同，超过 5 分钟自动静默刷新
  useEffect(() => {
    if (!isHkStockView) return;
    const refresh = () => {
      if (
        document.visibilityState === 'visible'
        && Date.now() - hkStocksFetchedAtRef.current > 5 * 60_000
      ) {
        void loadHkStocks(false, true);
      }
    };
    const timer = setInterval(refresh, 60_000);
    document.addEventListener('visibilitychange', refresh);
    return () => {
      clearInterval(timer);
      document.removeEventListener('visibilitychange', refresh);
    };
  }, [isHkStockView, loadHkStocks]);

  const loadFunds = useCallback(async () => {
    const ticket = beginFundsNav();
    setNavLoading(true);
    setPageError('fundsNav', null);
    try {
      const resp = await fetchNavOverview(
        navPage, navPageSize, navSortBy, navSortOrder, keyword || null, ticket.signal,
      );
      if (!isFundsNavCurrent(ticket.seq)) return;
      setNavData(resp);
      setPageError('fundsNav', null);
    } catch (err) {
      if (isAbortedRequest(err) || !isFundsNavCurrent(ticket.seq)) return;
      setPageError('fundsNav', err instanceof Error ? err.message : '加载失败');
    } finally {
      if (isFundsNavCurrent(ticket.seq)) setNavLoading(false);
    }
  }, [navPage, navPageSize, navSortBy, navSortOrder, keyword, beginFundsNav, isFundsNavCurrent, setPageError]);

  // 仅在切到基金全量视图或其分页/排序变化时请求
  useEffect(() => {
    if (view === 'funds') void loadFunds();
  }, [view, loadFunds]);

  // 散点图：仅在切到基金全量视图时请求（后端与 nav-deviation 共用缓存，二次进入秒回）
  const loadNavDevScatter = useCallback(async () => {
    const ticket = beginFundsScatter();
    setDevScatterLoading(true);
    setPageError('fundsScatter', null);
    try {
      const resp = await fetchNavDeviationScatter(ticket.signal);
      if (!isFundsScatterCurrent(ticket.seq)) return;
      setDevScatter(resp);
      setPageError('fundsScatter', null);
    } catch (err) {
      if (isAbortedRequest(err) || !isFundsScatterCurrent(ticket.seq)) return;
      setPageError('fundsScatter', err instanceof Error ? err.message : '加载失败');
    } finally {
      if (isFundsScatterCurrent(ticket.seq)) setDevScatterLoading(false);
    }
  }, [beginFundsScatter, isFundsScatterCurrent, setPageError]);

  // 点击散点 → 选中基金并以其代码过滤表格；取消选中则清空搜索
  const handleScatterSelect = useCallback((p: PublicFundNavDevScatterPoint | null) => {
    setSelectedDevPoint(p);
    setSearchText(p ? p.c : '');
  }, []);

  useEffect(() => {
    if (view === 'funds') void loadNavDevScatter();
  }, [view, loadNavDevScatter]);

  // 全行业 KDJ 评分：切到行业仓位视图时拉取一次（后端缓存 30 分钟，二次进入秒回）
  useEffect(() => {
    if (view !== 'industry' || industryKdjAllFetchedRef.current) return;
    industryKdjAllFetchedRef.current = true;
    fetchIndustryKdjAll()
      .then(setIndustryKdjAll)
      .catch(() => {
        industryKdjAllFetchedRef.current = false;
      });
    // 全市场个股最新评分（展开行个股列表的 KDJ 评分/评级列用，后端全市场批量缓存）
    stockKdjLatestFetchedRef.current = true;
    fetchStockKdjScoresLatest()
      .then(setStockKdjLatest)
      .catch(() => {
        stockKdjLatestFetchedRef.current = false;
      });
    // 当日个股推荐（新评分规则：评分≥60 + 趋势确认≥62 + 机会分≥50 + 过热<50 + 风险↑机会↓）
    stockKdjRecommendFetchedRef.current = true;
    void loadRecommend(null);
  }, [view, loadRecommend]);

  // 点击推荐个股：展开所属行业并滚动高亮到内部个股行
  const locateRecommendStock = useCallback((item: StockKdjRecommendItem) => {
    if (!item.industry) {
      setLocateHint(`${item.name ?? item.code} 暂无行业分类，无法定位`);
      return;
    }
    setExpandedIndustries([item.industry]);
    setHighlightSymbol(item.code);
    if (locateHintTimerRef.current) clearTimeout(locateHintTimerRef.current);
    setLocateHint(null);
    // 等展开行渲染完成后再滚动（内部表 scroll.y 容器由 scrollIntoView 处理）
    setTimeout(() => {
      const el = document.querySelector('.stock-rec-target');
      if (el) {
        el.scrollIntoView({ behavior: 'smooth', block: 'center' });
      } else {
        setLocateHint(`${item.name ?? item.code} 不在「${item.industry}」基金持仓列表中`);
      }
      locateHintTimerRef.current = setTimeout(() => setLocateHint(null), 5000);
    }, 900);
  }, []);

  // 行业仓位展开行点击个股：跳转「个股全量」tab 并以 6 位代码服务端过滤定位该股
  const [stockJump, setStockJump] = useState<{ code: string; ts: number } | null>(null);
  const handleStockJump = useCallback((code: string) => {
    skipClearSearchRef.current = true; // 跳转填入的代码不随切 Tab 清空
    setStockJump({ code, ts: Date.now() });
    setStockMarket('a');
    setView('stocks');
    setSearchText(code); // 400ms 防抖后作为 keyword 触发服务端过滤，锁定该股
  }, []);

  // 港股通监控页支持 ?search= 作为初始搜索词（评分排行点击港股时定位该股）
  const handleHkStockJump = useCallback((hkCode: string) => {
    navigate(`/hk-monitor?search=${encodeURIComponent(hkCode)}`);
  }, [navigate]);

  // 跳转后等个股全量表格（含 keyword 过滤请求）渲染完成，滚动到目标行
  useEffect(() => {
    if (!stockJump) return;
    const t = setTimeout(() => {
      document.querySelector('.stock-jump-target')?.scrollIntoView({ behavior: 'smooth', block: 'center' });
    }, 900);
    return () => clearTimeout(t);
  }, [stockJump, data]);

  // 行业 → KDJ 评分数据映射；列表加「评分标签/技术评分/评分环比/评级」列（批量数据就绪前显示 --）
  const industryKdjMap = useMemo(() => {
    const m = new Map<string, IndustryKdjResponse>();
    industryKdjAll?.items.forEach((i) => m.set(i.industry, i));
    return m;
  }, [industryKdjAll]);

  const industryColumnsWithKdj = useMemo<ColumnsType<PublicFundIndustryItem>>(() => {
    const indicatorCol: ColumnsType<PublicFundIndustryItem>[number] = {
      title: INDICATOR_COLUMN_TITLE,
      dataIndex: 'industry',
      key: 'indicator_signals',
      width: 98,
      align: 'center',
      render: (_v, record) => (
        <IndicatorSignalIcons signals={industryKdjMap.get(record.industry)?.indicator_signals} />
      ),
    };
    const scorePartsCol: ColumnsType<PublicFundIndustryItem>[number] = {
      title: <span className="whitespace-nowrap" title={TECH_SCORE_TOOLTIP}>评分标签</span>,
      key: 'score_parts',
      width: 138,
      align: 'center',
      render: (_v, record) => {
        const it = industryKdjMap.get(record.industry);
        return (
          <TechnicalScorePartsTags
            parts={{
              trend_score: it?.trend_score,
              opportunity_score: it?.opportunity_score,
              overheat_score: it?.overheat_score,
            }}
          />
        );
      },
    };
    const scoreCol: ColumnsType<PublicFundIndustryItem>[number] = {
      title: (
        <div className="flex flex-col items-end leading-tight" title={TECH_SCORE_TOOLTIP}>
          <span className="whitespace-nowrap">技术评分</span>
          <span className="whitespace-nowrap font-mono text-[10px] font-normal text-tertiary-text">
            {industryKdjAll?.latest_date || '评分日'}
          </span>
        </div>
      ) as React.ReactNode,
      dataIndex: 'industry',
      key: 'kdj_score',
      width: 96,
      align: 'right',
      defaultSortOrder: 'descend' as const,
      sorter: (a, b) => (industryKdjMap.get(a.industry)?.score ?? -1) - (industryKdjMap.get(b.industry)?.score ?? -1),
      render: (_v, record) => {
        const it = industryKdjMap.get(record.industry);
        if (!it) return <span className="text-tertiary-text">--</span>;
        const c = it.score >= 70 ? '#22c55e' : it.score >= 50 ? '#eab308' : it.score >= 30 ? '#f97316' : '#ef4444';
        return (
          <TechnicalScoreBadge
            score={it.score}
            parts={{
              trend_score: it.trend_score,
              opportunity_score: it.opportunity_score,
              overheat_score: it.overheat_score,
            }}
            color={c}
          />
        );
      },
    };
    // 评分较前一交易日变化百分比（points 按日期升序，取末尾两点）
    const scoreChgOf = (industry: string): number | null => {
      const it = industryKdjMap.get(industry);
      if (!it || it.points.length < 2) return null;
      const lastScore = it.points[it.points.length - 1]?.score ?? it.score;
      const prevScore = it.points[it.points.length - 2]?.score;
      if (lastScore == null || prevScore == null || prevScore === 0) return null;
      return ((lastScore - prevScore) / prevScore) * 100;
    };
    const scoreChgCol: ColumnsType<PublicFundIndustryItem>[number] = {
      title: '评分环比',
      dataIndex: 'industry',
      key: 'kdj_score_chg',
      width: 80,
      align: 'right',
      sorter: (a, b) => (scoreChgOf(a.industry) ?? -1e9) - (scoreChgOf(b.industry) ?? -1e9),
      render: (_v, record) => {
        const pct = scoreChgOf(record.industry);
        if (pct == null) return <span className="text-xs text-tertiary-text">--</span>;
        const c = pct > 0 ? '#ef4444' : pct < 0 ? '#10b981' : '#94a3b8';
        return (
          <span className="font-mono text-xs" style={{ color: c }}>
            {pct > 0 ? '+' : ''}{pct.toFixed(1)}%
          </span>
        );
      },
    };
    const ratingCol: ColumnsType<PublicFundIndustryItem>[number] = {
      title: '评级',
      dataIndex: 'industry',
      key: 'kdj_rating',
      width: 68,
      align: 'right',
      sorter: (a, b) => (industryKdjMap.get(a.industry)?.score ?? -1) - (industryKdjMap.get(b.industry)?.score ?? -1),
      render: (_v, record) => {
        const it = industryKdjMap.get(record.industry);
        if (!it) return <span className="text-tertiary-text">--</span>;
        const c = it.rating === '积极参与' ? '#22c55e' : it.rating === '逢低布局' ? '#eab308' : it.rating === '观望' ? '#f97316' : '#ef4444';
        return <span className="text-xs font-medium" style={{ color: c }}>{it.rating}</span>;
      },
    };
    // 插在「行业」列之后、仓位占比之前；评分标签位于技术指标之前
    return [
      industryColumns[0],
      industryColumns[1],
      scorePartsCol,
      indicatorCol,
      scoreCol,
      scoreChgCol,
      ratingCol,
      ...industryColumns.slice(2),
    ];
  }, [industryKdjMap]);

  // 个股 6 位代码 → 最新评分映射（行业展开个股列表用）
  const stockKdjLatestMap = useMemo(() => {
    const m = new Map<string, {
      score: number | null;
      rating: string | null;
      trend_score?: number | null;
      opportunity_score?: number | null;
      overheat_score?: number | null;
    }>();
    stockKdjLatest?.items.forEach((it) => m.set(it.code, {
      score: it.score,
      rating: it.rating,
      trend_score: it.trend_score,
      opportunity_score: it.opportunity_score,
      overheat_score: it.overheat_score,
    }));
    return m;
  }, [stockKdjLatest]);

  // 展开行个股列表列：在「名称」后插入技术评分 / 评级（数据来自全市场批量评分端点）
  const industryStockColumnsWithKdj = useMemo<ColumnsType<PublicFundIndustryItem['top_stocks'][number]>>(() => {
    const scoreCol: ColumnsType<PublicFundIndustryItem['top_stocks'][number]>[number] = {
      title: <span title={TECH_SCORE_TOOLTIP}>技术评分</span>,
      dataIndex: 'symbol',
      key: 'kdj_score',
      width: 90,
      align: 'right',
      defaultSortOrder: 'descend' as const,
      sorter: (a, b) => {
        const sa = stockKdjLatestMap.get(String(a.symbol).split('.')[0])?.score ?? -1;
        const sb = stockKdjLatestMap.get(String(b.symbol).split('.')[0])?.score ?? -1;
        return sa - sb;
      },
      render: (_v, record) => {
        const it = stockKdjLatestMap.get(String(record.symbol).split('.')[0]);
        if (!it || it.score == null) return <span className="text-xs text-tertiary-text">--</span>;
        const c = it.score >= 70 ? '#22c55e' : it.score >= 50 ? '#eab308' : it.score >= 30 ? '#f97316' : '#ef4444';
        return (
          <TechnicalScoreBadge
            score={it.score}
            parts={{
              trend_score: it.trend_score,
              opportunity_score: it.opportunity_score,
              overheat_score: it.overheat_score,
            }}
            color={c}
          />
        );
      },
    };
    const ratingCol: ColumnsType<PublicFundIndustryItem['top_stocks'][number]>[number] = {
      title: '评级',
      dataIndex: 'symbol',
      key: 'kdj_rating',
      width: 80,
      align: 'right',
      sorter: (a, b) => {
        const sa = stockKdjLatestMap.get(String(a.symbol).split('.')[0])?.score ?? -1;
        const sb = stockKdjLatestMap.get(String(b.symbol).split('.')[0])?.score ?? -1;
        return sa - sb;
      },
      render: (_v, record) => {
        const it = stockKdjLatestMap.get(String(record.symbol).split('.')[0]);
        if (!it || !it.rating) return <span className="text-xs text-tertiary-text">--</span>;
        const c = it.rating === '积极参与' ? '#22c55e' : it.rating === '逢低布局' ? '#eab308' : it.rating === '观望' ? '#f97316' : '#ef4444';
        return <span className="text-xs font-medium" style={{ color: c }}>{it.rating}</span>;
      },
    };
    // 插在「名称」之后（# / 代码 / 名称 = 前 3 列）
    return [...industryStockColumns.slice(0, 3), scoreCol, ratingCol, ...industryStockColumns.slice(3)];
  }, [stockKdjLatestMap]);

  const loadMargin = useCallback(async () => {
    const ticket = beginMargin();
    setMarginLoading(true);
    setPageError('margin', null);
    try {
      const resp = await fetchIndustryMargin(30, ticket.signal);
      if (!isMarginCurrent(ticket.seq)) return;
      setMarginData(resp);
      marginFetchedAtRef.current = Date.now();
      setPageError('margin', null);
    } catch (err) {
      if (isAbortedRequest(err) || !isMarginCurrent(ticket.seq)) return;
      setPageError('margin', err instanceof Error ? err.message : '加载失败');
    } finally {
      if (isMarginCurrent(ticket.seq)) setMarginLoading(false);
    }
  }, [beginMargin, isMarginCurrent, setPageError]);

  const loadEtfMargin = useCallback(async (merged = false) => {
    const ticket = beginEtf();
    setEtfLoading(true);
    setPageError('etf', null);
    try {
      const resp = await fetchEtfMargin(30, merged, ticket.signal);
      if (!isEtfCurrent(ticket.seq)) return;
      setEtfData(resp);
      etfFetchedAtRef.current = Date.now();
      setPageError('etf', null);
    } catch (err) {
      if (isAbortedRequest(err) || !isEtfCurrent(ticket.seq)) return;
      setPageError('etf', err instanceof Error ? err.message : '加载失败');
    } finally {
      if (isEtfCurrent(ticket.seq)) setEtfLoading(false);
    }
  }, [beginEtf, isEtfCurrent, setPageError]);

  // 切到行业两融/ETF 视图时：首次请求；已有数据但超过 5 分钟（跨交易日可能已披露新数据）也重拉
  useEffect(() => {
    if (view === 'margin' && Date.now() - marginFetchedAtRef.current > 5 * 60_000) void loadMargin();
    if (view === 'etf' && Date.now() - etfFetchedAtRef.current > 5 * 60_000) void loadEtfMargin(etfMerged);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [view, loadMargin, loadEtfMargin]);

  // 底部趋势图候选：随顶部网格的分组 Tab / 搜索关键词联动（口径与网格 rows 一致，恒为按指数合并）
  const trendCandidates = useMemo<EtfTrendCandidate[]>(() => {
    if (!etfData) return [];
    const kwLc = keyword.toLowerCase();
    return etfData.items
      .filter((it) => !ETF_MARGIN_HIDDEN_GROUPS.has(it.group)) // 债券/货币不展示
      .filter((it) => etfMarginGroup === '全部' || it.group === etfMarginGroup)
      .filter((it) => !kwLc || it.code.toLowerCase().includes(kwLc) || matchKw(kwLc, it.name))
      .map((it) =>
        etfMerged
          ? {
              key: `m:${it.code}`,
              label: it.name ?? it.code,
              group: it.group,
              etfCount: it.etf_count,
              codes: it.member_codes && it.member_codes.length > 0 ? it.member_codes : [it.code],
            }
          : {
              key: `c:${it.code}`,
              label: `${it.code} ${it.name ?? ''}`.trim(),
              group: it.group,
              etfCount: 1,
              codes: [it.code],
            },
      );
  }, [etfData, etfMarginGroup, keyword, etfMerged]);

  const activeReportDate = view === 'funds'
    ? navData?.nav_date
    : view === 'margin' || view === 'etf' || view === 'oprisk'
      ? null
      : view === 'industry' ? industryData?.report_date : data?.report_date;

  // 刷新按钮按当前 Tab 分发（此前只调 load()，对 ETF/行业两融无效）
  const activeLoading = view === 'funds'
    ? navLoading || devScatterLoading
    : view === 'margin'
      ? marginLoading
      : view === 'etf'
        ? etfLoading
        : view === 'stocks'
          ? (isHkStockView ? hkLoading : isLoading)
          : view === 'industry'
            ? isLoading
            : false;
  const activeError = view === 'funds'
    ? pageErrors.fundsNav || pageErrors.fundsScatter || null
    : view === 'stocks'
      ? (isHkStockView ? null : pageErrors.data || null)
      : view === 'industry'
        ? pageErrors.data || null
        : view === 'margin'
          ? pageErrors.margin || null
          : view === 'etf'
            ? pageErrors.etf || null
            : null;
  const handleRefresh = useCallback(() => {
    if (view === 'stocks' && isHkStockView) void loadHkStocks(true);
    else if (view === 'funds') { void loadFunds(); void loadNavDevScatter(); }
    else if (view === 'oprisk') { /* 机会风险与市场风控面板均自带刷新 */ }
    else if (view === 'etf') void loadEtfMargin(etfMerged);
    else if (view === 'margin') void loadMargin();
    else void load(); // stocks / industry：load 会同时刷新行业仓位数据
  }, [
    view, isHkStockView, loadHkStocks, load, loadFunds, loadMargin,
    loadEtfMargin, loadNavDevScatter, etfMerged,
  ]);

  // 行业仓位：前端模糊过滤行业名称（数据全量在内存，无需请求；支持拼音）
  const filteredIndustryData = useMemo(() => {
    const kw = keyword.toLowerCase();
    if (!kw || !industryData) return industryData;
    return {
      ...industryData,
      industries: industryData.industries.filter((i) => matchKw(kw, i.industry)),
    };
  }, [industryData, keyword]);

  // 行业列表默认按 KDJ 评分降序（无评分行业排尾部；antd defaultSortOrder 在评分数据后到时不重排，故直接预排数据源）
  const sortedIndustryRows = useMemo(() => {
    if (!filteredIndustryData) return filteredIndustryData;
    const arr = [...filteredIndustryData.industries];
    arr.sort(
      (a, b) =>
        (industryKdjMap.get(b.industry)?.score ?? -1) - (industryKdjMap.get(a.industry)?.score ?? -1)
    );
    return { ...filteredIndustryData, industries: arr };
  }, [filteredIndustryData, industryKdjMap]);

  // 行业两融：前端模糊过滤行业名称（支持拼音）
  const filteredMarginData = useMemo(() => {
    const kw = keyword.toLowerCase();
    if (!kw || !marginData) return marginData;
    const inds = marginData.industries.filter((i) => matchKw(kw, i));
    return {
      ...marginData,
      industries: inds,
      values: Object.fromEntries(inds.map((i) => [i, marginData.values[i]])),
      changes: Object.fromEntries(inds.map((i) => [i, marginData.changes[i]])),
    };
  }, [marginData, keyword]);

  const searchPlaceholder = view === 'funds'
    ? '搜索基金代码/名称'
    : view === 'stocks'
        ? (stockMarket === 'hk' ? '搜索港股代码/名称' : '搜索代码/名称/行业')
        : view === 'etf'
          ? '搜索ETF代码/名称'
          : '搜索行业';

  return (
    <AppPage className="max-w-none px-2 md:px-3">
      <div className="space-y-4">
        <div className="flex items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <Landmark className="h-5 w-5 text-tertiary-text" />
            <h1 className="text-lg font-semibold">公募</h1>
            {activeReportDate ? (
              <span className="text-xs text-secondary-text">报告期 {activeReportDate}</span>
            ) : null}
          </div>
          <div className="flex items-center gap-2">
            <Segmented<ViewKey>
              value={view}
              onChange={(v) => setView(v)}
              options={[
                { label: '风格比值', value: 'style' },
                { label: '机会风险', value: 'oprisk' },
                { label: '资金看板', value: 'flow' },
                { label: 'ETF两融', value: 'etf' },
                { label: '担保比例', value: 'mratio' },
                { label: '行业两融', value: 'margin' },
                { label: '申万行业', value: 'swind' },
                { label: '行业仓位', value: 'industry' },
                { label: '个股全量', value: 'stocks' },
                { label: '基金全量', value: 'funds' },
              ]}
            />
            <div className="w-44 shrink-0">
              <Input
                allowClear
                value={searchText}
                onChange={(e) => setSearchText(e.target.value)}
                placeholder={searchPlaceholder}
                prefix={<Search className="h-3.5 w-3.5 shrink-0 text-tertiary-text" />}
              />
            </div>
            <Button variant="secondary" size="sm" disabled={activeLoading} onClick={handleRefresh} className="shrink-0 whitespace-nowrap">
              <RefreshCw className={`mr-1.5 h-3.5 w-3.5 ${activeLoading ? 'animate-spin' : ''}`} />
              刷新
            </Button>
          </div>
        </div>

        {view === 'stocks' ? (
          <div className="flex flex-wrap items-center justify-between gap-2">
            <Segmented<'a' | 'hk'>
              value={stockMarket}
              onChange={(v) => {
                if (v === stockMarket) return;
                setStockMarket(v);
                setSearchText('');
                setKeyword('');
                setPage(1);
                setHkError(null);
              }}
              options={[
                { label: 'A股', value: 'a' },
                { label: '港股', value: 'hk' },
              ]}
              size="small"
            />
          </div>
        ) : null}

        {activeError ? (
          <EmptyState title="加载失败" description={activeError} />
        ) : view === 'oprisk' ? (
          // 机会风险独立 Tab：KDJ 超买/超卖占比面板自带数据加载；下方为市场风控曲线（指数级风控值 + 跑赢市场家数占比，自带加载与公式说明）
          <div className="flex flex-col gap-3">
            <OpportunityRiskPanel onJumpToStock={handleStockJump} onJumpToHk={handleHkStockJump} />
            <MarketRiskCurve />
          </div>
        ) : view === 'mratio' ? (
          // 担保比例独立 Tab：不依赖组合/两融数据
          <MarginRatioPanel />
        ) : view === 'style' ? (
          // 风格比值独立 Tab：不依赖组合/两融数据；面板按最新值近 1 年分位升序动态排列
          <div className="flex flex-col gap-2">
            <AshareMvBoard />
            {orderedStylePanels.map((p) => (
              <StyleRatioPanel
                key={p.key}
                title={p.title}
                nameA={p.nameA}
                nameB={p.nameB}
                note={p.note}
                codeA={p.codeA}
                codeB={p.codeB}
                quantileLines={p.quantileLines ?? true}
                quantileLevels={p.quantileLevels}
                showRollPct={p.showRollPct ?? false}
                dropMarks={p.dropMarks ?? false}
                lineColor={p.lineColor}
                onRank={handleStyleRank}
              />
            ))}
          </div>
        ) : isLoading && !data && !industryData && !isHkStockView ? (
          // 仅首次加载显示全屏 loading；排序/翻页触发的刷新用表格内 loading 遮罩，避免表格闪没
          <div className="flex items-center justify-center py-16 text-secondary-text">
            <Loader2 className="mr-2 h-4 w-4 animate-spin" />
            加载中…
          </div>
        ) : view === 'flow' ? (
          // 资金看板：顶部宽基净买入×上证收盘，堆积图置于各自热力表上方（宽基 / 行业主题），自带数据加载
          <>
            <WideBaseFlowChart />
            <DailyFlowStack />
            <FundFlowBoard />
            <DailyFlowStack kind="theme" />
            <FundFlowBoard kind="theme" />
          </>
        ) : view === 'funds' ? (
          navLoading && !navData ? (
            <div className="flex items-center justify-center py-16 text-secondary-text">
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              加载中…
            </div>
          ) : !navData ? (
            <EmptyState
              title="暂无基金净值数据"
              description="public_fund_nav 表为空，请先运行 scripts/backfill_public_fund_nav.py"
            />
          ) : navData.items.length === 0 ? (
            <EmptyState
              title="无匹配基金"
              description={`没有基金匹配关键词「${navData.keyword ?? ''}」，请更换关键词或清空搜索`}
            />
          ) : (
            <>
              <div className="text-xs text-secondary-text">
                {navData.keyword ? (
                  <>关键词「<span className="font-medium text-foreground">{navData.keyword}</span>」匹配{' '}
                  <span className="font-medium text-foreground">{navData.total.toLocaleString('zh-CN')}</span> 只基金</>
                ) : (
                  <>共 {navData.total.toLocaleString('zh-CN')} 只基金</>
                )}
                {' '}· 最新净值日期{' '}
                <span className="font-mono">{navData.nav_date}</span> ·
                区间涨跌幅按复权净值计算（口径异常自动退化用累计/单位净值） · 红涨绿跌
              </div>
              {(devScatter || devScatterLoading) && (
                <div className="rounded-lg border border-tertiary-text/10 px-3 py-2">
                  <div className="mb-1 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-secondary-text">
                    <span className="font-medium text-foreground">当日收益偏移散点</span>
                    <span>
                      持仓报告期 <span className="font-mono">{devScatter?.report_date ?? '--'}</span>
                      {' '}· 参与统计 <span className="font-mono">{devScatter?.fund_count.toLocaleString('zh-CN') ?? '--'}</span> 只
                      {devScatter && <> · 未参与 {devScatter.excluded_count.toLocaleString('zh-CN')} 只</>}
                    </span>
                    <span className="flex items-center gap-1">
                      <span className="inline-block h-2 w-2 rounded-full" style={{ background: '#ef4444' }} />
                      实际跑赢估算（偏移&gt;0）
                    </span>
                    <span className="flex items-center gap-1">
                      <span className="inline-block h-2 w-2 rounded-full" style={{ background: '#10b981' }} />
                      跑输（偏移&lt;0）
                    </span>
                    <span className="text-tertiary-text">虚线为估算=实际，离线越远漂移越大 · 点击散点筛选下方表格</span>
                    {selectedDevPoint && (
                      <span className="flex items-center gap-1.5 rounded-full border border-tertiary-text/30 bg-tertiary-text/5 px-2 py-0.5">
                        <span className="font-medium text-foreground">
                          已选中：{selectedDevPoint.n || selectedDevPoint.c}
                        </span>
                        <span className="font-mono text-tertiary-text">{selectedDevPoint.c}</span>
                        <button
                          type="button"
                          onClick={() => handleScatterSelect(null)}
                          className="text-tertiary-text hover:text-foreground"
                          title="取消筛选"
                        >
                          ×
                        </button>
                      </span>
                    )}
                    {devScatterLoading && <Loader2 className="h-3 w-3 animate-spin" />}
                  </div>
                  {devScatter && (
                    <NavDevScatterChart
                      points={devScatter.points}
                      selectedCode={selectedDevPoint?.c ?? null}
                      onSelectPoint={handleScatterSelect}
                    />
                  )}
                </div>
              )}
              <Table<PublicFundNavItem>
                rowKey="ts_code"
                columns={navColumns}
                dataSource={navData.items}
                size="small"
                loading={navLoading}
                sticky
                expandable={{
                  defaultExpandAllRows: false,
                  expandedRowRender: (record) => (
                    <div className="space-y-2">
                      <FundNavTrendChart tsCode={record.ts_code} fundName={record.name} />
                      <FundHoldingsPanel tsCode={record.ts_code} fundName={record.name} />
                    </div>
                  ),
                }}
                scroll={{ y: 'calc(100vh - 300px)' }}
                pagination={{
                  current: navData.page,
                  pageSize: navData.page_size,
                  total: navData.total,
                  showSizeChanger: true,
                  pageSizeOptions: [20, 50, 100, 200],
                  showTotal: (t, range) => `第 ${range[0]}-${range[1]} 条，共 ${t.toLocaleString('zh-CN')} 只`,
                }}
                onChange={(pag, _filters, sorter) => {
                  const s = Array.isArray(sorter) ? sorter[0] : sorter;
                  if (s && s.order) {
                    setNavSortBy(String(s.field));
                    setNavSortOrder(s.order === 'ascend' ? 'asc' : 'desc');
                  } else if (s && !s.order) {
                    setNavSortBy(null);
                  }
                  if (pag.current !== navPage || pag.pageSize !== navPageSize) {
                    setNavPage(pag.current ?? 1);
                    setNavPageSize(pag.pageSize ?? 50);
                  } else if (s) {
                    // 仅排序变化时回到第 1 页
                    setNavPage(1);
                  }
                }}
              />
            </>
          )
        ) : view === 'swind' ? (
          // 申万行业位置象限：二级行业四指标分位轨迹 2×2 散点图（自带加载与分级选择框）
          <SwQuadrantPanel onStockJump={handleStockJump} />
        ) : view === 'industry' ? (
          !industryData || industryData.industries.length === 0 ? (
            <EmptyState
              title="暂无行业仓位数据"
              description="行业聚合失败或 public_fund_portfolio 表为空"
            />
          ) : filteredIndustryData.industries.length === 0 ? (
            <EmptyState
              title="无匹配行业"
              description={`没有行业匹配关键词「${keyword}」，请更换关键词或清空搜索`}
            />
          ) : (
            <>
              {/* 个股推荐：机会/趋势/过热三分项 + 风险值环比↑、机会值环比↓；支持历史回看 */}
              {stockKdjRecommend && (() => {
                const isReview = recDate != null; // 用户选择了回看日期
                const isLegacyRule = (stockKdjRecommend.rule_version ?? 1) < 2;
                const avgSince = stockKdjRecommend.items.length > 0
                  && stockKdjRecommend.items.every((x) => x.pct_since != null)
                  ? stockKdjRecommend.items.reduce((s, x) => s + (x.pct_since ?? 0), 0) / stockKdjRecommend.items.length
                  : null;
                return (
                <div className="rounded-md border border-white/10 bg-black/20 p-2.5">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="text-sm font-medium text-foreground">
                      {isReview ? `个股推荐回看 · ${stockKdjRecommend.anchor_date}` : '今日个股推荐'}
                      <span className="ml-2 text-[11px] font-normal text-tertiary-text">
                        {isLegacyRule
                          ? '旧口径快照：评分≥70（旧公式）· 风险值较上一交易日上升 · 机会值较上一交易日下降'
                          : '评分≥60 · 趋势确认≥62 · 机会分≥50 · 过热<50 · 风险值较上一交易日上升 · 机会值较上一交易日下降'}
                        {' '}· 浅红底=非基金持仓（最新报告期）
                        {isReview && avgSince != null && (
                          <> · 推荐日 → <span className="font-mono">{stockKdjRecommend.latest_date}</span> 平均{' '}
                            <span className="font-mono font-semibold" style={{ color: avgSince >= 0 ? '#ef4444' : '#22c55e' }}>
                              {avgSince >= 0 ? '+' : ''}{avgSince.toFixed(2)}%
                            </span>
                          </>
                        )}
                        {!isReview && <> · {stockKdjRecommend.anchor_date}</>}
                        <span
                          className="ml-1 rounded border border-white/10 px-1 py-px align-[1px] text-[10px]"
                          title={stockKdjRecommend.from_snapshot ? '读取当日冻结快照（推荐结果不随重算变化）' : '实时计算，结果已存为当日快照'}
                          style={{ color: stockKdjRecommend.from_snapshot ? '#fbbf24' : 'inherit' }}
                        >
                          {stockKdjRecommend.from_snapshot ? '快照' : '实时'}
                        </span>
                      </span>
                    </div>
                    <div className="flex items-center gap-2">
                      {locateHint && <div className="text-[11px]" style={{ color: '#f97316' }}>{locateHint}</div>}
                      {isReview && (
                        <button
                          type="button"
                          onClick={() => void loadRecommend(null)}
                          className="rounded-md border border-white/10 px-2 py-0.5 text-[11px] text-secondary-text hover:text-foreground"
                        >
                          回到今日
                        </button>
                      )}
                      <DatePicker
                        size="small"
                        allowClear={false}
                        value={dayjs(stockKdjRecommend.anchor_date)}
                        onChange={(d) => {
                          if (d) void loadRecommend(d.format('YYYY-MM-DD'));
                        }}
                        disabledDate={(d) => d.isAfter(dayjs(), 'day') || d.day() === 0 || d.day() === 6}
                        placeholder="回看日期"
                        className="w-[120px]"
                      />
                    </div>
                  </div>
                  {recLoading && <div className="mt-1.5 text-[11px] text-tertiary-text">计算中…</div>}
                  {stockKdjRecommend.items.length === 0 ? (
                    <div className="mt-1.5 text-xs text-tertiary-text">
                      {isReview ? '该日无满足条件的个股' : '今日无满足条件的个股（市场暂无「超卖修复 + 右侧进场」信号）'}
                    </div>
                  ) : (
                    <div className="mt-2 grid grid-cols-1 gap-2 md:grid-cols-2 xl:grid-cols-5">
                      {Object.entries(
                        stockKdjRecommend.items.reduce<Record<string, StockKdjRecommendItem[]>>((acc, it) => {
                          const g = it.industry ?? '未分类';
                          (acc[g] ??= []).push(it);
                          return acc;
                        }, {}),
                      )
                        .sort((a, b) => {
                          // 组间按个股数降序（多只排前），同数量按最高评分降序；「未分类」排最后
                          if (a[0] === '未分类') return 1;
                          if (b[0] === '未分类') return -1;
                          if (b[1].length !== a[1].length) return b[1].length - a[1].length;
                          return Math.max(...b[1].map((x) => x.score)) - Math.max(...a[1].map((x) => x.score));
                        })
                        .map(([industry, stocks]) => (
                          <div key={industry} className="rounded-md border border-white/10 bg-black/30 p-2">
                            <div className="flex items-center justify-between border-b border-white/10 pb-1.5">
                              <span className="text-xs font-semibold text-foreground">{industry}</span>
                              <span className="text-[10px] text-tertiary-text">{stocks.length} 只</span>
                            </div>
                            <div className="mt-1.5 space-y-1">
                              {stocks
                                .slice()
                                .sort((a, b) => b.score - a.score)
                                .map((it) => {
                                  const c = it.score >= 70 ? '#22c55e' : it.score >= 50 ? '#eab308' : it.score >= 30 ? '#f97316' : '#ef4444';
                                  const eff = isReview && it.pct_since != null;
                                  return (
                                    <button
                                      key={it.code}
                                      type="button"
                                      onClick={() => locateRecommendStock(it)}
                                      className="flex w-full items-center justify-between rounded px-1.5 py-0.5 text-xs transition-colors hover:bg-white/10"
                                      style={it.in_holdings === false ? { background: 'rgba(239,68,68,0.14)' } : undefined}
                                      title={
                                        `${it.name ?? it.code}（${it.code}）${it.in_holdings === false ? '· 非基金持仓 ' : ''}· 评分 ${it.score} ${it.rating}`
                                        + (it.trend_score != null || it.opportunity_score != null || it.overheat_score != null
                                          ? ` · 趋势确认 ${it.trend_score ?? '--'} / 机会 ${it.opportunity_score ?? '--'} / 过热 ${it.overheat_score ?? '--'}`
                                          : '')
                                        + ` · 风险值 ${it.risk_pct}（↑${it.risk_chg}）· 机会值 ${it.opp_pct}（↓${it.opp_chg}）`
                                        + (eff
                                          ? `\n推荐日收盘 ${it.close_rec} · 次日 ${it.pct_1d}% · 5日 ${it.pct_5d}% · 至今 ${it.pct_since}%`
                                          : '')
                                      }
                                    >
                                      <span className="flex items-center gap-1.5">
                                        <span className="whitespace-nowrap font-medium text-foreground">{it.name ?? it.code}</span>
                                        <span className="text-[10px] text-tertiary-text">{it.code}</span>
                                      </span>
                                      {/* 量比：当日量/5日均量，≥1.5 放量标记（橙红） */}
                                      {it.volume_ratio != null && (
                                        <span
                                          className="flex shrink-0 items-center gap-0.5 whitespace-nowrap text-[10px]"
                                          title="量比 = 当日成交量 ÷ 此前 5 个交易日均量；≥1.5 放量、≥2 剧烈放量，<0.7 缩量"
                                        >
                                          {it.volume_ratio >= 1.5 && (
                                            <span className="rounded px-0.5" style={{ background: 'rgba(249,115,22,0.18)', color: '#f97316' }}>放量</span>
                                          )}
                                          <span
                                            className="font-mono"
                                            style={{
                                              color: it.volume_ratio >= 1.5 ? '#f97316' : it.volume_ratio < 0.7 ? '#22c55e' : '#64748b',
                                              fontWeight: it.volume_ratio >= 1.5 ? 600 : 400,
                                            }}
                                          >
                                            {it.volume_ratio.toFixed(1)}x
                                          </span>
                                        </span>
                                      )}
                                      {eff ? (
                                        <span className="flex shrink-0 items-center gap-1.5 whitespace-nowrap text-[10px] text-tertiary-text">
                                          <span>5日</span>
                                          <span className="font-mono" style={{ color: (it.pct_5d ?? 0) >= 0 ? '#ef4444' : '#22c55e' }}>
                                            {it.pct_5d != null ? `${it.pct_5d >= 0 ? '+' : ''}${it.pct_5d.toFixed(1)}%` : '--'}
                                          </span>
                                          <span className="font-mono text-[11px] font-semibold" style={{ color: (it.pct_since ?? 0) >= 0 ? '#ef4444' : '#22c55e' }}>
                                            {it.pct_since != null ? `${it.pct_since >= 0 ? '+' : ''}${it.pct_since.toFixed(1)}%` : '--'}
                                          </span>
                                        </span>
                                      ) : (
                                        <span className="flex shrink-0 items-center gap-1.5 whitespace-nowrap text-[10px] text-tertiary-text">
                                          <span style={{ color: '#ef4444' }}>↑{it.risk_chg}</span>
                                          <span style={{ color: '#22c55e' }}>↓{it.opp_chg}</span>
                                          <span className="font-mono text-[11px] font-semibold" style={{ color: c }}>{it.score}</span>
                                        </span>
                                      )}
                                    </button>
                                  );
                                })}
                            </div>
                          </div>
                        ))}
                    </div>
                  )}
                </div>
                );
              })()}
              <div className="flex flex-wrap items-start justify-between gap-2">
                <div className="text-xs text-secondary-text">
                  公募持仓总市值 {fmtYi(industryData.total_mkv)} 亿元 ·{' '}
                  {keyword ? (
                    <>关键词「<span className="font-medium text-foreground">{keyword}</span>」匹配{' '}
                    <span className="font-medium text-foreground">{filteredIndustryData.industries.length}</span> 个行业
                    （共 {industryData.industries.length} 个）</>
                  ) : (
                    <>{industryData.industries.length} 个行业</>
                  )} ·
                  基金持仓行业分类：同花顺（已映射 {industryData.mapped_symbols.toLocaleString('zh-CN')} 只，
                  未分类 {industryData.unmapped_symbols.toLocaleString('zh-CN')} 只）· 点击行首箭头展开{industryUniverse === 'all' ? '行业全部个股' : '重仓个股'}，点击展开后的个股行跳转「个股全量」定位
                  {industryData.prev_report_date ? (
                    <> · 环比对比报告期 <span className="font-mono">{industryData.prev_report_date}</span></>
                  ) : (
                    <> · 暂无上期数据，环比不可用</>
                  )}
                  <button
                    onClick={() => setShowIndustryTrend((v) => !v)}
                    className="ml-2 rounded-md border border-white/10 px-2 py-0.5 text-[11px] align-middle"
                    style={{
                      color: showIndustryTrend ? '#e2e8f0' : '#94a3b8',
                      background: showIndustryTrend ? 'rgba(255,255,255,0.12)' : 'transparent',
                    }}
                    title="控制行业展开后是否展示仓位占比变化曲线"
                  >
                    占比变化曲线 {showIndustryTrend ? '开' : '关'}
                  </button>
                </div>
                <Segmented<'holdings' | 'all'>
                  value={industryUniverse}
                  onChange={(v) => setIndustryUniverse(v)}
                  options={[
                    { label: '持仓视角', value: 'holdings' },
                    { label: '全市场', value: 'all' },
                  ]}
                  size="small"
                />
              </div>
              {industryUniverse === 'all' && (
                <div className="text-[11px] leading-4 text-tertiary-text">
                  全市场视角下，各行业展开列表包含该行业全部同花顺已映射个股（含非基金持仓）；行业仓位、持仓市值、持仓个股数、环比及分类计数仍按最新基金报告期统计。
                </div>
              )}
              <Table<PublicFundIndustryItem>
                rowKey="industry"
                columns={industryColumnsWithKdj}
                dataSource={sortedIndustryRows.industries}
                size="small"
                loading={isLoading}
                pagination={false}
                sticky
                scroll={{ x: 1226, y: 'calc(100vh - 260px)' }}
                expandable={{
                  defaultExpandAllRows: false,
                  expandedRowKeys: expandedIndustries,
                  onExpandedRowsChange: (keys) => setExpandedIndustries(keys),
                  expandedRowRender: (record) => (
                    <div className="space-y-3">
                      <IndustryKdjScoreCard industry={record.industry} preloaded={industryKdjMap.get(record.industry)} />
                      {showIndustryTrend && <IndustryTrendChart industry={record.industry} />}
                      {industryUniverse === 'all' && (
                        <div className="text-[11px] text-tertiary-text">
                          行业全部个股 {record.top_stocks.length.toLocaleString('zh-CN')} 只 · 当前基金持仓 {record.stock_count.toLocaleString('zh-CN')} 只
                        </div>
                      )}
                      <Table<PublicFundIndustryItem['top_stocks'][number]>
                        rowKey="symbol"
                        columns={industryStockColumnsWithKdj}
                        dataSource={record.top_stocks}
                        size="small"
                        pagination={false}
                        scroll={{ y: 360 }}
                        onRow={(r) => ({
                          onClick: () => handleStockJump(String(r.symbol).split('.')[0]),
                          style: { cursor: 'pointer' },
                        })}
                        rowClassName={(r) =>
                          highlightSymbol != null && String(r.symbol).split('.')[0] === highlightSymbol
                            ? 'stock-rec-target'
                            : ''
                        }
                      />
                    </div>
                  ),
                  rowExpandable: (record) => record.top_stocks.length > 0,
                }}
              />
              {/* 推荐个股定位高亮样式 */}
              <style>{'.stock-rec-target > td { background: rgba(234,179,8,0.16) !important; }'}</style>
            </>
          )
        ) : view === 'margin' ? (
          marginLoading && !marginData ? (
            <div className="flex items-center justify-center py-16 text-secondary-text">
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              加载中…
            </div>
          ) : !marginData ? (
            <EmptyState
              title="暂无行业两融数据"
              description="industry_margin_daily 表为空，请先运行 scripts/backfill_industry_margin.py"
            />
          ) : filteredMarginData.industries.length === 0 ? (
            <EmptyState
              title="无匹配行业"
              description={`没有行业匹配关键词「${keyword}」，请更换关键词或清空搜索`}
            />
          ) : (
            <>
              <IndustryMarginSignalPanel
                data={marginData}
                onLocate={(name) => setMarginLocate({ name, ts: Date.now() })}
              />
              <IndustryMarginGrid data={filteredMarginData} locate={marginLocate} />
              <IndustryMarginTrendChart />
            </>
          )
        ) : view === 'etf' ? (
          etfLoading && !etfData ? (
            <div className="flex items-center justify-center py-16 text-secondary-text">
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              加载中…
            </div>
          ) : !etfData || etfData.items.length === 0 ? (
            <EmptyState
              title="暂无 ETF 两融数据"
              description="margin_detail 表中无 ETF 记录（沪 51/56/58、深 15 开头代码）"
            />
          ) : (
            <>
              <EtfMarginGrid
                data={etfData}
                keyword={keyword}
                merged={etfMerged}
                group={etfMarginGroup}
                onGroupChange={setEtfMarginGroup}
                onRowClick={(row) => setEtfTrendReq({ name: row.name ?? row.code, ts: Date.now(), scroll: false })}
                signalPanel={
                  etfMarginGroup === '宽基' ? (
                    <MarginSignalPanel
                      onChipClick={(s) => setEtfTrendReq({ name: s.name, ts: Date.now(), scroll: true })}
                    />
                  ) : undefined
                }
              />
              <EtfMarginTrendChart
                candidates={trendCandidates}
                merged={etfMerged}
                topGroup={etfMarginGroup}
                selRequest={etfTrendReq}
              />
            </>
          )
        ) : isHkStockView ? (
          <HkStocksTab
            key={keyword}
            data={hkStocks}
            loading={hkLoading}
            error={hkError}
            keyword={keyword}
          />
        ) : !data || data.items.length === 0 ? (
          <EmptyState
            title="暂无公募持仓数据"
            description="public_fund_portfolio 表为空，请先运行 scripts/backfill_public_fund_portfolio.py"
          />
        ) : (
          <>
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="text-xs text-secondary-text">
                {data.keyword ? (
                  <>关键词「<span className="font-medium text-foreground">{data.keyword}</span>」匹配{' '}
                  <span className="font-medium text-foreground">{data.total_symbols.toLocaleString('zh-CN')}</span> 只个股 ·
                  （全报告期 {data.total_rows.toLocaleString('zh-CN')} 条持仓记录）</>
                ) : (
                  <>共 {data.total_symbols.toLocaleString('zh-CN')} 只个股 · {data.total_rows.toLocaleString('zh-CN')} 条持仓记录 ·
                  按持仓市值降序</>
                )}
                {data.prev_report_date ? (
                  <> · 环比对比报告期 <span className="font-mono">{data.prev_report_date}</span></>
                ) : (
                  <> · 暂无上期数据，环比不可用</>
                )}
                {data.margin_date ? (
                  <> · 融资余额数据日 <span className="font-mono">{data.margin_date}</span>，
                  <span className="text-red-400">红</span> = 较上一交易日上涨，
                  <span className="text-green-400">绿</span> = 下降</>
                ) : null}
                · 数据来源：Tushare fund_portfolio / margin_detail
                <span className="ml-1 text-tertiary-text">
                  （季报仅披露前十大重仓，与中/年报全量持仓的环比数值偏保守，仅供参考）
                </span>
              </div>
              <Segmented<'holdings' | 'all'>
                value={universe}
                onChange={(v) => {
                  setUniverse(v);
                  setPage(1);
                }}
                options={[
                  { label: '持仓视角', value: 'holdings' },
                  { label: '全市场', value: 'all' },
                ]}
                size="small"
              />
              <Segmented<'all' | 'high' | 'mid' | 'low'>
                value={riskFilter}
                onChange={(v) => {
                  setRiskFilter(v);
                  setPage(1);
                }}
                options={[
                  { label: '全部', value: 'all' },
                  { label: '高危', value: 'high' },
                  { label: '中危', value: 'mid' },
                  { label: '提示', value: 'low' },
                ]}
                size="small"
              />
            </div>
            {data.stock_score_intraday && (
              <div className="flex flex-wrap items-center gap-2 text-[11px] text-tertiary-text">
                <span className="rounded border border-amber-400/30 bg-amber-400/10 px-1.5 py-0.5 text-amber-300">
                  盘中临时
                </span>
                <span>
                  技术评分按实时行情临时计算
                  {data.stock_score_as_of
                    ? `（快照 ${scoreSnapshotTime(data.stock_score_as_of) ?? data.stock_score_as_of}）`
                    : ''}
                  ，日线数据完整入库后自动切换为正式日线
                </span>
              </div>
            )}
            <Table<PublicFundPortfolioTopItem>
              rowKey="symbol"
              columns={stockColumns(
                data.margin_date,
                (row) => setRiskModalReq({
                  code: row.symbol.split('.')[0],
                  name: row.name,
                  focusTag: (row.risk_tags ?? '').split(',').filter(Boolean)[0] ?? null,
                }),
                data.stock_score_date,
              )}
              dataSource={data.items}
              size="small"
              loading={isLoading}
              sticky
              expandable={{
                expandedRowRender: (record) => (
                  <StockKdjScoreCard code={record.symbol.split('.')[0]} name={record.name} />
                ),
                rowExpandable: () => true,
              }}
              rowClassName={(r) =>
                stockJump != null && String(r.symbol).split('.')[0] === stockJump.code
                  ? 'stock-jump-target'
                  : ''
              }
              scroll={{ y: 'calc(100vh - 300px)' }}
              pagination={{
                current: data.page,
                pageSize: data.page_size,
                total: data.total_symbols,
                showSizeChanger: true,
                pageSizeOptions: [20, 50, 100, 200],
                showTotal: (t, range) => `第 ${range[0]}-${range[1]} 条，共 ${t.toLocaleString('zh-CN')} 只`,
              }}
              onChange={(pag, _filters, sorter) => {
                const s = Array.isArray(sorter) ? sorter[0] : sorter;
                if (s && s.order) {
                  setSortBy(String(s.field));
                  setSortOrder(s.order === 'ascend' ? 'asc' : 'desc');
                } else if (s && !s.order) {
                  setSortBy(null);
                }
                if (pag.current !== page || pag.pageSize !== pageSize) {
                  setPage(pag.current ?? 1);
                  setPageSize(pag.pageSize ?? 50);
                } else if (s) {
                  // 仅排序变化时回到第 1 页
                  setPage(1);
                }
              }}
            />
            {/* 行业仓位跳转个股定位高亮样式 */}
            <style>{'.stock-jump-target > td { background: rgba(234,179,8,0.16) !important; }'}</style>
          </>
        )}
      </div>
      <RiskAnnouncementModal req={riskModalReq} onClose={() => setRiskModalReq(null)} />
    </AppPage>
  );
};

export default PublicFundPage;
