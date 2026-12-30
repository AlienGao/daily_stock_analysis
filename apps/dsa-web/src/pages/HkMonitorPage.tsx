import type React from 'react';
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
// 日内数据 Tab 下线（含分钟 BOLL 报警弹窗）：恢复时改回 import { Modal, Table, Tabs }
import { Table, Tabs } from 'antd';
import type { ColumnsType, SorterResult, SortOrder } from 'antd/es/table/interface';
import { Loader2, RefreshCw, Search } from 'lucide-react';
import { useSearchParams } from 'react-router-dom';
import {
  AppPage,
  Button,
  EmptyState,
  IndicatorSignalIcons,
  INDICATOR_COLUMN_TITLE,
  TECH_SCORE_TOOLTIP,
  TechnicalScoreBadge,
  TechnicalScorePartsTags,
} from '../components/common';
import { CandlestickMiniChart } from '../components/charts/CandlestickMiniChart';
import {
  hkStockApi,
  type HkAfternoonRiseItem,
  type HkBollPickItem,
  // 日内数据 Tab 下线（含分钟 BOLL 报警弹窗）：恢复时一并启用 HkMinuteBollAlertItem
  // type HkMinuteBollAlertItem,
  type HkRecentDeclineEndingResponse,
  type HkStockKLineItem,
  type HkStockListItem,
  // 日内数据 Tab 下线：恢复时一并启用 HkStockRealtimeItem
  // type HkStockRealtimeItem,
} from '../api/hkMonitor';
import { calcBollBandWidthPct, compareBollBandWidth } from '../utils/hkBollBandwidth';
import { filterRecentDrawdowns, filterRecentGains } from '../utils/hkMonitorDrawdown';
import { mergeHkRealtimeBollPicks, mergeHkRealtimeItems, resolveHkRealtimePriceDate } from '../utils/hkMonitorRealtime';
import { sortHkItemsByPctChangeDesc } from '../utils/hkMonitorSort';

const fmtPct = (v?: number | null) => {
  if (v == null || Number.isNaN(v)) return '--';
  const sign = v >= 0 ? '+' : '';
  return `${sign}${v.toFixed(2)}%`;
};

// 表格表体独立滚动高度：视口可用高度减去统计行 / 表头 / 分页，使整表高度适配视口、页面不再随表格拉长
const MIN_TABLE_BODY_HEIGHT = 200;
const MIN_PANEL_HEIGHT = 320;
const VIEWPORT_BOTTOM_GAP = 16;

const measureViewportFitHeight = (root: HTMLElement): number => {
  const top = root.getBoundingClientRect().top;
  return Math.max(MIN_PANEL_HEIGHT, Math.floor(window.innerHeight - top - VIEWPORT_BOTTOM_GAP));
};

const measureTableBodyScrollHeight = (root: HTMLElement): number => {
  const wrapper = root.querySelector('.ant-table-wrapper');
  if (!wrapper) return 0;
  const available = measureViewportFitHeight(root);
  const label = root.firstElementChild as HTMLElement | null;
  const labelHeight = label && label !== wrapper ? label.getBoundingClientRect().height : 0;
  const thead = wrapper.querySelector('.ant-table-thead');
  const headerHeight = thead ? thead.getBoundingClientRect().height : 39;
  const pagination = wrapper.querySelector('.ant-table-pagination');
  const paginationHeight = pagination ? pagination.getBoundingClientRect().height : 0;
  const bodyHeight = Math.floor(available - labelHeight - headerHeight - paginationHeight - 2);
  return Math.max(MIN_TABLE_BODY_HEIGHT, bodyHeight);
};

const pctColor = (v?: number | null) => {
  if (v == null || Number.isNaN(v)) return 'text-secondary-text';
  return v >= 0 ? 'text-red-400' : 'text-emerald-400';
};

const kdjScoreColor = (v: number) => (
  v >= 70 ? '#22c55e' : v >= 50 ? '#eab308' : v >= 30 ? '#f97316' : '#ef4444'
);

// 右侧面板列表复用主表最新交易日技术评分，hover 可见趋势/机会/过热分项
const ScoreBadgeCell: React.FC<{ item?: HkStockListItem; className?: string }> = ({ item, className = '' }) => (
  item?.kdj_score != null ? (
    <TechnicalScoreBadge
      score={item.kdj_score}
      parts={{
        trend_score: item.trend_score,
        opportunity_score: item.opportunity_score,
        overheat_score: item.overheat_score,
      }}
      color={kdjScoreColor(item.kdj_score)}
      className={`!shrink-0 !px-1 !py-0 !text-[10px] !font-medium ${className}`}
    />
  ) : null
);

const kdjRatingColor = (v: string) => (
  v === '积极参与' ? '#22c55e' : v === '逢低布局' ? '#eab308' : v === '观望' ? '#f97316' : '#ef4444'
);

const compareNullableScore = (
  a: number | null | undefined,
  b: number | null | undefined,
  sortOrder?: SortOrder | null,
) => {
  if (a == null) return b == null ? 0 : sortOrder === 'descend' ? -1 : 1;
  if (b == null) return sortOrder === 'descend' ? 1 : -1;
  return a - b;
};

const fmtPrice = (v?: number | null) => (v == null || Number.isNaN(v) ? '--' : v.toFixed(3));
const minuteLabel = (v?: string | null) => (v && v.length >= 16 ? v.slice(11, 16) : '--');

const shortDateLabel = (v?: string | null) => {
  const normalized = v ? String(v).replaceAll('-', '') : '';
  return /^\d{8}$/.test(normalized) ? `${normalized.slice(4, 6)}-${normalized.slice(6, 8)}` : '--';
};

const fullDateLabel = (v?: string | null) => {
  const normalized = v ? String(v).replaceAll('-', '') : '';
  return /^\d{8}$/.test(normalized) ? `${normalized.slice(0, 4)}-${normalized.slice(4, 6)}-${normalized.slice(6, 8)}` : '--';
};

const datedColumnTitle = (
  title: React.ReactNode,
  date?: string | null,
  options?: { align?: 'center' | 'right'; titleAttr?: string },
) => (
  <span
    className={`flex flex-col leading-tight ${options?.align === 'right' ? 'items-end' : 'items-center'}`}
    title={options?.titleAttr}
  >
    <span className="whitespace-nowrap">{title}</span>
    <span className="mt-0.5 whitespace-nowrap font-mono text-[10px] font-normal leading-none tabular-nums text-tertiary-text">
      {fullDateLabel(date)}
    </span>
  </span>
);

const calcDistPct = (price?: number | null, band?: number | null) => {
  if (price == null || band == null || !Number.isFinite(price) || !Number.isFinite(band) || band <= 0) return null;
  return Number((((price - band) / band) * 100).toFixed(2));
};

const DEFAULT_TABLE_SORT = { columnKey: 'pct_change', order: 'descend' as SortOrder };

const calcLatestConsecutiveDrawdown = (
  bars: Array<{ date: string; close: number }>,
): { pct: number; days: number; startDate: string; endDate: string } | null => {
  let endIdx = bars.length - 1;
  while (endIdx > 0) {
    while (endIdx > 0 && bars[endIdx].close >= bars[endIdx - 1].close) endIdx -= 1;
    if (endIdx <= 0) return null;

    let startIdx = endIdx;
    while (startIdx > 0 && bars[startIdx].close < bars[startIdx - 1].close) startIdx -= 1;
    const days = endIdx - startIdx;
    if (days >= 2) {
      return {
        pct: Number((((bars[endIdx].close - bars[startIdx].close) / bars[startIdx].close) * 100).toFixed(2)),
        days,
        startDate: bars[startIdx].date,
        endDate: bars[endIdx].date,
      };
    }
    endIdx = startIdx - 1;
  }
  return null;
};

const calcLatestConsecutiveGain = (
  bars: Array<{ date: string; close: number }>,
): { pct: number; days: number; startDate: string; endDate: string } | null => {
  let endIdx = bars.length - 1;
  while (endIdx > 0) {
    while (endIdx > 0 && bars[endIdx].close <= bars[endIdx - 1].close) endIdx -= 1;
    if (endIdx <= 0) return null;

    let startIdx = endIdx;
    while (startIdx > 0 && bars[startIdx].close > bars[startIdx - 1].close) startIdx -= 1;
    const days = endIdx - startIdx;
    if (days >= 2) {
      return {
        pct: Number((((bars[endIdx].close - bars[startIdx].close) / bars[startIdx].close) * 100).toFixed(2)),
        days,
        startDate: bars[startIdx].date,
        endDate: bars[endIdx].date,
      };
    }
    endIdx = startIdx - 1;
  }
  return null;
};

const patchItemFromKlines = (item: HkStockListItem, klines: HkStockKLineItem[]): HkStockListItem => {
  const bars = klines.filter(bar => bar.close != null && Number.isFinite(bar.close));
  const latest = bars.at(-1);
  if (!latest) return item;

  const prev = [...bars].reverse().find(bar => bar.date < latest.date && bar.close > 0);
  const pctChange = prev ? Number((((latest.close - prev.close) / prev.close) * 100).toFixed(2)) : item.pct_change;

  const loadedHighs = klines
    .map(bar => bar.high)
    .filter((high): high is number => high != null && Number.isFinite(high) && high > 0);
  const highNPrice = item.high_n_price != null
    ? Math.max(item.high_n_price, latest.close, ...loadedHighs)
    : null;
  const drawdownPct = highNPrice != null && highNPrice > 0 && latest.close > 0
    ? Number((((latest.close - highNPrice) / highNPrice) * 100).toFixed(2))
    : item.drawdown_pct ?? null;
  const latestConsecutiveDrawdown = calcLatestConsecutiveDrawdown(bars);
  const latestConsecutiveGain = calcLatestConsecutiveGain(bars);

  return {
    ...item,
    latest_price: latest.close,
    pct_change: pctChange,
    boll_mid: latest.boll_mid ?? item.boll_mid ?? null,
    boll_upper: latest.boll_upper ?? item.boll_upper ?? null,
    boll_lower: latest.boll_lower ?? item.boll_lower ?? null,
    boll_mid_dist_pct: calcDistPct(latest.close, latest.boll_mid) ?? item.boll_mid_dist_pct ?? null,
    boll_upper_dist_pct: calcDistPct(latest.close, latest.boll_upper) ?? item.boll_upper_dist_pct ?? null,
    boll_lower_dist_pct: calcDistPct(latest.close, latest.boll_lower) ?? item.boll_lower_dist_pct ?? null,
    high_n_price: highNPrice,
    drawdown_pct: drawdownPct,
    latest_consecutive_drawdown_pct: latestConsecutiveDrawdown?.pct ?? item.latest_consecutive_drawdown_pct ?? null,
    latest_consecutive_drawdown_days: latestConsecutiveDrawdown?.days ?? item.latest_consecutive_drawdown_days ?? null,
    latest_consecutive_drawdown_start_date: latestConsecutiveDrawdown?.startDate
      ?? item.latest_consecutive_drawdown_start_date ?? null,
    latest_consecutive_drawdown_end_date: latestConsecutiveDrawdown?.endDate
      ?? item.latest_consecutive_drawdown_end_date ?? null,
    latest_consecutive_gain_pct: latestConsecutiveGain?.pct ?? item.latest_consecutive_gain_pct ?? null,
    latest_consecutive_gain_days: latestConsecutiveGain?.days ?? item.latest_consecutive_gain_days ?? null,
    latest_consecutive_gain_start_date: latestConsecutiveGain?.startDate
      ?? item.latest_consecutive_gain_start_date ?? null,
    latest_consecutive_gain_end_date: latestConsecutiveGain?.endDate
      ?? item.latest_consecutive_gain_end_date ?? null,
  };
};

const BollDistanceCell: React.FC<{ distance?: number | null; bandPrice?: number | null }> = ({ distance, bandPrice }) => (
  <span
    className={`whitespace-nowrap font-mono text-xs tabular-nums ${pctColor(distance)}`}
    title={bandPrice == null ? undefined : `轨道价 ${fmtPrice(bandPrice)}`}
  >
    {fmtPct(distance)}
  </span>
);

// ── BOLL 推荐卡片 ─────────────────────────────────────────

const mapBandClass: Record<string, string> = {
  upper: 'text-orange-400',
  mid: 'text-sky-400',
  lower: 'text-pink-400',
};

const mapBandLabel: Record<string, string> = {
  upper: '上轨',
  mid: '中轨',
  lower: '下轨',
};

// 左侧列表行背景色，与右侧 BOLL 推荐（mapBandClass）字体颜色一一对应：
// 上轨橙 / 中轨天蓝 / 下轨粉，便于左右联动定位。
const mapBandBg: Record<string, string> = {
  upper: 'bg-orange-500/10',
  mid: 'bg-sky-500/10',
  lower: 'bg-pink-500/10',
};

const BollPickCard: React.FC<{
  item: HkBollPickItem;
  active: boolean;
  scoreItem?: HkStockListItem;
  onSelect: (hkCode: string) => void;
}> = ({ item, active, scoreItem, onSelect }) => (
  <button
    type="button"
    onClick={() => onSelect(item.hk_code)}
    className={`w-full rounded-lg border px-2 py-1.5 text-left transition-colors ${
      active
        ? 'border-primary/40 bg-primary/10 ring-1 ring-primary/30'
        : 'border-border/15 bg-muted/20 hover:border-border/30 hover:bg-muted/35'
    }`}
  >
    <div className="flex min-w-0 items-center gap-1">
      <span className="min-w-0 truncate text-xs font-medium text-foreground">{item.name}</span>
      <ScoreBadgeCell item={scoreItem} />
    </div>
    <div className="font-mono text-[10px] text-tertiary-text">{item.hk_code}</div>
    <div className="mt-1 flex items-center justify-between gap-2 text-[10px]">
      <span className="text-tertiary-text">现价</span>
      <span className="font-mono tabular-nums">{item.close.toFixed(3)}</span>
    </div>
    <div className="mt-0.5 flex items-center justify-between gap-2 text-[10px]">
      <span className="text-tertiary-text">距轨道</span>
      <span className={`font-mono tabular-nums ${item.dist_pct != null ? pctColor(item.dist_pct) : ''}`}>
        {fmtPct(item.dist_pct)}
      </span>
    </div>
    <div className="mt-0.5 text-[10px] text-tertiary-text">
      BOLL <span className={mapBandClass[item.band] || ''}>{mapBandLabel[item.band] || item.band}</span>
    </div>
  </button>
);

const BollPickColumn: React.FC<{
  title: string;
  titleClass: string;
  items: HkBollPickItem[];
  loading: boolean;
  emptyText: string;
  activeHkCode: string;
  scoreByCode: Map<string, HkStockListItem>;
  onSelect: (hkCode: string) => void;
}> = ({ title, titleClass, items, loading, emptyText, activeHkCode, scoreByCode, onSelect }) => (
  <div className="flex h-full min-h-0 flex-col overflow-hidden rounded-lg border border-border/15 bg-muted/10">
    <div className={`shrink-0 border-b border-border/15 px-2 py-1.5 text-[11px] font-medium ${titleClass}`}>
      {title} <span className="ml-1 font-normal text-tertiary-text">({items.length})</span>
    </div>
    <div className="min-h-0 flex-1 overflow-y-auto p-1.5">
      {loading ? (
        <div className="flex items-center justify-center gap-1.5 py-6 text-[10px] text-tertiary-text">
          <Loader2 className="h-3 w-3 animate-spin" />加载中…
        </div>
      ) : !items.length ? (
        <div className="py-6 text-center text-[10px] text-tertiary-text">{emptyText}</div>
      ) : (
        <div className="space-y-1">
          {items.map(item => (
            <BollPickCard
              key={item.hk_code}
              item={item}
              active={activeHkCode === item.hk_code}
              scoreItem={scoreByCode.get(item.hk_code)}
              onSelect={onSelect}
            />
          ))}
        </div>
      )}
    </div>
  </div>
);

const BollPickPanel: React.FC<{
  loading: boolean;
  picks: HkBollPickItem[];
  // 日内数据 Tab 下线，以下 props 暂不展示，恢复时同步启用
  // intradayDrawdowns: HkStockRealtimeItem[];
  // minuteGainers: HkStockRealtimeItem[];
  // minuteBollAlerts: HkMinuteBollAlertItem[];
  // realtimeUpdatedAt?: string | null;
  drawdownItems: HkStockListItem[];
  recentTradeDates: readonly string[];
  declineEndings: HkRecentDeclineEndingResponse | null;
  afternoonRisers: HkAfternoonRiseItem[];
  afternoonScanned: number;
  activeHkCode: string;
  onSelect: (hkCode: string) => void;
  className?: string;
}> = ({ loading, picks, drawdownItems, recentTradeDates, declineEndings, afternoonRisers, afternoonScanned, activeHkCode, onSelect, className = '' }) => {
  const upperPicks = useMemo(() => picks.filter(p => p.band === 'upper'), [picks]);
  const midPicks = useMemo(() => picks.filter(p => p.band === 'mid'), [picks]);
  const lowerPicks = useMemo(() => picks.filter(p => p.band === 'lower'), [picks]);
  const recentDrawdowns = useMemo(
    () => filterRecentDrawdowns(drawdownItems, recentTradeDates),
    [drawdownItems, recentTradeDates],
  );
  const recentGains = useMemo(
    () => filterRecentGains(drawdownItems, recentTradeDates),
    [drawdownItems, recentTradeDates],
  );
  // 主表最新评分索引，供 BOLL 推荐 / 最近回撤 / 最大涨幅 / 近3日止跌共用
  const scoreByCode = useMemo(() => {
    const map = new Map<string, HkStockListItem>();
    for (const item of drawdownItems) map.set(item.hk_code, item);
    return map;
  }, [drawdownItems]);
  // 只记录首次突破的时刻，按首次突破时间倒序（最近突破在最上）；用副本排序，避免就地改 state
  const afternoonRiserRows = useMemo(
    () => [...afternoonRisers].sort((a, b) => b.first_cross_time.localeCompare(a.first_cross_time)),
    [afternoonRisers],
  );

  return (
    <div className={`flex h-full max-h-full min-h-0 flex-col overflow-hidden rounded-xl border border-border/20 bg-card/40 ${className}`}>
      <Tabs
        defaultActiveKey="boll"
        size="small"
        tabBarGutter={16}
        tabBarStyle={{ margin: 0, paddingInline: 12 }}
        className="right-panel-tabs flex h-full min-h-0 flex-1 flex-col"
        items={[
          {
            key: 'boll',
            label: <span className="text-xs font-medium">BOLL 推荐</span>,
            children: (
              <div className="flex h-full min-h-0 flex-col">
                <div className="shrink-0 border-b border-border/15 px-3 py-2 text-[11px] text-tertiary-text">
                  收盘价距 BOLL(20,2) 轨道 ±1.5%
                </div>
                <div className="grid min-h-0 flex-1 grid-cols-3 grid-rows-1 gap-2 overflow-hidden p-2">
                  <BollPickColumn title="上轨附近" titleClass="text-orange-400" items={upperPicks} loading={loading} emptyText="暂无" activeHkCode={activeHkCode} scoreByCode={scoreByCode} onSelect={onSelect} />
                  <BollPickColumn title="中轨附近" titleClass="text-sky-400" items={midPicks} loading={loading} emptyText="暂无" activeHkCode={activeHkCode} scoreByCode={scoreByCode} onSelect={onSelect} />
                  <BollPickColumn title="下轨附近" titleClass="text-pink-400" items={lowerPicks} loading={loading} emptyText="暂无" activeHkCode={activeHkCode} scoreByCode={scoreByCode} onSelect={onSelect} />
                </div>
              </div>
            ),
          },
          // {
          //   key: 'afternoonRise',
          //   label: <span className="text-xs font-medium">下午上涨</span>,
          //   children: (
          //     <div className="flex h-full min-h-0 flex-col px-3 pb-3">
          //       <section className="flex min-h-0 flex-1 flex-col py-2">
          //         <div className="flex shrink-0 items-center justify-between gap-2">
          //           <div className="text-xs font-medium text-foreground">下午首次突破上午收盘价</div>
          //           <span className="font-mono text-[9px] text-tertiary-text">
          //             {afternoonRisers.length}/{afternoonScanned} 只
          //           </span>
          //         </div>
          //         <div className="mt-1 grid shrink-0 grid-cols-[44px_minmax(0,1fr)_60px] items-center gap-1 px-1 text-[9px] text-tertiary-text">
          //           <span>时间</span>
          //           <span>名称</span>
          //           <span className="text-right" title="首次超过上午收盘价时的涨幅">突破</span>
          //         </div>
          //         <div className="mt-0.5 min-h-0 flex-1 space-y-0.5 overflow-y-auto">
          //           {afternoonRiserRows.length ? afternoonRiserRows.map(item => (
          //             <button
          //               type="button"
          //               key={item.hk_code}
          //               onClick={() => onSelect(item.hk_code)}
          //               title={`上午收盘 ${fmtPrice(item.morning_close)} · ${minuteLabel(item.first_cross_time)} 首次突破（${fmtPrice(item.first_cross_price)}，${fmtPct(item.cross_gain_pct)}）`}
          //               className="grid w-full grid-cols-[44px_minmax(0,1fr)_60px] items-center gap-1 rounded px-1 py-0.5 text-left text-[10px] hover:bg-muted/30"
          //             >
          //               <span className="font-mono text-[10px] text-tertiary-text">{minuteLabel(item.first_cross_time)}</span>
          //               <span className="min-w-0 truncate text-foreground">{item.name || item.hk_code}</span>
          //               <span className={`text-right font-mono ${pctColor(item.cross_gain_pct)}`}>{fmtPct(item.cross_gain_pct)}</span>
          //             </button>
          //           )) : (
          //             <div className="py-1 text-[10px] text-tertiary-text">
          //               {afternoonScanned ? '暂无个股下午突破上午收盘价' : '暂无上午收盘数据'}
          //             </div>
          //           )}
          //         </div>
          //       </section>
          //     </div>
          //   ),
          // },
          // 日内数据 Tab 暂时下线：如需恢复，同时启用本文件内标注「日内数据 Tab 下线」的 props / state / 赋值
          /*
          {
            key: 'intraday',
            label: <span className="text-xs font-medium">日内数据</span>,
            children: (
              <div className="flex h-full min-h-0 flex-col px-3 pb-3">
                <section className="shrink-0 py-2">
                  <div className="flex items-center justify-between gap-2">
                    <div className="text-xs font-medium text-foreground">日内分钟连续最大回撤 Top 5</div>
                    {realtimeUpdatedAt && (
                      <span className="shrink-0 font-mono text-[9px] text-tertiary-text">{minuteLabel(realtimeUpdatedAt)}</span>
                    )}
                  </div>
                  <div className="mt-1 space-y-0.5">
                    {intradayDrawdowns.length ? intradayDrawdowns.map((item, index) => (
                      <button
                        type="button"
                        key={item.hk_code}
                        onClick={() => onSelect(item.hk_code)}
                        title={item.intraday_consecutive_drawdown_minutes != null
                          ? `连续 ${item.intraday_consecutive_drawdown_minutes} 分钟`
                          : undefined}
                        className="grid w-full grid-cols-[18px_minmax(0,1fr)_86px_58px] items-center gap-1 rounded px-1 py-0.5 text-left text-[10px] hover:bg-muted/30"
                      >
                        <span className="font-mono text-[9px] text-tertiary-text">{index + 1}</span>
                        <span className="min-w-0 truncate text-foreground">{item.name || item.hk_code}</span>
                        <span className="whitespace-nowrap text-center font-mono text-[10px] text-tertiary-text">
                          {minuteLabel(item.intraday_consecutive_drawdown_start_time)} → {minuteLabel(item.intraday_consecutive_drawdown_end_time)}
                        </span>
                        <span className="text-right font-mono text-emerald-400">{fmtPct(item.intraday_consecutive_drawdown_pct)}</span>
                      </button>
                    )) : <div className="py-1 text-[10px] text-tertiary-text">暂无日内连续回撤</div>}
                  </div>
                </section>
                <section className="shrink-0 border-t border-border/15 py-2">
                  <div className="flex items-center justify-between gap-2">
                    <div className="text-xs font-medium text-foreground">分钟涨幅 Top 5</div>
                    {realtimeUpdatedAt && (
                      <span className="shrink-0 font-mono text-[9px] text-tertiary-text">{minuteLabel(realtimeUpdatedAt)}</span>
                    )}
                  </div>
                  <div className="mt-1 space-y-0.5">
                    {minuteGainers.length ? minuteGainers.map((item, index) => (
                      <button
                        type="button"
                        key={item.hk_code}
                        onClick={() => onSelect(item.hk_code)}
                        className="grid w-full grid-cols-[18px_minmax(0,1fr)_86px_58px] items-center gap-1 rounded px-1 py-0.5 text-left text-[10px] hover:bg-muted/30"
                      >
                        <span className="font-mono text-[9px] text-tertiary-text">{index + 1}</span>
                        <span className="min-w-0 truncate text-foreground">{item.name || item.hk_code}</span>
                        <span className="whitespace-nowrap text-center font-mono text-[10px] text-tertiary-text">
                          {minuteLabel(item.minute_change_start_time)} → {minuteLabel(item.minute_change_end_time)}
                        </span>
                        <span className={`text-right font-mono ${pctColor(item.minute_change_pct)}`}>
                          {fmtPct(item.minute_change_pct)}
                        </span>
                      </button>
                    )) : <div className="py-1 text-[10px] text-tertiary-text">暂无分钟涨幅</div>}
                  </div>
                </section>
                <section className="flex min-h-0 flex-1 flex-col border-t border-border/15 py-2">
                  <div className="flex shrink-0 items-center justify-between gap-2">
                    <div className="text-xs font-medium text-foreground">今日 BOLL 报警</div>
                    <span className="font-mono text-[9px] text-tertiary-text">{minuteBollAlerts.length} 条</span>
                  </div>
                  <div className="mt-1 min-h-0 flex-1 space-y-0.5 overflow-y-auto">
                    {minuteBollAlerts.length ? minuteBollAlerts.map(alert => (
                      <button
                        type="button"
                        key={alert.id}
                        onClick={() => onSelect(alert.hk_code)}
                        className="grid w-full grid-cols-[minmax(0,1fr)_42px_48px_52px] items-center gap-1 rounded px-1 py-0.5 text-left text-[10px] hover:bg-muted/30"
                      >
                        <span className="min-w-0 truncate text-foreground">{alert.name || alert.hk_code}</span>
                        <span className="font-mono text-[10px] text-tertiary-text">{minuteLabel(alert.bar_time)}</span>
                        <span className="text-center text-[10px] text-sky-400">{alert.band_label || (alert.band === 'lower' ? '下轨' : '中轨')}</span>
                        <span className={`text-right font-mono text-[10px] ${pctColor(alert.distance_pct)}`}>{fmtPct(alert.distance_pct)}</span>
                      </button>
                    )) : <div className="py-1 text-[10px] text-tertiary-text">今日暂无报警</div>}
                  </div>
                </section>
              </div>
            ),
          },
          */
          {
            key: 'drawdown',
            label: <span className="text-xs font-medium">最近最大回撤</span>,
            children: (
              <div className="h-full overflow-y-auto px-3 pb-3">
                <section className="py-2">
                  <div className="flex items-center justify-between gap-2">
                    <div className="text-xs font-medium text-foreground">最近结束的最高回撤</div>
                    <span className="font-mono text-[9px] text-tertiary-text">{recentDrawdowns.length} 条</span>
                  </div>
                  <div className="mt-1 space-y-1">
                    {recentDrawdowns.length ? recentDrawdowns.map(item => (
                      <button type="button" key={item.hk_code} onClick={() => onSelect(item.hk_code)} className="grid w-full grid-cols-[minmax(0,1fr)_180px_56px] items-center gap-2 rounded px-1 py-0.5 text-left text-[10px] hover:bg-muted/30">
                        <span className="flex min-w-0 items-center gap-1 text-foreground">
                          <span className="min-w-0 truncate">{item.name || item.hk_code}</span>
                          <ScoreBadgeCell item={scoreByCode.get(item.hk_code)} />
                        </span>
                        <span className="truncate whitespace-nowrap text-center font-mono text-[9px] text-tertiary-text">
                          {item.latest_consecutive_drawdown_start_date || '--'} ~ {item.latest_consecutive_drawdown_end_date || '--'}
                        </span>
                        <span className="text-right font-mono text-emerald-400">{fmtPct(item.latest_consecutive_drawdown_pct)}</span>
                      </button>
                    )) : <div className="py-1 text-[10px] text-tertiary-text">暂无最近连续回撤</div>}
                  </div>
                </section>
              </div>
            ),
          },
          {
            key: 'gain',
            label: <span className="text-xs font-medium">最近最大涨幅</span>,
            children: (
              <div className="h-full overflow-y-auto px-3 pb-3">
                <section className="py-2">
                  <div className="flex items-center justify-between gap-2">
                    <div className="text-xs font-medium text-foreground">最近结束的最高涨幅</div>
                    <span className="font-mono text-[9px] text-tertiary-text">{recentGains.length} 条</span>
                  </div>
                  <div className="mt-1 space-y-1">
                    {recentGains.length ? recentGains.map(item => (
                      <button type="button" key={item.hk_code} onClick={() => onSelect(item.hk_code)} className="grid w-full grid-cols-[minmax(0,1fr)_180px_56px] items-center gap-2 rounded px-1 py-0.5 text-left text-[10px] hover:bg-muted/30">
                        <span className="flex min-w-0 items-center gap-1 text-foreground">
                          <span className="min-w-0 truncate">{item.name || item.hk_code}</span>
                          <ScoreBadgeCell item={scoreByCode.get(item.hk_code)} />
                        </span>
                        <span className="truncate whitespace-nowrap text-center font-mono text-[9px] text-tertiary-text">
                          {item.latest_consecutive_gain_start_date || '--'} ~ {item.latest_consecutive_gain_end_date || '--'}
                        </span>
                        <span className={`text-right font-mono ${pctColor(item.latest_consecutive_gain_pct)}`}>{fmtPct(item.latest_consecutive_gain_pct)}</span>
                      </button>
                    )) : <div className="py-1 text-[10px] text-tertiary-text">暂无最近连续上涨</div>}
                  </div>
                </section>
              </div>
            ),
          },
          {
            key: 'stopfall',
            label: <span className="text-xs font-medium">近3日止跌</span>,
            children: (
              <div className="h-full overflow-y-auto px-3 pb-3">
                <section className="py-2">
                  <div className="flex items-center justify-between gap-2">
                    <div className="text-xs font-medium text-foreground">近 3 个交易日刚结束下跌（需连收两根阳线）</div>
                    <span className="font-mono text-[9px] text-tertiary-text">{declineEndings?.total ?? 0} 只</span>
                  </div>
                  {declineEndings && (
                    <div className="mt-1 flex flex-wrap gap-x-3 gap-y-0.5 font-mono text-[9px] text-tertiary-text">
                      <span>平均连跌 {declineEndings.summary.avg_decline_days?.toFixed(1) ?? '--'} 天</span>
                      <span>平均跌幅 {fmtPct(declineEndings.summary.avg_drawdown_pct)}</span>
                      <span>平均反弹 {fmtPct(declineEndings.summary.avg_rebound_pct)}</span>
                    </div>
                  )}
                  <div className="mt-1 space-y-1">
                    {declineEndings && declineEndings.items.length ? declineEndings.items.map(item => (
                      <button
                        type="button"
                        key={item.hk_code}
                        onClick={() => onSelect(item.hk_code)}
                        title={`连跌 ${item.decline_days} 个交易日：${fullDateLabel(item.start_date)} 至 ${fullDateLabel(item.end_date)}，止跌后 ${item.rebound_days} 个交易日${item.rebound_pct != null ? `反弹 ${fmtPct(item.rebound_pct)}` : ''}`}
                        className="grid w-full grid-cols-[minmax(0,1fr)_114px_104px] items-center gap-1 rounded px-1 py-0.5 text-left text-[10px] hover:bg-muted/30"
                      >
                        <span className="flex min-w-0 items-center gap-1 text-foreground">
                          <span className="min-w-0 truncate">{item.name || item.hk_code}</span>
                          <ScoreBadgeCell item={scoreByCode.get(item.hk_code)} />
                        </span>
                        <span className="truncate whitespace-nowrap text-center font-mono text-[9px] text-tertiary-text">
                          连跌{item.decline_days}天 · {shortDateLabel(item.start_date)}→{shortDateLabel(item.end_date)}
                        </span>
                        <span className="whitespace-nowrap text-right font-mono text-[10px]">
                          <span className="text-emerald-400">{fmtPct(item.drawdown_pct)}</span>
                          <span className="text-tertiary-text"> → </span>
                          <span className={pctColor(item.rebound_pct)}>{fmtPct(item.rebound_pct)}</span>
                        </span>
                      </button>
                    )) : <div className="py-1 text-[10px] text-tertiary-text">暂无近 3 日止跌个股</div>}
                  </div>
                </section>
              </div>
            ),
          },
        ]}
      />
    </div>
  );
};

// ── K 线图 ────────────────────────────────────────────────

const KLineChart: React.FC<{ data: HkStockKLineItem[]; loading: boolean }> = ({ data, loading }) => {
  const chartData = useMemo(() => data
    .filter(d => Number.isFinite(Number(d.close)) && Number(d.close) > 0)
    .map(d => ({
      date: d.date,
      price: Number(d.close),
      open: d.open == null ? Number(d.close) : Number(d.open),
      high: d.high == null ? Number(d.close) : Number(d.high),
      low: d.low == null ? Number(d.close) : Number(d.low),
    })), [data]);

  if (loading) return <div className="flex h-48 items-center justify-center text-secondary-text"><Loader2 className="mr-2 h-4 w-4 animate-spin" />加载 K 线…</div>;
  if (!chartData.length) return <div className="py-6 text-center text-sm text-secondary-text">暂无日 K 线数据</div>;

  return (
    <div className="w-full min-w-0">
      <div className="mb-1 text-xs text-tertiary-text">共 {chartData.length} 个交易日</div>
      <div className="overflow-x-auto">
        <CandlestickMiniChart data={chartData} height={200} barPitch={6} overlay="boll" />
      </div>
    </div>
  );
};

const ExpandPanel: React.FC<{
  record: HkStockListItem;
  onKlinesLoaded: (hkCode: string, klines: HkStockKLineItem[]) => void;
}> = ({ record, onKlinesLoaded }) => {
  const [klines, setKlines] = useState<HkStockKLineItem[]>([]);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    void hkStockApi.getKlines(record.hk_code)
      .then(resp => {
        if (!cancelled) {
          setKlines(resp.data);
          onKlinesLoaded(record.hk_code, resp.data);
          setLoading(false);
        }
      })
      .catch(() => { if (!cancelled) setLoading(false); });
    return () => { cancelled = true; };
  }, [onKlinesLoaded, record.hk_code]);

  return <KLineChart data={klines} loading={loading} />;
};

// ── 主页面 ────────────────────────────────────────────────

const HkMonitorPage: React.FC = () => {
  const [searchParams] = useSearchParams();
  const [items, setItems] = useState<HkStockListItem[]>([]);
  const [recentTradeDates, setRecentTradeDates] = useState<string[]>([]);
  const [tradeDate, setTradeDate] = useState<string>('');
  const [priceTradeDate, setPriceTradeDate] = useState<string>('');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [expandedKey, setExpandedKey] = useState<string>('');
  const [searchText, setSearchText] = useState<string>(() => searchParams.get('search') ?? '');
  const [bollPicks, setBollPicks] = useState<HkBollPickItem[]>([]);
  // 日内数据 Tab 下线
  // const [intradayDrawdowns, setIntradayDrawdowns] = useState<HkStockRealtimeItem[]>([]);
  // const [minuteGainers, setMinuteGainers] = useState<HkStockRealtimeItem[]>([]);
  const [afternoonRisers, setAfternoonRisers] = useState<HkAfternoonRiseItem[]>([]);
  const [afternoonScanned, setAfternoonScanned] = useState(0);
  // const [minuteBollAlerts, setMinuteBollAlerts] = useState<HkMinuteBollAlertItem[]>([]);
  // 日内数据 Tab 下线（含分钟 BOLL 报警弹窗）：恢复时一并启用以下报警弹窗状态
  // const [bollAlertModalItems, setBollAlertModalItems] = useState<HkMinuteBollAlertItem[]>([]);
  // const [bollAlertModalOpen, setBollAlertModalOpen] = useState(false);
  // const bollAlertIdsRef = useRef<Set<number> | null>(null);
  // const [realtimeUpdatedAt, setRealtimeUpdatedAt] = useState<string | null>(null);
  const [declineEndings, setDeclineEndings] = useState<HkRecentDeclineEndingResponse | null>(null);
  const [bollLoading] = useState(false);
  const [tableSort, setTableSort] = useState(DEFAULT_TABLE_SORT);
  const [panelHeight, setPanelHeight] = useState<number | undefined>(undefined);
  const [tableScrollY, setTableScrollY] = useState<number | undefined>(undefined);
  const tableWrapRef = useRef<HTMLDivElement>(null);

  // 日内数据 Tab 下线（含分钟 BOLL 报警弹窗）：弹窗触发整体停用，恢复时启用本块并在 load / refreshRealtime 中恢复调用
  /*
  const updateMinuteBollAlerts = useCallback((alerts: HkMinuteBollAlertItem[]) => {
    // setMinuteBollAlerts(alerts); // 恢复时同步启用 minuteBollAlerts state
    const knownIds = bollAlertIdsRef.current;
    const currentIds = new Set(alerts.map(alert => alert.id));
    if (knownIds === null) {
      bollAlertIdsRef.current = currentIds;
      return;
    }
    const freshAlerts = alerts.filter(alert => !knownIds.has(alert.id));
    bollAlertIdsRef.current = currentIds;
    if (freshAlerts.length) {
      setBollAlertModalItems(freshAlerts);
      setBollAlertModalOpen(true);
    }
  }, []);
  */

  useLayoutEffect(() => {
    const el = tableWrapRef.current;
    if (!el) return;
    const apply = () => {
      const fitHeight = measureViewportFitHeight(el);
      if (fitHeight > 0) setPanelHeight(fitHeight);
      const scrollY = measureTableBodyScrollHeight(el);
      if (scrollY > 0) setTableScrollY(scrollY);
    };
    apply();
    const ro = new ResizeObserver(() => apply());
    ro.observe(el);
    window.addEventListener('resize', apply);
    return () => {
      ro.disconnect();
      window.removeEventListener('resize', apply);
    };
  }, [items, expandedKey, loading, searchText]);

  const load = useCallback(async (opts?: { refresh?: boolean }) => {
    setLoading(true);
    setError(null);
    try {
      const shouldRefresh = opts?.refresh ?? false;
      const [listResp, bollResp, realtimeResp, declineResp] = shouldRefresh
        ? [
          await hkStockApi.list({ refresh: true }),
          await hkStockApi.getBollPicks(),
          await hkStockApi.getRealtime().catch(() => null),
          await hkStockApi.getRecentDeclineEndings(3).catch(() => null),
        ]
        : await Promise.all([
          hkStockApi.list(),
          hkStockApi.getBollPicks(),
          hkStockApi.getRealtime().catch(() => null),
          hkStockApi.getRecentDeclineEndings(3).catch(() => null),
        ]);
      const baseItems = listResp.items ?? [];
      const basePicks = [...(bollResp.upper ?? []), ...(bollResp.mid ?? []), ...(bollResp.lower ?? [])];
      const listTradeDate = listResp.trade_date || listResp.recent_trade_dates?.[0] || '';
      const mergeOpts = realtimeResp
        ? { marketOpen: realtimeResp.market_open, listTradeDate }
        : undefined;
      setItems(sortHkItemsByPctChangeDesc(
        realtimeResp ? mergeHkRealtimeItems(baseItems, realtimeResp.items, mergeOpts) : baseItems,
      ));
      setRecentTradeDates(listResp.recent_trade_dates ?? []);
      setTradeDate(listTradeDate);
      setPriceTradeDate(realtimeResp
        ? resolveHkRealtimePriceDate(listTradeDate, realtimeResp.trade_date, realtimeResp.items, mergeOpts)
        : listTradeDate);
      if (shouldRefresh) setTableSort({ ...DEFAULT_TABLE_SORT });
      setBollPicks(realtimeResp ? mergeHkRealtimeBollPicks(basePicks, realtimeResp.items, mergeOpts) : basePicks);
      // 日内数据 Tab 下线
      // setIntradayDrawdowns(realtimeResp?.top_drawdowns ?? []);
      // setMinuteGainers(realtimeResp?.top_gainers ?? []);
      setAfternoonRisers(realtimeResp?.afternoon_risers ?? []);
      setAfternoonScanned(realtimeResp?.afternoon_scanned ?? 0);
      // 日内数据 Tab 下线（含分钟 BOLL 报警弹窗）
      // updateMinuteBollAlerts(realtimeResp?.today_boll_alerts ?? []);
      // setRealtimeUpdatedAt(realtimeResp?.updated_at ?? null);
      setDeclineEndings(declineResp);
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : '加载失败');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => { void load(); }, [load]);

  const refreshRealtime = useCallback(async () => {
    try {
      const realtimeResp = await hkStockApi.getRealtime();
      const currentListTradeDate = tradeDate || recentTradeDates[0] || '';
      const mergeOpts = {
        marketOpen: realtimeResp.market_open,
        listTradeDate: currentListTradeDate,
      };
      setItems(current => mergeHkRealtimeItems(current, realtimeResp.items, mergeOpts));
      setBollPicks(current => mergeHkRealtimeBollPicks(current, realtimeResp.items, mergeOpts));
      setPriceTradeDate(resolveHkRealtimePriceDate(
        currentListTradeDate,
        realtimeResp.trade_date,
        realtimeResp.items,
        mergeOpts,
      ));
      // 日内数据 Tab 下线
      // setIntradayDrawdowns(realtimeResp.top_drawdowns ?? []);
      // setMinuteGainers(realtimeResp.top_gainers ?? []);
      setAfternoonRisers(realtimeResp.afternoon_risers ?? []);
      setAfternoonScanned(realtimeResp.afternoon_scanned ?? 0);
      // 日内数据 Tab 下线（含分钟 BOLL 报警弹窗）
      // updateMinuteBollAlerts(realtimeResp.today_boll_alerts ?? []);
      // setRealtimeUpdatedAt(realtimeResp.updated_at ?? null);
    } catch {
      // Keep the last successful snapshot; the backend polling path is best-effort.
    }
  }, [recentTradeDates, tradeDate]);

  useEffect(() => {
    const interval = window.setInterval(() => {
      if (document.visibilityState === 'visible') void refreshRealtime();
    }, 60_000);
    return () => window.clearInterval(interval);
  }, [refreshRealtime]);

  const filteredItems = useMemo(() => {
    if (!searchText.trim()) return items;
    const q = searchText.trim().toLowerCase();
    return items.filter(item =>
      (item.name && item.name.toLowerCase().includes(q)) ||
      (item.pinyin_full && item.pinyin_full.includes(q)) ||
      (item.pinyin_abbr && item.pinyin_abbr.includes(q)) ||
      item.hk_code.includes(q)
    );
  }, [items, searchText]);

  const handleKlinesLoaded = useCallback((hkCode: string, klines: HkStockKLineItem[]) => {
    setItems(prevItems => prevItems.map(item => (
      item.hk_code === hkCode ? patchItemFromKlines(item, klines) : item
    )));
  }, []);

  const kdjTradeDate = tradeDate || recentTradeDates[0] || '';
  const priceDisplayTradeDate = priceTradeDate || kdjTradeDate;
  const columns: ColumnsType<HkStockListItem> = useMemo(() => [
    {
      title: <span className="whitespace-nowrap">名称 / 代码</span>,
      dataIndex: 'name',
      key: 'name',
      width: 105,
      render: (v: string | null, record) => (
        <span className="block min-w-0">
          <span className="block max-w-full truncate whitespace-nowrap text-sm font-medium text-foreground" title={v || undefined}>{v || '--'}</span>
          <span className="mt-0.5 block font-mono text-[11px] text-tertiary-text">{record.hk_code}</span>
        </span>
      ),
    },
    {
      title: datedColumnTitle('最新价', priceDisplayTradeDate),
      dataIndex: 'latest_price',
      align: 'center',
      width: 88,
      render: (v: number | null) => (
        <span className="font-mono tabular-nums">{fmtPrice(v)}</span>
      ),
    },
    {
      title: <span className="whitespace-nowrap" title={TECH_SCORE_TOOLTIP}>评分标签</span>,
      key: 'score_parts',
      // align: 'center',
      width: 120,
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
      title: INDICATOR_COLUMN_TITLE,
      key: 'indicator_signals',
      align: 'center',
      width: 98,
      render: (_v, record) => <IndicatorSignalIcons signals={record.indicator_signals} />,
    },
    {
      title: datedColumnTitle('技术评分', kdjTradeDate, {
        titleAttr: TECH_SCORE_TOOLTIP,
      }),
      dataIndex: 'kdj_score',
      key: 'kdj_score',
      align: 'center',
      width: 104,
      sorter: (a, b, sortOrder) => compareNullableScore(a.kdj_score, b.kdj_score, sortOrder),
      sortOrder: tableSort.columnKey === 'kdj_score' ? tableSort.order : null,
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
            color={kdjScoreColor(v)}
          />
        );
      },
    },
    {
      title: datedColumnTitle('评级', kdjTradeDate),
      dataIndex: 'kdj_rating',
      key: 'kdj_rating',
      align: 'center',
      width: 96,
      sorter: (a, b, sortOrder) => compareNullableScore(a.kdj_score, b.kdj_score, sortOrder),
      sortOrder: tableSort.columnKey === 'kdj_rating' ? tableSort.order : null,
      render: (v?: string | null) => {
        if (!v) return <span className="text-xs text-tertiary-text">--</span>;
        return <span className="whitespace-nowrap text-xs font-medium" style={{ color: kdjRatingColor(v) }}>{v}</span>;
      },
    },
    // {
    //   title: (
    //     <span
    //       className="whitespace-nowrap"
    //       title="近 120 个港股/A 股共同交易日日收益与 16 个主要 A 股宽基/风格指数的 Pearson 相关系数，取最相关的指数"
    //     >
    //       A股相关
    //     </span>
    //   ),
    //   key: 'top_a_index',
    //   align: 'center',
    //   width: 75,
    //   render: (_v, record) => {
    //     if (!record.top_a_index) return <span className="text-xs text-tertiary-text">--</span>;
    //     return (
    //       <span
    //         className="block min-w-0"
    //         title={`${record.top_a_index}${record.top_a_index_code ? `（${record.top_a_index_code}）` : ''} · 相关系数 ${record.top_a_index_corr?.toFixed(3) ?? '--'}（近 120 个共同交易日）`}
    //       >
    //         <span className="block truncate whitespace-nowrap text-xs text-sky-300">{record.top_a_index}</span>
    //         {record.top_a_index_corr != null && (
    //           <span className="mt-0.5 block font-mono text-[10px] leading-none tabular-nums text-tertiary-text">
    //             r={record.top_a_index_corr.toFixed(2)}
    //           </span>
    //         )}
    //       </span>
    //     );
    //   },
    // },
    // {
    //   title: <span className="whitespace-nowrap">距上轨</span>,
    //   dataIndex: 'boll_upper_dist_pct',
    //   key: 'boll_upper_dist_pct',
    //   align: 'right',
    //   width: 70,
    //   sorter: (a, b) => (a.boll_upper_dist_pct ?? Number.POSITIVE_INFINITY) - (b.boll_upper_dist_pct ?? Number.POSITIVE_INFINITY),
    //   sortOrder: tableSort.columnKey === 'boll_upper_dist_pct' ? tableSort.order : null,
    //   render: (_v: number | null, record) => (
    //     <BollDistanceCell distance={record.boll_upper_dist_pct} bandPrice={record.boll_upper} />
    //   ),
    // },
    // {
    //   title: <span className="whitespace-nowrap">距中轨</span>,
    //   dataIndex: 'boll_mid_dist_pct',
    //   key: 'boll_mid_dist_pct',
    //   align: 'right',
    //   width: 70,
    //   sorter: (a, b) => (a.boll_mid_dist_pct ?? Number.POSITIVE_INFINITY) - (b.boll_mid_dist_pct ?? Number.POSITIVE_INFINITY),
    //   sortOrder: tableSort.columnKey === 'boll_mid_dist_pct' ? tableSort.order : null,
    //   render: (_v: number | null, record) => (
    //     <BollDistanceCell distance={record.boll_mid_dist_pct} bandPrice={record.boll_mid} />
    //   ),
    // },
    // {
    //   title: <span className="whitespace-nowrap">距下轨</span>,
    //   dataIndex: 'boll_lower_dist_pct',
    //   key: 'boll_lower_dist_pct',
    //   align: 'right',
    //   width: 70,
    //   sorter: (a, b) => (a.boll_lower_dist_pct ?? Number.POSITIVE_INFINITY) - (b.boll_lower_dist_pct ?? Number.POSITIVE_INFINITY),
    //   sortOrder: tableSort.columnKey === 'boll_lower_dist_pct' ? tableSort.order : null,
    //   render: (_v: number | null, record) => (
    //     <BollDistanceCell distance={record.boll_lower_dist_pct} bandPrice={record.boll_lower} />
    //   ),
    // },
    // {
    //   title: <span className="whitespace-nowrap">轨道宽度</span>,
    //   key: 'boll_band_width_pct',
    //   align: 'right',
    //   width: 75,
    //   sorter: compareBollBandWidth,
    //   sortOrder: tableSort.columnKey === 'boll_band_width_pct' ? tableSort.order : null,
    //   render: (_v, record) => {
    //     const widthPct = calcBollBandWidthPct(record);
    //     return (
    //       <span className="font-mono text-xs tabular-nums text-emerald-400">
    //         {widthPct == null ? '--' : `${widthPct.toFixed(2)}%`}
    //       </span>
    //     );
    //   },
    // },
    // {
    //   title: <span className="whitespace-nowrap">最高回撤</span>,
    //   dataIndex: 'drawdown_pct',
    //   key: 'drawdown_pct',
    //   align: 'right',
    //   width: 85,
    //   sorter: (a, b) => (a.drawdown_pct ?? Number.NEGATIVE_INFINITY) - (b.drawdown_pct ?? Number.NEGATIVE_INFINITY),
    //   sortOrder: tableSort.columnKey === 'drawdown_pct' ? tableSort.order : null,
    //   render: (v: number | null | undefined, record) => (
    //     <span
    //       className={`font-mono text-xs tabular-nums ${v != null ? 'text-amber-400' : 'text-tertiary-text'}`}
    //       title={record.high_n_price != null ? `数据库历史最高价 ${fmtPrice(record.high_n_price)}` : undefined}
    //     >
    //       {v != null ? `${v.toFixed(2)}%` : '--'}
    //     </span>
    //   ),
    // },
    {
      title: <span className="whitespace-nowrap">连续回撤</span>,
      dataIndex: 'latest_consecutive_drawdown_pct',
      key: 'latest_consecutive_drawdown_pct',
      align: 'right',
      width: 90,
      sorter: (a, b) => (a.latest_consecutive_drawdown_pct ?? Number.NEGATIVE_INFINITY)
        - (b.latest_consecutive_drawdown_pct ?? Number.NEGATIVE_INFINITY),
      sortOrder: tableSort.columnKey === 'latest_consecutive_drawdown_pct' ? tableSort.order : null,
      render: (v: number | null | undefined, record) => {
        const startDate = record.latest_consecutive_drawdown_start_date;
        const endDate = record.latest_consecutive_drawdown_end_date;
        const shortDate = (date?: string | null) => date
          ? `${date.replaceAll('-', '').slice(4, 6)}-${date.replaceAll('-', '').slice(6, 8)}`
          : '--';
        const fullDate = (date?: string | null) => date
          ? date.replace(/^(\d{4})(\d{2})(\d{2})$/, '$1-$2-$3')
          : '--';
        return (
          <span
            className="block font-mono tabular-nums"
            title={record.latest_consecutive_drawdown_days != null
              ? `最近一次连续下跌 ${record.latest_consecutive_drawdown_days} 个交易日：${fullDate(startDate)} 至 ${fullDate(endDate)}`
              : undefined}
          >
            <span className={`block text-xs ${v != null ? 'text-orange-400' : 'text-tertiary-text'}`}>
              {v != null ? `${v.toFixed(2)}%` : '--'}
            </span>
            {startDate && endDate && (
              <span className="mt-0.5 block whitespace-nowrap text-[10px] leading-none text-tertiary-text">
                {shortDate(startDate)} → {shortDate(endDate)}
              </span>
            )}
          </span>
        );
      },
    },
    {
      title: datedColumnTitle('涨跌幅', priceDisplayTradeDate, { align: 'right' }),
      dataIndex: 'pct_change',
      key: 'pct_change',
      align: 'right',
      width: 96,
      sorter: (a, b) => (a.pct_change ?? Number.NEGATIVE_INFINITY) - (b.pct_change ?? Number.NEGATIVE_INFINITY),
      sortOrder: tableSort.columnKey === 'pct_change' ? tableSort.order : null,
      render: (v: number | null) => (
        <span className={`whitespace-nowrap font-mono tabular-nums ${pctColor(v)}`}>{fmtPct(v)}</span>
      ),
    },
  ], [tableSort, kdjTradeDate, priceDisplayTradeDate]);

  const handleTableChange = useCallback((
    _pagination: unknown,
    _filters: unknown,
    sorter: SorterResult<HkStockListItem> | SorterResult<HkStockListItem>[],
  ) => {
    const activeSorter = Array.isArray(sorter) ? sorter[0] : sorter;
    const columnKey = activeSorter?.columnKey;
    setTableSort({
      columnKey: columnKey == null ? '' : String(columnKey),
      order: activeSorter?.order ?? null,
    });
  }, []);

  const locateStock = useCallback((hkCode: string) => {
    if (expandedKey === hkCode) { setExpandedKey(''); setSearchText(''); return; }
    setSearchText(hkCode);
    setExpandedKey(hkCode);
  }, [expandedKey]);

  const bandByCode = useMemo(() => {
    const m = new Map<string, string>();
    for (const p of bollPicks) m.set(p.hk_code, p.band);
    return m;
  }, [bollPicks]);

  const rowClassName = useCallback((record: HkStockListItem) => {
    const band = bandByCode.get(record.hk_code);
    return band ? (mapBandBg[band] ?? '') : '';
  }, [bandByCode]);

  return (
    <AppPage className="max-w-none px-2 md:px-3">
      <div className="space-y-4">
        <div className="flex items-center justify-between gap-3">
          <div>
            <div className="flex items-center gap-2">
              <h1 className="text-lg font-semibold">港股通监控</h1>
            </div>
            <p className="mt-1 text-xs text-tertiary-text">成份快照 + 技术指标信号 + 技术评分/评级 + 展开日 K 线（BOLL 叠加）· BOLL 推荐三列</p>
          </div>
          <div className="flex items-center gap-2">
            <div className="relative">
              <Search className="pointer-events-none absolute left-2 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-tertiary-text" />
              <input
                type="text"
                placeholder="搜索名称 / 代码…"
                value={searchText}
                onChange={e => setSearchText(e.target.value)}
                className="h-7 w-48 rounded-md border border-border/20 bg-muted/20 pl-7 pr-2 text-xs text-foreground outline-none placeholder:text-tertiary-text focus:border-primary/40 focus:ring-1 focus:ring-primary/30"
              />
            </div>
            <Button variant="secondary" size="sm" disabled={loading} onClick={() => { void load({ refresh: true }); }}>
              <RefreshCw className={`mr-1.5 h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
              刷新
            </Button>
          </div>
        </div>

        {error ? (
          <EmptyState title="加载失败" description={error} />
        ) : loading && !items.length ? (
          <div className="flex items-center justify-center gap-2 py-16 text-sm text-tertiary-text">
            <Loader2 className="h-4 w-4 animate-spin" />
            加载港股通成份…
          </div>
        ) : !items.length ? (
          <EmptyState title="暂无成份数据" description="港股通成份列表自动加载中" />
        ) : (
          <div className="flex items-start gap-3">
            <div ref={tableWrapRef} className="min-w-0 flex-1">
              <div className="mb-2 text-xs text-tertiary-text">
                共 {items.length} 只 · BOLL 推荐 {bollPicks.length} 只
              </div>
              <Table<HkStockListItem>
                rowKey="hk_code"
                size="small"
                tableLayout="fixed"
                scroll={tableScrollY ? { y: tableScrollY } : undefined}
                pagination={{ pageSize: 50, showSizeChanger: true }}
                columns={columns}
                dataSource={filteredItems}
                onChange={handleTableChange}
                rowClassName={rowClassName}
                expandable={{
                  expandedRowKeys: expandedKey ? [expandedKey] : [],
                  onExpand: (expanded, record) => setExpandedKey(expanded ? record.hk_code : ''),
                  expandedRowRender: record => <ExpandPanel record={record} onKlinesLoaded={handleKlinesLoaded} />,
                }}
              />
            </div>
            <div className="sticky top-2 hidden min-h-[calc(100vh-8rem)] w-[400px] shrink-0 overflow-hidden lg:block xl:w-[440px] 2xl:w-[480px]"
              style={panelHeight ? { height: panelHeight, maxHeight: panelHeight } : { minHeight: "calc(100vh - 8rem)" }}>
              <BollPickPanel
                loading={bollLoading}
                picks={bollPicks}
                // 日内数据 Tab 下线
                // intradayDrawdowns={intradayDrawdowns}
                // minuteGainers={minuteGainers}
                // minuteBollAlerts={minuteBollAlerts}
                // realtimeUpdatedAt={realtimeUpdatedAt}
                drawdownItems={items}
                recentTradeDates={recentTradeDates}
                declineEndings={declineEndings}
                afternoonRisers={afternoonRisers}
                afternoonScanned={afternoonScanned}
                activeHkCode={expandedKey}
                onSelect={locateStock}
              />
            </div>
          </div>
        )}
        {items.length > 0 && (
          <div className="min-h-0 overflow-hidden lg:hidden" style={panelHeight ? { height: panelHeight, maxHeight: panelHeight } : { height: 360, maxHeight: 360 }}>
            <BollPickPanel
              className="h-full max-h-full"
              loading={bollLoading}
              picks={bollPicks}
              // 日内数据 Tab 下线
              // intradayDrawdowns={intradayDrawdowns}
              // minuteGainers={minuteGainers}
              // minuteBollAlerts={minuteBollAlerts}
              // realtimeUpdatedAt={realtimeUpdatedAt}
              drawdownItems={items}
              recentTradeDates={recentTradeDates}
              declineEndings={declineEndings}
              afternoonRisers={afternoonRisers}
              afternoonScanned={afternoonScanned}
              activeHkCode={expandedKey}
              onSelect={locateStock}
            />
          </div>
        )}
        {/* 日内数据 Tab 下线（含分钟 BOLL 报警弹窗）：恢复时启用本块 Modal 与上方报警状态、updateMinuteBollAlerts
        <Modal
          open={bollAlertModalOpen}
          title="港股分钟 BOLL 报警"
          onCancel={() => setBollAlertModalOpen(false)}
          onOk={() => setBollAlertModalOpen(false)}
          okText="知道了"
          cancelButtonProps={{ style: { display: 'none' } }}
        >
          <div className="max-h-[min(70vh,32rem)] space-y-2 overflow-y-auto pr-1">
            {bollAlertModalItems.map(alert => (
              <button
                type="button"
                key={alert.id}
                onClick={() => { setBollAlertModalOpen(false); locateStock(alert.hk_code); }}
                className="flex w-full items-center justify-between rounded border border-border/20 bg-muted/10 px-3 py-2 text-left text-sm hover:bg-muted/25"
              >
                <span>
                  <span className="font-medium text-foreground">{alert.name || alert.hk_code}</span>
                  <span className="ml-2 text-xs text-tertiary-text">{alert.hk_code} · {minuteLabel(alert.bar_time)}</span>
                </span>
                <span className="font-mono text-xs text-sky-400">
                  {alert.band_label || (alert.band === 'lower' ? '下轨' : '中轨')} {fmtPct(alert.distance_pct)}
                </span>
              </button>
            ))}
          </div>
        </Modal>
        */}
      </div>
    </AppPage>
  );
};

export default HkMonitorPage;
