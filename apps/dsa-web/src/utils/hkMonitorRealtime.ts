import type { HkBollPickItem, HkStockListItem, HkStockRealtimeItem } from '../api/hkMonitor';

const distancePct = (price?: number | null, band?: number | null) => {
  if (price == null || band == null || !Number.isFinite(price) || !Number.isFinite(band) || band <= 0) return null;
  return Number((((price - band) / band) * 100).toFixed(2));
};

export type HkRealtimeMergeOptions = {
  /** 港股市场是否处于盘中（分钟快照持续刷新）。 */
  marketOpen?: boolean;
  /** 日线列表的最新交易日（YYYYMMDD），用于与分钟快照时间比较新旧。 */
  listTradeDate?: string;
};

const normalizeDate = (value?: string | null): string => {
  const normalized = String(value ?? '').replaceAll('-', '');
  return /^\d{8}$/.test(normalized) ? normalized : '';
};

const barDateOf = (barTime?: string | null): string => normalizeDate(barTime?.slice(0, 10));

const preferRealtime = (
  barTime: string | null | undefined,
  opts: HkRealtimeMergeOptions | undefined,
): boolean => {
  if (!opts) return true;
  if (opts.marketOpen) return true;
  // 盘后分钟快照停更（停在收盘前最后一分钟），当日线已含当日收盘时以日线为准；
  // 仅当日线仍停留在更早交易日时，才用分钟快照补位当日价格。
  if (!barTime || !opts.listTradeDate) return false;
  return barTime.slice(0, 10).replaceAll('-', '') > opts.listTradeDate;
};

/**
 * 解析最新价/涨跌幅实际采用的数据日期（YYYYMMDD）。
 * 盘中或盘后分钟快照补位时返回分钟快照日期，否则返回日线列表日期。
 */
export const resolveHkRealtimePriceDate = (
  baseTradeDate: string | null | undefined,
  realtimeTradeDate: string | null | undefined,
  items: readonly Pick<HkStockRealtimeItem, 'latest_price' | 'bar_time'>[],
  opts?: HkRealtimeMergeOptions,
): string => {
  const normalizedBase = normalizeDate(baseTradeDate);
  const usableItems = items.filter(item => item.latest_price != null && Number.isFinite(item.latest_price));
  if (!usableItems.length) return normalizedBase;

  const latestBarDate = usableItems.reduce((latest, item) => {
    const barDate = barDateOf(item.bar_time);
    return barDate > latest ? barDate : latest;
  }, '');

  if (!opts || opts.marketOpen) {
    return latestBarDate || normalizeDate(realtimeTradeDate) || normalizedBase;
  }
  const comparisonBase = normalizeDate(opts.listTradeDate) || normalizedBase;
  return latestBarDate && comparisonBase && latestBarDate > comparisonBase
    ? latestBarDate
    : normalizedBase;
};

export const mergeHkRealtimeItems = (
  items: readonly HkStockListItem[],
  realtimeItems: readonly HkStockRealtimeItem[],
  opts?: HkRealtimeMergeOptions,
): HkStockListItem[] => {
  const realtimeByCode = new Map(realtimeItems.map(item => [item.hk_code, item]));
  return items.map(item => {
    const realtime = realtimeByCode.get(item.hk_code);
    const latestPrice = realtime?.latest_price;
    if (latestPrice == null || !Number.isFinite(latestPrice)) return item;
    if (!preferRealtime(realtime?.bar_time, opts)) return item;
    const highPrice = item.high_n_price != null ? Math.max(item.high_n_price, latestPrice) : null;
    return {
      ...item,
      latest_price: latestPrice,
      pct_change: realtime?.pct_change ?? item.pct_change ?? null,
      boll_mid_dist_pct: distancePct(latestPrice, item.boll_mid) ?? item.boll_mid_dist_pct ?? null,
      boll_upper_dist_pct: distancePct(latestPrice, item.boll_upper) ?? item.boll_upper_dist_pct ?? null,
      boll_lower_dist_pct: distancePct(latestPrice, item.boll_lower) ?? item.boll_lower_dist_pct ?? null,
      high_n_price: highPrice,
      drawdown_pct: highPrice != null && highPrice > 0
        ? Number((((latestPrice - highPrice) / highPrice) * 100).toFixed(2))
        : item.drawdown_pct ?? null,
    };
  });
};

export const mergeHkRealtimeBollPicks = (
  picks: readonly HkBollPickItem[],
  realtimeItems: readonly HkStockRealtimeItem[],
  opts?: HkRealtimeMergeOptions,
): HkBollPickItem[] => {
  const realtimeByCode = new Map(realtimeItems.map(item => [item.hk_code, item]));
  return picks.map(pick => {
    const realtime = realtimeByCode.get(pick.hk_code);
    const latestPrice = realtime?.latest_price;
    if (latestPrice == null || !Number.isFinite(latestPrice)) return pick;
    if (!preferRealtime(realtime?.bar_time, opts)) return pick;
    const bandPrice = pick.band === 'upper'
      ? pick.boll_upper
      : pick.band === 'lower'
        ? pick.boll_lower
        : pick.boll_mid;
    return {
      ...pick,
      close: latestPrice,
      dist_pct: distancePct(latestPrice, bandPrice),
    };
  });
};
