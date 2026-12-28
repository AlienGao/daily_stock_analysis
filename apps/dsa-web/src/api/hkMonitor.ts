import apiClient from './index';
import type { StockIndicatorSignals } from './publicFund';

export type HkGgtComponentItem = {
  trade_date: string;
  hk_code: string;
  name?: string | null;
  pinyin_full?: string | null;
  pinyin_abbr?: string | null;
  latest_price?: number | null;
  pct_change?: number | null;
  change_amount?: number | null;
  open?: number | null;
  high?: number | null;
  low?: number | null;
  prev_close?: number | null;
  volume?: number | null;
  amount?: number | null;
};

export type HkGgtComponentListResponse = {
  trade_date: string;
  total: number;
  items: HkGgtComponentItem[];
  available_dates: string[];
};

export type HkGgtMinuteBarItem = {
  hk_code: string;
  trade_date: string;
  bar_time: string;
  open?: number | null;
  high?: number | null;
  low?: number | null;
  close?: number | null;
  prev_close?: number | null;
  pct_change?: number | null;
  volume?: number | null;
  amount?: number | null;
  avg_price?: number | null;
  period: string;
  source: string;
};

export type HkGgtMinuteBarListResponse = {
  hk_code: string;
  trade_date: string;
  total: number;
  items: HkGgtMinuteBarItem[];
};

export type HkStockListItem = {
  hk_code: string;
  name?: string | null;
  pinyin_full?: string | null;
  pinyin_abbr?: string | null;
  latest_price?: number | null;
  pct_change?: number | null;
  indicator_signals?: StockIndicatorSignals | null;
  kdj_score?: number | null;
  kdj_rating?: string | null;
  trend_score?: number | null;
  opportunity_score?: number | null;
  overheat_score?: number | null;
  top_a_index?: string | null;
  top_a_index_code?: string | null;
  top_a_index_corr?: number | null;
  boll_mid?: number | null;
  boll_upper?: number | null;
  boll_lower?: number | null;
  boll_mid_dist_pct?: number | null;
  boll_upper_dist_pct?: number | null;
  boll_lower_dist_pct?: number | null;
  high_n_price?: number | null;
  drawdown_pct?: number | null;
  latest_consecutive_drawdown_pct?: number | null;
  latest_consecutive_drawdown_days?: number | null;
  latest_consecutive_drawdown_start_date?: string | null;
  latest_consecutive_drawdown_end_date?: string | null;
  latest_consecutive_gain_pct?: number | null;
  latest_consecutive_gain_days?: number | null;
  latest_consecutive_gain_start_date?: string | null;
  latest_consecutive_gain_end_date?: string | null;
};

export type HkStockListResponse = {
  trade_date: string;
  recent_trade_dates?: string[];
  total: number;
  items: HkStockListItem[];
};

export type HkStockRealtimeItem = {
  hk_code: string;
  name?: string | null;
  latest_price?: number | null;
  pct_change?: number | null;
  bar_time?: string | null;
  intraday_consecutive_drawdown_pct?: number | null;
  intraday_consecutive_drawdown_minutes?: number | null;
  intraday_consecutive_drawdown_start_time?: string | null;
  intraday_consecutive_drawdown_end_time?: string | null;
  minute_change_pct?: number | null;
  minute_change_start_time?: string | null;
  minute_change_end_time?: string | null;
};

export type HkMinuteBollAlertItem = {
  id: number;
  trade_date: string;
  hk_code: string;
  name?: string | null;
  bar_time: string;
  band: 'mid' | 'lower' | string;
  band_label?: string | null;
  close: number;
  band_value: number;
  boll_mid: number;
  boll_lower: number;
  distance_pct: number;
  source: string;
  created_at?: string | null;
};

export type HkAfternoonRiseItem = {
  hk_code: string;
  name?: string | null;
  morning_close: number;
  first_cross_time: string;
  first_cross_price: number;
  cross_gain_pct: number;
  latest_price?: number | null;
  latest_gain_pct?: number | null;
  latest_bar_time?: string | null;
};

export type HkStockRealtimeResponse = {
  trade_date: string;
  updated_at?: string | null;
  market_open: boolean;
  total: number;
  items: HkStockRealtimeItem[];
  top_drawdowns: HkStockRealtimeItem[];
  top_gainers: HkStockRealtimeItem[];
  today_boll_alerts: HkMinuteBollAlertItem[];
  afternoon_rise_total: number;
  afternoon_scanned: number;
  afternoon_risers: HkAfternoonRiseItem[];
};

export type HkStockKLineItem = {
  date: string;
  open?: number | null;
  high?: number | null;
  low?: number | null;
  close: number;
  volume?: number | null;
  boll_mid?: number | null;
  boll_upper?: number | null;
  boll_lower?: number | null;
};

export type HkStockKLineResponse = {
  hk_code: string;
  start_date: string;
  end_date: string;
  data: HkStockKLineItem[];
};

export type HkBollPickItem = {
  hk_code: string;
  name: string;
  close: number;
  band: string;
  boll_mid: number;
  boll_upper: number;
  boll_lower: number;
  dist_pct?: number | null;
};

export type HkBollPickListResponse = {
  near_pct: number;
  upper: HkBollPickItem[];
  mid: HkBollPickItem[];
  lower: HkBollPickItem[];
};

export type HkRecentDeclineEndingItem = {
  hk_code: string;
  name?: string | null;
  decline_days: number;
  drawdown_pct: number;
  start_date: string;
  end_date: string;
  rebound_pct?: number | null;
  rebound_days?: number;
  latest_price?: number | null;
  latest_trade_date?: string | null;
};

export type HkRecentDeclineEndingResponse = {
  trade_date: string;
  recent_trade_dates: string[];
  total: number;
  summary: {
    avg_decline_days?: number | null;
    avg_drawdown_pct?: number | null;
    avg_rebound_pct?: number | null;
    decline_days_dist?: Record<string, number>;
  };
  items: HkRecentDeclineEndingItem[];
};

export const hkStockApi = {
  async list(opts?: { refresh?: boolean }): Promise<HkStockListResponse> {
    const resp = await apiClient.get<HkStockListResponse>('/api/v1/market/hk-stocks', {
      params: { refresh: opts?.refresh ?? false },
      timeout: 120_000,
    });
    return resp.data;
  },

  async getRealtime(): Promise<HkStockRealtimeResponse> {
    const resp = await apiClient.get<HkStockRealtimeResponse>('/api/v1/market/hk-stocks/realtime', {
      timeout: 60_000,
    });
    return resp.data;
  },

  async getBollPicks(nearPct: number = 1.5): Promise<HkBollPickListResponse> {
    const resp = await apiClient.get<HkBollPickListResponse>('/api/v1/market/hk-stocks/boll-picks', {
      params: { near_pct: nearPct },
      timeout: 300_000,
    });
    return resp.data;
  },

  async getRecentDeclineEndings(days: number = 3): Promise<HkRecentDeclineEndingResponse> {
    const resp = await apiClient.get<HkRecentDeclineEndingResponse>('/api/v1/market/hk-stocks/recent-decline-endings', {
      params: { days },
      timeout: 300_000,
    });
    return resp.data;
  },

  async getKlines(hkCode: string, opts?: { startDate?: string; endDate?: string }): Promise<HkStockKLineResponse> {
    const resp = await apiClient.get<HkStockKLineResponse>(`/api/v1/market/hk-stocks/${hkCode}/klines`, {
      params: { start_date: opts?.startDate, end_date: opts?.endDate },
      timeout: 120_000,
    });
    return resp.data;
  },
};

export const hkMonitorApi = {
  async getComponents(opts?: { tradeDate?: string; refresh?: boolean }): Promise<HkGgtComponentListResponse> {
    const response = await apiClient.get<HkGgtComponentListResponse>('/api/v1/market/hk-ggt/components', {
      params: {
        trade_date: opts?.tradeDate,
        refresh: opts?.refresh ?? false,
      },
      timeout: 120_000,
    });
    return response.data;
  },

  async getMinutes(hkCode: string, tradeDate?: string): Promise<HkGgtMinuteBarListResponse> {
    const response = await apiClient.get<HkGgtMinuteBarListResponse>(`/api/v1/market/hk-ggt/${hkCode}/minutes`, {
      params: { trade_date: tradeDate },
      timeout: 120_000,
    });
    return response.data;
  },
};
