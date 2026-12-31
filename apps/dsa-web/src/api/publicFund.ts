import apiClient from './index';

export type PublicFundPortfolioTopItem = {
  rank: number;
  symbol: string;
  name?: string | null;
  industry?: string | null;
  sw_l1?: string | null; // 申万一级行业
  sw_l2?: string | null; // 申万二级行业
  fund_count: number;
  total_mkv: number; // 元
  avg_stk_mkv_ratio?: number | null;
  share_pct?: number | null; // 占全部公募持仓总市值 %
  prev_share_pct?: number | null;
  share_change_pp?: number | null; // 占比环比变化（百分点）
  prev_fund_count?: number | null;
  prev_mkv?: number | null;
  mkv_change_pct?: number | null; // 市值环比 %
  fund_count_change?: number | null; // 基金数环比变化
  rzye?: number | null; // 融资余额（元，最新交易日）
  rzye_change_pct?: number | null; // 融资余额较上一交易日涨跌 %
  kdj_score?: number | null; // 个股技术评分（80% KDJ机会分 + 20% 趋势确认 - 10% 过热）
  kdj_rating?: string | null; // 操作评级
  trend_score?: number | null; // 趋势确认分 0-100
  opportunity_score?: number | null; // KDJ 机会分 0-100
  overheat_score?: number | null; // 过热风险分 0-100
  indicator_signals?: StockIndicatorSignals | null; // 5 指标信号（MACD/OBV/KDJ/RSI/MA）
  board_corr?: number | null; // 与所处板块指数近 120 日日收益相关系数
  board_index?: string | null; // 对应板块指数名称
  risk_level?: string | null; // 风险级别 high/mid/low（无标签为 null）
  risk_score?: number | null; // 风险分（公告关键词加权 + 时间衰减）
  risk_tags?: string | null; // 命中标签（逗号分隔）
  risk_last_event_date?: string | null; // 最近风险事件公告日
  risk_last_event_title?: string | null; // 最近风险事件公告标题
  report_date: string;
};

// ── 个股风险公告（点击风险标签徽标弹窗用） ──
export type RiskAnnouncementItem = {
  ann_date: string;
  title: string;
  tags: string[];
  url?: string | null;
  source?: string | null;
};

export type RiskAnnouncementResponse = {
  code: string;
  name?: string | null;
  total: number;
  items: RiskAnnouncementItem[];
};

export async function fetchRiskAnnouncements(code: string, limit = 200): Promise<RiskAnnouncementResponse> {
  const resp = await apiClient.get<RiskAnnouncementResponse>('/api/v1/public-fund/risk-announcements', {
    params: { code, limit },
    timeout: 30_000,
  });
  return resp.data;
}

export type PublicFundPortfolioTopResponse = {
  report_date: string;
  prev_report_date?: string | null;
  margin_date?: string | null; // 融资余额数据日（最新交易日）
  stock_score_date?: string | null; // 个股技术评分日（含盘中临时评分）
  stock_score_intraday?: boolean; // 评分是否按盘中实时行情临时计算
  stock_score_as_of?: string | null; // 盘中临时评分的实时行情快照时间
  total_rows: number;
  total_symbols: number;
  page: number;
  page_size: number;
  sort_by?: string | null;
  sort_order?: string;
  keyword?: string | null;
  items: PublicFundPortfolioTopItem[];
};

export async function fetchPortfolioTop(
  page = 1,
  pageSize = 50,
  sortBy?: string | null,
  sortOrder: 'asc' | 'desc' = 'desc',
  keyword?: string | null,
  universe: 'holdings' | 'all' = 'holdings',
  riskLevel?: 'high' | 'mid' | 'low' | null,
  signal?: AbortSignal,
): Promise<PublicFundPortfolioTopResponse> {
  const resp = await apiClient.get<PublicFundPortfolioTopResponse>('/api/v1/public-fund/portfolio-top', {
    params: {
      page,
      page_size: pageSize,
      ...(sortBy ? { sort_by: sortBy, sort_order: sortOrder } : {}),
      ...(keyword ? { keyword } : {}),
      universe,
      ...(riskLevel ? { risk_level: riskLevel } : {}),
    },
    signal,
    timeout: 90_000, // 冷缓存首次聚合百万行持仓较慢，放宽默认 30s
  });
  return resp.data;
}

export type PublicFundIndustryStockItem = {
  rank: number;
  symbol: string;
  name?: string | null;
  fund_count: number;
  total_mkv: number; // 元
  avg_stk_mkv_ratio?: number | null;
  industry_share_pct: number;
  prev_fund_count?: number | null;
  prev_mkv?: number | null;
  mkv_change_pct?: number | null;
  fund_count_change?: number | null;
  prev_industry_share_pct?: number | null;
  industry_share_change_pp?: number | null;
};

export type PublicFundIndustryItem = {
  rank: number;
  industry: string;
  total_mkv: number; // 元
  share_pct: number;
  fund_count: number;
  stock_count: number;
  prev_mkv?: number | null;
  prev_share_pct?: number | null;
  share_change_pp?: number | null; // 仓位占比环比变化（百分点）
  mkv_change_pct?: number | null;
  fund_count_change?: number | null;
  top_stocks: PublicFundIndustryStockItem[];
};

export type PublicFundIndustryResponse = {
  report_date: string;
  prev_report_date?: string | null;
  total_mkv: number;
  mapped_symbols: number;
  unmapped_symbols: number;
  industries: PublicFundIndustryItem[];
};

export async function fetchPortfolioIndustry(
  topStocks = 0,
  universe: 'holdings' | 'all' = 'holdings',
  signal?: AbortSignal,
): Promise<PublicFundIndustryResponse> {
  const resp = await apiClient.get<PublicFundIndustryResponse>('/api/v1/public-fund/portfolio-industry', {
    params: { top_stocks: topStocks, universe },
    signal,
    timeout: 90_000,
  });
  return resp.data;
}

export type PublicFundIndustryMarginResponse = {
  latest_date: string; // 最新交易日
  dates: string[]; // 窗口内交易日（升序）
  base_date?: string | null; // 窗口前一交易日（values 内含其数据，用于首列涨跌）
  industries: string[]; // 行业列表（按最新余额降序）
  values: Record<string, Record<string, number>>; // 行业 → 日期 → 融资余额（亿元）
  changes: Record<string, Record<string, number | null>>; // 行业 → 日期 → 较上一交易日涨跌 %
};

export async function fetchIndustryMargin(days = 30, signal?: AbortSignal): Promise<PublicFundIndustryMarginResponse> {
  const resp = await apiClient.get<PublicFundIndustryMarginResponse>('/api/v1/public-fund/industry-margin', {
    params: { days },
    signal,
    timeout: 90_000,
  });
  return resp.data;
}

export type PublicFundIndustryStockMarginItem = {
  code: string; // 6 位裸代码
  name?: string | null;
  values: Record<string, number | null>; // 日期 → 融资余额（亿元），无两融数据为 null
  changes: Record<string, number | null>; // 日期 → 较上一交易日涨跌 %，首列为 null
};

export type PublicFundIndustryStocksMarginResponse = {
  industry: string;
  dates: string[]; // 展示窗口内交易日（升序，YYYY-MM-DD）
  items: PublicFundIndustryStockMarginItem[]; // 按最新融资余额降序
};

export async function fetchIndustryMarginStocks(
  industry: string,
  days = 30,
): Promise<PublicFundIndustryStocksMarginResponse> {
  const resp = await apiClient.get<PublicFundIndustryStocksMarginResponse>(
    '/api/v1/public-fund/industry-margin-stocks',
    { params: { industry, days }, timeout: 90_000 },
  );
  return resp.data;
}

// ── 行业融资余额逐日趋势（margin_detail 现场聚合，2023 年至今全量） ──
export type PublicFundIndustryMarginTrendItem = {
  industry: string;
  values: Record<string, number | null>; // 日期 → 行业融资余额合计（亿元）
};

export type PublicFundIndustryMarginTrendResponse = {
  start_date: string;
  latest_date: string;
  dates: string[]; // 交易日（升序，YYYY-MM-DD）
  items: PublicFundIndustryMarginTrendItem[]; // 按最新余额降序
};

export async function fetchIndustryMarginTrend(): Promise<PublicFundIndustryMarginTrendResponse> {
  const resp = await apiClient.get<PublicFundIndustryMarginTrendResponse>(
    '/api/v1/public-fund/industry-margin-trend',
    { timeout: 90_000 }, // 冷查询现场聚合 2-3 秒，放宽默认 30s
  );
  return resp.data;
}

// ── 指定分组 ETF 融资余额逐日合计趋势 ──────────────────────────
export type PublicFundEtfMarginTrendResponse = {
  group: string;
  etf_count: number; // 该组 ETF 数量（「全部」为全部 ETF 数）
  start_date: string;
  latest_date: string;
  dates: string[]; // 交易日（升序，YYYY-MM-DD）
  values: Record<string, number | null>; // 日期 → 该组 ETF 融资余额合计（亿元）
};

export async function fetchEtfMarginTrend(
  group: string,
  opts?: { code?: string; codes?: string[] },
): Promise<PublicFundEtfMarginTrendResponse> {
  const params: Record<string, unknown> = { group };
  if (opts?.codes && opts.codes.length > 0) params.codes = opts.codes.join(',');
  else if (opts?.code) params.code = opts.code;
  const resp = await apiClient.get<PublicFundEtfMarginTrendResponse>(
    '/api/v1/public-fund/etf-margin-trend',
    // codes/code 传入时后端忽略 group（单只/合并指数视图）
    { params, timeout: 90_000 },
  );
  return resp.data;
}

export type PublicFundEtfMarginItem = {
  code: string;
  name?: string | null;
  group: string;
  etf_count: number; // 合并展示时为该指数下产品数，单只视图恒为 1
  values: Record<string, number | null>; // 日期 → 融资余额（亿元）
  changes: Record<string, number | null>; // 日期 → 较上一交易日涨跌 %
  base_value?: number | null; // 窗口基准日余额（亿元），供子集合计首列环比
  member_codes?: string[] | null; // 合并展示时该指数下的成员 ETF 代码列表（单只为 null）
};

export type PublicFundEtfMarginTotals = {
  values: Record<string, number | null>; // 每日合计（亿元）
  changes: Record<string, number | null>; // 较上一交易日（%）
};

export type PublicFundEtfMarginResponse = {
  latest_date: string;
  dates: string[]; // 展示窗口交易日（升序）
  groups: string[];
  items: PublicFundEtfMarginItem[]; // 按最新余额降序
  totals: PublicFundEtfMarginTotals;
};

export async function fetchEtfMargin(
  days = 30,
  merged = false,
  signal?: AbortSignal,
): Promise<PublicFundEtfMarginResponse> {
  const resp = await apiClient.get<PublicFundEtfMarginResponse>('/api/v1/public-fund/etf-margin', {
    params: { days, merged },
    signal,
    timeout: 90_000,
  });
  return resp.data;
}

export type PublicFundIndustryTrendPoint = {
  report_date: string;
  share_pct: number; // 行业仓位占比 %
};

export type PublicFundIndustryTrendItem = {
  industry: string;
  points: PublicFundIndustryTrendPoint[];
};

export type PublicFundIndustryTrendResponse = {
  periods: string[];
  items: PublicFundIndustryTrendItem[];
};

export async function fetchIndustryTrend(
  industry: string,
): Promise<PublicFundIndustryTrendResponse> {
  const resp = await apiClient.get<PublicFundIndustryTrendResponse>(
    '/api/v1/public-fund/portfolio-industry-trend',
    { params: { industry }, timeout: 90_000 },
  );
  return resp.data;
}

export type PublicFundNavItem = {
  rank: number;
  ts_code: string;
  name?: string | null;
  fund_type?: string | null;
  management?: string | null;
  nav_date?: string | null; // 该基金最新净值日期
  unit_nav?: number | null; // 最新单位净值
  accum_nav?: number | null; // 最新累计净值
  chg_1w?: number | null; // 近 1 周涨跌幅 %
  chg_1m?: number | null; // 近 1 月涨跌幅 %
  chg_3m?: number | null; // 近 3 月涨跌幅 %
  chg_6m?: number | null; // 近 6 月涨跌幅 %
  chg_1y?: number | null; // 近 1 年涨跌幅 %
  chg_ytd?: number | null; // 今年来涨跌幅 %
  drift2_cnt?: number | null; // 近一年收益漂移 |实际−估算|>2% 的天数（后台统计中为 null）
  drift_days?: number | null; // 近一年参与漂移统计的天数
  score?: number | null; // 综合评分 0-100：近1年收益分位×60% + 无漂移分位×40%
};

export type PublicFundNavResponse = {
  nav_date: string; // 全市场最新净值日期
  total: number;
  page: number;
  page_size: number;
  sort_by: string;
  sort_order: string;
  keyword?: string | null;
  items: PublicFundNavItem[];
};

export type PublicFundNavDevItem = {
  rank: number;
  ts_code: string;
  name?: string | null;
  fund_type?: string | null;
  management?: string | null;
  nav_date?: string | null;
  est_ret?: number | null; // 持仓估算收益 %
  actual_ret?: number | null; // 实际当日收益 %
  deviation?: number | null; // 偏移 = 实际 − 估算 %
  coverage?: number | null; // 持仓行情覆盖率 %
};

export type PublicFundNavDevResponse = {
  nav_date: string;
  report_date: string; // 使用的持仓报告期
  total: number;
  page: number;
  page_size: number;
  sort_by: string;
  sort_order: string;
  keyword?: string | null;
  fund_count: number; // 参与统计基金数
  excluded_count: number; // 未参与（净值缺失/数据异常/覆盖率不足）
  tight_pct?: number | null; // 贴合（|偏移|≤0.3%）占比 %
  mild_pct?: number | null; // 轻度偏离（0.3%~1%）占比 %
  large_pct?: number | null; // 明显偏离（>1%）占比 %
  coverage_median?: number | null;
  items: PublicFundNavDevItem[];
};

export async function fetchNavDeviation(
  page = 1,
  pageSize = 50,
  sortBy?: string | null,
  sortOrder: 'asc' | 'desc' = 'desc',
  keyword?: string | null,
): Promise<PublicFundNavDevResponse> {
  const resp = await apiClient.get<PublicFundNavDevResponse>('/api/v1/public-fund/nav-deviation', {
    params: {
      page,
      page_size: pageSize,
      ...(sortBy ? { sort_by: sortBy, sort_order: sortOrder } : {}),
      ...(keyword ? { keyword } : {}),
    },
    timeout: 120_000, // 冷缓存全量计算（1.8 万基金持仓 × 全市场行情）约 10-30s
  });
  return resp.data;
}

export type PublicFundNavDevScatterPoint = {
  c: string; // 基金代码
  n?: string | null; // 名称
  t?: string | null; // 基金类型
  e?: number | null; // 估算收益 %
  a?: number | null; // 实际收益 %
  d?: number | null; // 偏移 %
  cov?: number | null; // 持仓覆盖率 %
};

export type PublicFundNavDevScatterResponse = {
  nav_date: string;
  report_date: string;
  fund_count: number;
  excluded_count: number;
  points: PublicFundNavDevScatterPoint[];
};

export async function fetchNavDeviationScatter(signal?: AbortSignal): Promise<PublicFundNavDevScatterResponse> {
  const resp = await apiClient.get<PublicFundNavDevScatterResponse>('/api/v1/public-fund/nav-deviation-scatter', {
    signal,
    timeout: 120_000, // 与 /nav-deviation 共用缓存，冷缓存首次约 10-30s
  });
  return resp.data;
}

// ── 单只基金净值走势（基金全量展开行图表） ──────────────────────────

export type FundNavHistoryItem = {
  nav_date: string;
  unit_nav: number | null; // 单位净值
  accum_nav: number | null; // 累计净值
  adj_nav: number | null; // 复权净值（分红再投资口径）
  pct: number | null; // 当日涨跌 %（复权净值环比，口径异常置空）
};

export type FundNavHistoryResponse = {
  ts_code: string;
  latest_nav_date: string;
  total: number;
  items: FundNavHistoryItem[]; // nav_date 升序
};

export async function fetchFundNavHistory(tsCode: string, days = 750): Promise<FundNavHistoryResponse> {
  const resp = await apiClient.get<FundNavHistoryResponse>('/api/v1/public-fund/fund-nav-history', {
    params: { ts_code: tsCode, days },
    timeout: 30_000,
  });
  return resp.data;
}

export async function fetchNavOverview(
  page = 1,
  pageSize = 50,
  sortBy?: string | null,
  sortOrder: 'asc' | 'desc' = 'desc',
  keyword?: string | null,
  signal?: AbortSignal,
): Promise<PublicFundNavResponse> {
  const resp = await apiClient.get<PublicFundNavResponse>('/api/v1/public-fund/nav-overview', {
    params: {
      page,
      page_size: pageSize,
      ...(sortBy ? { sort_by: sortBy, sort_order: sortOrder } : {}),
      ...(keyword ? { keyword } : {}),
    },
    signal,
    timeout: 90_000, // 冷缓存全量涨跌幅计算约 15-20s（通常命中兜底缓存秒回），放宽默认 30s
  });
  return resp.data;
}

export type PublicFundPortfolioHolding = {
  ratio?: number | null; // 占基金股票市值比 %
  mkv?: number | null; // 持股市值（元）
  rank?: number | null; // 该报告期内排名
};

export type PublicFundPortfolioStockItem = {
  symbol: string;
  name?: string | null;
  industry?: string | null;
  holdings: Record<string, PublicFundPortfolioHolding>; // report_date → 持仓数据
};

export type PublicFundPortfolioDetailResponse = {
  ts_code: string;
  name?: string | null;
  periods: string[]; // 最近 4 个报告期（新 → 旧）
  items: PublicFundPortfolioStockItem[];
};

export async function fetchFundPortfolioDetail(
  tsCode: string,
): Promise<PublicFundPortfolioDetailResponse> {
  const resp = await apiClient.get<PublicFundPortfolioDetailResponse>(
    '/api/v1/public-fund/portfolio-fund-detail',
    { params: { ts_code: tsCode }, timeout: 90_000 },
  );
  return resp.data;
}

export type PublicFundStyleRatioResponse = {
  a_code: string; // 分子指数代码
  b_code: string; // 分母指数代码
  start_date: string;
  latest_date: string;
  dates: string[]; // 升序 YYYY-MM-DD
  ratio: (number | null)[]; // a / b 收盘比值
  a_close: number[]; // 分子指数收盘
  b_close: number[]; // 分母指数收盘
  a_pct: (number | null)[]; // 分子指数当日涨跌%
  b_pct: (number | null)[]; // 分母指数当日涨跌%
};

export async function fetchStyleRatio(
  start?: string,
  a?: string,
  b?: string,
): Promise<PublicFundStyleRatioResponse> {
  const resp = await apiClient.get<PublicFundStyleRatioResponse>(
    '/api/v1/public-fund/etf-style-ratio',
    { params: { ...(start ? { start } : {}), ...(a ? { a } : {}), ...(b ? { b } : {}) }, timeout: 90_000 },
  );
  return resp.data;
}

export type AshareMvKlinePoint = {
  date: string; // YYYY-MM-DD
  open: number;
  high: number;
  low: number;
  close: number;
  pct_change: number | null; // 指数日涨跌 %
  mv: number | null; // 总市值（万亿元）
  pe: number | null; // 中证全指 PE-TTM
};

export type AshareMvKlineResponse = {
  start_date: string;
  end_date: string;
  total: number;
  points: AshareMvKlinePoint[];
};

/** A 股总市值 K 线（中证全指 OHLC + 总市值/PE，index_daily + index_dailybasic 合并） */
export async function fetchAshareMvKline(start: string, end: string): Promise<AshareMvKlineResponse> {
  const resp = await apiClient.get<AshareMvKlineResponse>('/api/v1/market/ashare-mv-kline', {
    params: { start_date: start, end_date: end },
    timeout: 120_000,
  });
  return resp.data;
}

export type MarginMktRatioPoint = {
  date: string; // YYYY-MM-DD
  ratio: number; // 平均维持担保比例 %（如 273.24 = 273.24%）
  fin_balance: number | null; // 融资余额（亿元）
  total_balance: number | null; // 两融余额（亿元）
  collateral_total: number | null; // 担保物总价值（亿元）
};

export type MarginMktRatioResponse = {
  total: number;
  points: MarginMktRatioPoint[];
};

/** 全市场融资融券平均维持担保比例全历史（中证数据披露，tushare margin_mkt_d，2015-01 起） */
export async function fetchMarginMktRatio(): Promise<MarginMktRatioResponse> {
  const resp = await apiClient.get<MarginMktRatioResponse>('/api/v1/market/margin-mkt-ratio', {
    timeout: 120_000,
  });
  return resp.data;
}

export type IndexCloseResponse = {
  code: string;
  start_date: string;
  latest_date: string;
  dates: string[]; // YYYY-MM-DD 升序
  closes: number[];
};

/** 指数收盘价逐日序列（融资余额曲线叠加指数走势等用途） */
export async function fetchIndexClose(code: string, start?: string): Promise<IndexCloseResponse> {
  const resp = await apiClient.get<IndexCloseResponse>('/api/v1/public-fund/index-close', {
    params: { code, ...(start ? { start } : {}) },
    timeout: 60_000,
  });
  return resp.data;
}

export type IndexPeBasicItem = {
  ts_code: string;
  name: string;
  trade_date: string; // YYYYMMDD
  pe: number | null; // 静态 PE
  pe_ttm: number | null; // PE-TTM
  pct: number | null; // PE-TTM 全历史分位 %（0-100）
};

export type IndexPeBasicResponse = {
  items: IndexPeBasicItem[];
  series?: IndexPeSeriesItem[]; // with_series=true 时返回
};

export type IndexPeSeriesItem = {
  ts_code: string;
  points: Array<[string, number, number]>; // [YYYYMMDD, pe_ttm, 全史分位%]
};

/** 批量指数 PE 估值（index_dailybasic，仅 A 股规模/风格指数支持）；withSeries 附带全历史序列 */
export async function fetchIndexPeBasic(codes: string[], withSeries = false): Promise<IndexPeBasicResponse> {
  const resp = await apiClient.get<IndexPeBasicResponse>('/api/v1/market/index-pe-basic', {
    params: { codes: codes.join(','), ...(withSeries ? { with_series: true } : {}) },
    timeout: 120_000,
  });
  return resp.data;
}

export type IndexPeDjItem = {
  index_code: string; // 蛋卷代码，如 CSIH30533
  name: string;
  date: string; // YYYY-MM-DD
  pe: number | null;
  pe_pct: number | null; // PE 分位 %（0-100，自 begin_at 起算，一般约 10 年）
  pct_begin: string | null;
  pb: number | null;
  pb_pct: number | null;
};

export type IndexPeDjResponse = {
  items: IndexPeDjItem[];
  history?: IndexPeSeriesItem[]; // with_history=true 时返回：周频 PE 历史序列（约 10 年）
};

/** 蛋卷基金指数估值快照（覆盖 tushare 不支持的指数，如中概互联50 CSIH30533）；withHistory 附带周频 PE 历史序列 */
export async function fetchIndexPeDj(codes: string[], withHistory = false): Promise<IndexPeDjResponse> {
  const resp = await apiClient.get<IndexPeDjResponse>('/api/v1/market/index-pe-dj', {
    params: { codes: codes.join(','), ...(withHistory ? { with_history: true } : {}) },
    timeout: 30_000,
  });
  return resp.data;
}

export type KdjBreadthPoint = {
  date: string;
  over_pct: number | null; // 超买占比 %（K>75 且 D>75）= 风险值
  under_pct: number | null; // 超卖占比 %（K<15 且 D<15）= 机会值
  over_pctile_1y: number | null; // 超买占比近一年分位
  under_pctile_1y: number | null; // 超卖占比近一年分位
  over_n: number | null;
  under_n: number | null;
  stock_n: number | null;
  sh_close: number | null;
  sh_pct: number | null;
  cyb_close: number | null; // 创业板指收盘
};

export type KdjBreadthResponse = {
  latest_date: string;
  stock_n: number;
  market_state: string;
  rating: string;
  score: number;
  /** 当日是否处于因果上升段（滚动一年启动点中位数起点；结束沿用旧版综合评分分档分段结束日） */
  causal_rising?: boolean;
  note: string;
  points: KdjBreadthPoint[];
};

/** 机会与风险分析（KDJ 超买/超卖占比；board=all 沪深 A 股（不含北交所）/ cyb 创业板 / star 科创板） */
export type KdjBoard = 'all' | 'cyb' | 'star';

export async function fetchKdjBreadth(board: KdjBoard = 'all'): Promise<KdjBreadthResponse> {
  const resp = await apiClient.get<KdjBreadthResponse>('/api/v1/market/kdj-breadth', {
    params: { board },
    timeout: 180_000,
  });
  return resp.data;
}

/** A 股（后复权）/ 港股（不复权）日线（按上证交易日历对齐），用于机会与风险分析叠加；includeScore 时附带当日 v2 技术评分 */
export type StockPeriodSeriesResponse = {
  code: string;
  name?: string | null;
  market?: 'A' | 'HK';
  points: { date: string; close: number | null; score?: number | null }[];
};

export async function fetchStockPeriodSeries(
  code: string,
  start: string,
  end: string,
  market?: 'A' | 'HK',
  includeScore = false,
): Promise<StockPeriodSeriesResponse> {
  const resp = await apiClient.get<StockPeriodSeriesResponse>('/api/v1/market/stock-period-series', {
    params: {
      code,
      start,
      end,
      ...(market ? { market } : {}),
      ...(includeScore ? { include_score: true } : {}),
    },
    timeout: 60_000,
  });
  return resp.data;
}

export type OverlaySymbolItem = {
  market: 'A' | 'HK';
  code: string;
  name: string;
};

/** 按代码或名称搜索可叠加的 A 股 / 港股通标的 */
export async function searchOverlaySymbols(q: string): Promise<OverlaySymbolItem[]> {
  const resp = await apiClient.get<{ items: OverlaySymbolItem[] }>('/api/v1/market/overlay-symbols', {
    params: { q },
    timeout: 20_000,
  });
  return resp.data.items ?? [];
}

export type TopMoverItem = {
  code: string;
  name: string | null;
  pct: number; // 上升段累计涨幅 %（全市场上升段，段内首末后复权收盘复利）
  days: number; // 有效覆盖的上升段数
  segs_total: number;
};

/** [start, end] 区间内上升段累计涨幅 Top 榜（机会风险面板）：items=A股，hkItems=港股通 */
export async function fetchTopMovers(
  start: string,
  end: string,
  limit = 7,
  hkLimit = 3,
  board: 'all' | 'cyb' | 'star' = 'all',
  segmentMode: 'history' | 'causal' = 'history',
  signal?: AbortSignal,
): Promise<{ items: TopMoverItem[]; hkItems: TopMoverItem[] }> {
  const resp = await apiClient.get<{ items: TopMoverItem[]; hk_items: TopMoverItem[] }>('/api/v1/market/top-movers', {
    params: { start, end, market: 'A', board, limit, hk_limit: hkLimit, segment_mode: segmentMode },
    timeout: 300_000, // 冷缓存下板块重算抢占 CPU，top-movers 可能被拖慢
    signal,
  });
  return { items: resp.data.items ?? [], hkItems: resp.data.hk_items ?? [] };
}

// ── 机会风险·上升段累计收益排行（3 板块 × 6 时段） ──
export type OpriskRankSegment = {
  start: string;
  end: string;
  pct: number;
};

export type OpriskRankItem = {
  code: string;
  name?: string | null;
  market: 'A' | 'HK';
  score?: number | null; // 个股当前技术评分（随排行快照每日更新）
  trend_score?: number | null; // 趋势确认分
  opportunity_score?: number | null; // KDJ 机会分
  overheat_score?: number | null; // 过热风险分
  pct: number;
  days: number;
  segs_total: number;
  win_rate: number; // 上升段胜率 %（段收益≥0 的有效上升段占比）
  segments: OpriskRankSegment[];
};

export type OpriskRankWindow = {
  key: '1m' | '3m' | '1y' | '3y' | '5y' | 'all';
  label: string;
  start: string;
  end: string;
  items: OpriskRankItem[];
  win_rate_items: OpriskRankItem[];
};

export type OpriskRankBoard = {
  board: 'all' | 'cyb' | 'star';
  label: string;
  windows: OpriskRankWindow[];
};

export type OpriskRiseRankingsResponse = {
  latest_date: string;
  limit_a: number;
  limit_hk: number;
  boards: OpriskRankBoard[];
  /** 因果判断口径的上升段排行（与 boards 同结构；后端快照版本 8 起提供） */
  causal_boards?: OpriskRankBoard[];
  snapshot_version?: number;
  score_ranking?: OpriskScoreRankItem[];
  score_ranking_all?: OpriskScoreRankItem[];
  /** 因果判断口径的评分排行（后端排行快照版本 10 起提供；版本 11 起用滚动一年启动点中位数起点，版本 12 起结束沿用旧版综合评分分档分段结束日，版本 13 起结束判定不再要求风险值逐日上升） */
  causal_score_ranking?: OpriskScoreRankItem[];
  causal_score_ranking_all?: OpriskScoreRankItem[];
  score_date_a?: string | null;
  score_date_hk?: string | null;
};

export type OpriskScoreRankItem = {
  code: string;
  name?: string | null;
  market: 'A' | 'HK';
  score: number;
  trend_score?: number | null;
  opportunity_score?: number | null;
  overheat_score?: number | null;
  previous_score?: number | null;
  score_change?: number | null;
  return_rank: boolean;
  win_rate_rank: boolean;
};

/** 机会风险·上升段累计收益排行：全市场/创业板/科创板 × 1月~全量，A 股前 10 + 港股通前 5 */
export async function fetchOpriskRiseRankings(): Promise<OpriskRiseRankingsResponse> {
  const resp = await apiClient.get<OpriskRiseRankingsResponse>('/api/v1/market/oprisk-rise-rankings', {
    timeout: 300_000, // 首次计算需要一次性载入全量行情，给足超时
  });
  return resp.data;
}

export type OpriskStrategySegment = {
  start: string;
  end: string;
  code?: string | null;
  name?: string | null;
  market?: 'A' | 'HK' | null;
  score?: number | null;
  top5_rank?: number | null;
  avg_profit_ratio?: number | null;
  stage_return_pct?: number | null;
};

export type OpriskStrategyYearMetric = {
  return_pct?: number | null;
  win_rate?: number | null;
  product?: number | null;
  segments_count: number;
  valid_segments_count: number;
  rank?: number | null;
  weight_pct?: number | null;
};

export type OpriskStrategySummary = {
  key: string;
  board: 'cyb' | 'star';
  board_label: string;
  mode: 'return' | 'win_rate';
  mode_label: string;
  segments: OpriskStrategySegment[];
  year: OpriskStrategyYearMetric;
};

export type OpriskStrategySummariesResponse = {
  latest_date: string;
  window_start?: string | null;
  /** 策略回放使用的上升段口径：history 历史回测 / causal 因果判断 */
  segment_mode?: 'history' | 'causal';
  snapshot_version?: number;
  any_board_rising?: boolean;
  rising_boards?: Array<'cyb' | 'star'>;
  strategies: OpriskStrategySummary[];
};

/** 机会风险·四套固定筛选策略近一年业绩与最近上升段选股 */
export async function fetchOpriskStrategySummaries(
  segmentMode: 'history' | 'causal' = 'history',
): Promise<OpriskStrategySummariesResponse> {
  const resp = await apiClient.get<OpriskStrategySummariesResponse>(
    '/api/v1/market/oprisk-strategy-summaries',
    {
      params: { segment_mode: segmentMode },
      timeout: 300_000, // 首次重放需载入全量行情，给足超时
    },
  );
  return resp.data;
}

export type OpriskScorePercentileItem = {
  code: string;
  market: 'A' | 'HK';
  score_percentile?: number | null;
};

export type OpriskScorePercentilesResponse = {
  latest_date: string;
  start: string;
  end: string;
  items: OpriskScorePercentileItem[];
};

/** 机会风险·评分排行分位：按外部所选日期区间计算（含手动缩放） */
export async function fetchOpriskScorePercentiles(
  start: string,
  end: string,
  segmentMode: 'history' | 'causal' = 'history',
): Promise<OpriskScorePercentilesResponse> {
  const resp = await apiClient.get<OpriskScorePercentilesResponse>('/api/v1/market/oprisk-score-percentiles', {
    params: { start, end, segment_mode: segmentMode },
    timeout: 300_000, // 旧快照首次打开会补算历史评分，给足超时
  });
  return resp.data;
}

// ── 行业技术评分（行业仓位 tab 展开行） ──
export type IndustryKdjPoint = {
  date: string;
  over_pct: number | null; // 行业超买占比 %
  under_pct: number | null; // 行业超卖占比 %
  over_pctile_1y: number | null;
  under_pctile_1y: number | null;
  score: number | null; // 当日综合评分 0-100
  trend_score?: number | null; // 趋势确认分
  opportunity_score?: number | null; // KDJ 机会分
  overheat_score?: number | null; // 过热风险分
  stock_n: number | null;
  index_close: number | null; // 同花顺行业指数收盘（881xxx）
  index_pct_chg: number | null; // 行业指数当日涨跌幅 %
};

export type IndustryKdjResponse = {
  industry: string;
  latest_date: string;
  stock_n: number;
  score: number;
  trend_score?: number | null;
  opportunity_score?: number | null;
  overheat_score?: number | null;
  market_state: string;
  rating: string;
  points: IndustryKdjPoint[];
  indicator_signals?: StockIndicatorSignals | null;
};

export type IndustryKdjAllResponse = {
  latest_date: string;
  days: number;
  items: IndustryKdjResponse[];
};

export async function fetchIndustryKdj(industry: string, days = 250): Promise<IndustryKdjResponse> {
  const resp = await apiClient.get<IndustryKdjResponse>(
    '/api/v1/market/industry-kdj-breadth',
    { params: { industry, days }, timeout: 120_000 },
  );
  return resp.data;
}

export async function fetchIndustryKdjAll(days = 250): Promise<IndustryKdjAllResponse> {
  const resp = await apiClient.get<IndustryKdjAllResponse>(
    '/api/v1/market/industry-kdj-all',
    { params: { days }, timeout: 120_000 },
  );
  return resp.data;
}

// ── 个股技术评分（个股全量 tab 展开行） ──
export type StockKdjPoint = {
  date: string;
  close: number | null; // 当日收盘价（个股走势线用）
  score: number | null; // 综合评分 0-100
  trend_score?: number | null; // 趋势确认分
  opportunity_score?: number | null; // KDJ 机会分
  overheat_score?: number | null; // 过热风险分
  risk_pct: number | null; // 风险分位（个股自身近1年）
  opp_pct: number | null; // 机会分位
  k: number | null;
  d: number | null;
  j: number | null;
  bias20: number | null;
  dist_high60: number | null;
  dist_low60: number | null;
  up_streak: number | null;
  down_streak: number | null;
};

export type StockIndicatorSignal = {
  key: string;
  label: string;
  condition: string;
  passed: boolean | null; // true=满足 / false=不满足 / null=数据不足
  detail: string | null;
};

export type StockIndicatorSignals = {
  date: string | null; // 指标对应交易日
  items: StockIndicatorSignal[];
};

export type StockKdjResponse = {
  code: string;
  latest_date: string;
  score: number;
  trend_score?: number | null;
  opportunity_score?: number | null;
  overheat_score?: number | null;
  risk_pct: number | null;
  opp_pct: number | null;
  market_state: string;
  rating: string;
  points: StockKdjPoint[];
  indicator_signals?: StockIndicatorSignals | null;
  is_intraday?: boolean; // 最新点是否为盘中实时行情临时评分
  as_of?: string | null; // 临时评分对应的行情快照时间
};

export async function fetchStockKdjScore(
  code: string,
  days = 750,
  includeIntraday = false,
): Promise<StockKdjResponse> {
  const resp = await apiClient.get<StockKdjResponse>('/api/v1/market/stock-kdj-score', {
    params: { code, days, ...(includeIntraday ? { include_intraday: true } : {}) },
    timeout: 120_000,
  });
  return resp.data;
}

// ── 个股技术评分（最新日批量，行业仓位展开个股列表用） ──
export type StockKdjLatestItem = {
  code: string; // A 股 6 位裸代码 / 港股 HK+5 位
  score: number | null;
  rating: string | null;
  trend_score?: number | null;
  opportunity_score?: number | null;
  overheat_score?: number | null;
};

export type StockKdjLatestResponse = {
  latest_date: string;
  total: number;
  items: StockKdjLatestItem[];
  is_intraday?: boolean;
  as_of?: string | null;
};

export async function fetchStockKdjScoresLatest(): Promise<StockKdjLatestResponse> {
  const resp = await apiClient.get<StockKdjLatestResponse>('/api/v1/market/stock-kdj-scores-latest', {
    timeout: 120_000,
  });
  return resp.data;
}

// ── 当日个股推荐（行业仓位顶部）：新评分三分项筛选 + 风险值环比↑、机会值环比↓；支持历史回看 ──
export type StockKdjRecommendItem = {
  code: string; // A 股 6 位裸代码 / 港股 HK+5 位
  name: string | null;
  industry: string | null; // 同花顺行业（未映射为 null）
  score: number;
  rating: string;
  trend_score?: number | null;
  opportunity_score?: number | null;
  overheat_score?: number | null;
  risk_pct: number;
  opp_pct: number;
  risk_chg: number;
  opp_chg: number;
  // 是否属于最新报告期基金持仓（实时标记不进快照；false=非基金持仓）
  in_holdings?: boolean;
  // 量比：anchor 日成交量 ÷ 此前 5 个交易日均量（实时计算不进快照；≥1.5 放量、≥2 剧烈放量，null=数据不足）
  volume_ratio: number | null;
  // 回看效果（推荐日 = anchor_date；今日推荐时均为 null）
  close_rec: number | null;
  pct_1d: number | null;
  pct_5d: number | null;
  pct_since: number | null;
};

export type StockKdjRecommendResponse = {
  anchor_date: string; // 推荐基准日
  latest_date: string; // 最新交易日（效果统计截至）
  total: number;
  items: StockKdjRecommendItem[];
  from_snapshot: boolean; // true=读取当日冻结快照；false=实时计算（并已落快照）
  rule_version?: number; // 1=旧推荐规则快照；2=机会/趋势/过热三维规则
};

export async function fetchStockKdjRecommend(date?: string): Promise<StockKdjRecommendResponse> {
  const resp = await apiClient.get<StockKdjRecommendResponse>('/api/v1/market/stock-kdj-recommend', {
    params: date ? { date } : undefined,
    timeout: 120_000,
  });
  return resp.data;
}

// ── 市场风控曲线：所选指数级风控值 + 20日跑赢该指数个股占比 + 指数收盘 ──
export type IndexRiskCurvePoint = {
  date: string;
  risk?: number | null; // 红线：指数级风控值 0-100
  outperform?: number | null; // 黄线：20日跑赢上证个股占比 %
  sh_close?: number | null;
  sh_pct?: number | null;
};

export type IndexRiskCurveResponse = {
  latest_date: string;
  stock_n: number; // 最新日参与黄线统计的个股数
  risk_note: string;
  out_note: string;
  points: IndexRiskCurvePoint[];
};

export async function fetchIndexRiskCurve(): Promise<IndexRiskCurveResponse> {
  const resp = await apiClient.get<IndexRiskCurveResponse>('/api/v1/market/index-risk-curve', {
    timeout: 120_000, // 冷缓存首次计算约 10-20 秒（stock_daily 百万行级）
  });
  return resp.data;
}

// ── 申万行业位置象限（sw_daily 滚动分位轨迹） ──────────────────────

export type SwQuadrantLatest = {
  date: string; // YYYYMMDD
  close: number | null; // 收盘点位
  pe: number | null; // 市盈率
  amount_yi: number | null; // 成交额（亿元）
  turnover: number | null; // 换手率 %（成交额/流通市值）
  pe_pct: number | null; // 市盈率分位
  pe_chg: number | null; // 当前 PE 较上月末变化幅度 %（(cur-prev)/prev*100）
  close_chg: number | null; // 指数收盘较上月末涨跌幅 %（(cur-prev)/prev*100）
  amt_pct: number | null; // 成交额分位
  tr_pct: number | null; // 换手率分位
  price_pct: number | null; // 价格分位
};

export type SwQuadrantIndustry = {
  code: string; // 如 801081.SI
  name: string; // 二级行业名，如 半导体
  parent_name: string | null; // 一级父行业名，如 电子
  latest: SwQuadrantLatest | null;
};

export type SwQuadrantSeries = {
  code: string;
  // 逐日 [date(YYYYMMDD), 市盈率分位, 成交额分位, 换手率分位, 价格分位]，值 0-100，预热期可为 null
  vals: [string, number | null, number | null, number | null, number | null][];
};

export type SwQuadrantResponse = {
  span: string;
  span_days: number;
  latest_date: string;
  metric_note: string;
  industries: SwQuadrantIndustry[];
  series: SwQuadrantSeries[];
};

export type SwQuadrantSpan = '1m' | '3m' | '6m' | '1y' | '3y' | '5y' | 'all';

export async function fetchSwQuadrant(span: SwQuadrantSpan = '3y'): Promise<SwQuadrantResponse> {
  const resp = await apiClient.get<SwQuadrantResponse>('/api/v1/market/sw-quadrant', {
    params: { span },
  });
  return resp.data;
}

export type SwMemberStock = {
  code: string;
  name: string | null;
  close: number | null;
  pct_chg: number | null;
  month_end_pct?: number | null; // 最新收盘较上月末涨跌幅 %
  date: string | null;
};

export type SwMemberResponse = {
  l2_code: string;
  industry_name: string;
  parent_name: string | null;
  total: number;
  stocks: SwMemberStock[];
};

export async function fetchSwQuadrantMembers(code: string): Promise<SwMemberResponse> {
  const resp = await apiClient.get<SwMemberResponse>('/api/v1/market/sw-quadrant-members', {
    params: { code },
  });
  return resp.data;
}

// ── 资金看板（宽基 ETF 分类聚合规模日差值） ──────────────────────

export type EtfFlowBoardRow = {
  date: string; // YYYY-MM-DD
  total: number | null; // 该日宽基合计规模（亿元）
  vals: (number | null)[]; // 与 cols 一一对应：当日规模−前一日规模（亿元）
};

export type EtfFlowCostItem = {
  cost: number | null; // 买入成本（指数点位）
  current: number | null; // 最新指数收盘价
  pl_pct: number | null; // 浮盈 %（现价相对成本）
  inflow: number | null; // 区间累计净流入（亿元）
  days: number; // 参与计算的交易日数
};

export type EtfFlowTopItem = {
  code: string;
  name?: string | null;
  category: string;
  amount?: number | null; // 入选日成交额（亿元）
};

export type EtfFlowTopRow = {
  date: string;
  net_buy?: number | null; // 当日净买入额（亿元）
};

export type EtfFlowTop20 = {
  selection_date: string;
  items: EtfFlowTopItem[];
  rows: EtfFlowTopRow[];
};

export type EtfFlowIndicatorRow = {
  key: string; // macd / obv / kdj / rsi / ma
  label: string;
  condition?: string;
  values: Record<string, boolean | null>; // 分类名 → 是否满足（null=数据不足）
  details?: Record<string, string | null>; // 分类名 → 指标数值（tooltip）
};

export type EtfFlowIndicators = {
  date?: string; // 当前展示的指标信号日期 YYYY-MM-DD
  latest_date?: string; // 最新可查看日期 YYYY-MM-DD（日期选择器上限）
  available_dates?: string[]; // 可切换交易日（升序）
  rows: EtfFlowIndicatorRow[];
};

export type EtfFlowBoardResponse = {
  cols: string[];
  rows: EtfFlowBoardRow[];
  note: string;
  cost?: Record<string, EtfFlowCostItem> | null; // 分类名 → 买入成本（仅宽基）
  sh_close?: Record<string, number> | null; // YYYY-MM-DD → 上证指数收盘（仅宽基）
  sh_pct_chg?: Record<string, number> | null; // YYYY-MM-DD → 上证指数当日涨跌幅%（仅宽基）
  top20?: EtfFlowTop20 | null; // 成交额前 20 宽基 ETF 每日净买入（仅宽基）
  indicators?: EtfFlowIndicators | null; // 宽基技术指标信号表（仅宽基）
};

export async function fetchEtfFlowBoard(
  days = 20,
  indicatorDate?: string | null,
): Promise<EtfFlowBoardResponse> {
  const resp = await apiClient.get<EtfFlowBoardResponse>('/api/v1/market/etf-flow-board', {
    params: indicatorDate ? { days, indicator_date: indicatorDate } : { days },
    timeout: 120_000, // 近 3 年窗口冷查询约数秒，放宽默认 30s
  });
  return resp.data;
}

export type EtfFlowRankItem = {
  name: string;
  value: number | null; // 区间累计净流入（亿元），降序
};

export type EtfFlowRankResponse = {
  period: '5d' | '21d' | 'ytd';
  end_date: string;
  items: EtfFlowRankItem[];
};

export async function fetchEtfFlowRank(period: '5d' | '21d' | 'ytd'): Promise<EtfFlowRankResponse> {
  const resp = await apiClient.get<EtfFlowRankResponse>('/api/v1/market/etf-flow-rank', {
    params: { period },
  });
  return resp.data;
}

// ── 资金看板·行业主题（与宽基同构，分类不同） ──────────────────────

export async function fetchEtfThemeBoard(days = 20): Promise<EtfFlowBoardResponse> {
  const resp = await apiClient.get<EtfFlowBoardResponse>('/api/v1/market/etf-theme-board', {
    params: { days },
    timeout: 120_000, // 近 3 年窗口冷查询约数秒，放宽默认 30s
  });
  return resp.data;
}

export async function fetchEtfThemeRank(period: '5d' | '21d' | 'ytd'): Promise<EtfFlowRankResponse> {
  const resp = await apiClient.get<EtfFlowRankResponse>('/api/v1/market/etf-theme-rank', {
    params: { period },
  });
  return resp.data;
}
