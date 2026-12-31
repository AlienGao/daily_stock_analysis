# -*- coding: utf-8 -*-
"""Market statistics API schemas."""

from typing import Dict, List, Optional, Union

from pydantic import BaseModel, Field


class StockIndicatorSignal(BaseModel):
    key: str
    label: str
    condition: str
    passed: Optional[bool] = None  # True=满足 / False=不满足 / None=数据不足
    detail: Optional[str] = None


class StockIndicatorSignals(BaseModel):
    date: Optional[str] = None  # 指标对应交易日
    items: List[StockIndicatorSignal] = []


class NewHighDateItem(BaseModel):
    date: str = Field(..., description="创新高日期 YYYYMMDD")
    hfq_close: float = Field(..., description="后复权收盘价")


class HfqNewHighItem(BaseModel):
    ts_code: str
    stock_code: str
    stock_name: str
    latest_new_high_date: str
    latest_new_high_close: float
    new_high_count: int
    current_hfq_close: Optional[float] = None
    drawdown_from_high_pct: Optional[float] = None
    ytd_hfq_return_pct: Optional[float] = Field(
        None, description="2026 年初首个交易日后复权收盘至今涨幅（%）"
    )
    latest_consecutive_drawdown_pct: Optional[float] = Field(
        None, description="最近一段连续下跌（至少 2 个交易日）的跌幅（%）"
    )
    latest_consecutive_drawdown_days: Optional[int] = Field(None, description="最近一段连续下跌的交易日数")
    latest_consecutive_drawdown_start_date: Optional[str] = None
    latest_consecutive_drawdown_end_date: Optional[str] = None
    latest_consecutive_gain_pct: Optional[float] = Field(
        None, description="最近一段连续上涨（至少 2 个交易日）的涨幅（%）"
    )
    latest_consecutive_gain_days: Optional[int] = Field(None, description="最近一段连续上涨的交易日数")
    latest_consecutive_gain_start_date: Optional[str] = None
    latest_consecutive_gain_end_date: Optional[str] = None
    new_high_dates: List[NewHighDateItem] = Field(default_factory=list)


class HfqNewHighListResponse(BaseModel):
    start_date: str
    as_of_date: str
    recent_trade_dates: List[str] = Field(default_factory=list, description="最近 5 个交易日 YYYYMMDD（降序）")
    total: int
    items: List[HfqNewHighItem] = Field(default_factory=list)


class HfqBollPickItem(BaseModel):
    ts_code: str
    stock_code: str
    stock_name: str
    latest_new_high_date: str
    latest_new_high_close: Optional[float] = None
    current_hfq_close: float
    drawdown_from_high_pct: Optional[float] = Field(None, description="现价相对最近新高偏离（%），越接近 0 越近新高")
    boll_mid: float
    boll_lower: float
    boll_upper: Optional[float] = None
    dist_mid_pct: float = Field(..., description="现价相对 BOLL 中轨偏离（%）")
    dist_lower_pct: float = Field(..., description="现价相对 BOLL 下轨偏离（%）")
    dist_upper_pct: Optional[float] = Field(None, description="现价相对 BOLL 上轨偏离（%）")
    band_zone: str = Field(..., description="mid / lower / upper / 组合如 mid_lower / upper_mid")


class HfqBollPickListResponse(BaseModel):
    start_date: str
    as_of_date: str
    lookback_days: int
    near_pct: float
    max_drawdown_from_high_pct: float = Field(
        default=20.0,
        description="距最近新高最大回撤（%），超出则排除",
    )
    cutoff_date: str
    total: int
    items: List[HfqBollPickItem] = Field(default_factory=list)


class HfqKLineItem(BaseModel):
    date: str
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    close: float
    volume: Optional[float] = None


class HfqKLineResponse(BaseModel):
    stock_code: str
    start_date: str
    end_date: str
    data: List[HfqKLineItem] = Field(default_factory=list)


class HkGgtComponentItem(BaseModel):
    trade_date: str
    hk_code: str
    name: Optional[str] = None
    latest_price: Optional[float] = None
    pct_change: Optional[float] = None
    change_amount: Optional[float] = None
    open: Optional[float] = Field(None, alias="open")
    high: Optional[float] = None
    low: Optional[float] = None
    prev_close: Optional[float] = None
    volume: Optional[float] = None
    amount: Optional[float] = None

    class Config:
        populate_by_name = True


class HkGgtComponentListResponse(BaseModel):
    trade_date: str
    total: int
    items: List[HkGgtComponentItem] = Field(default_factory=list)
    available_dates: List[str] = Field(default_factory=list)


class HkGgtMinuteBarItem(BaseModel):
    hk_code: str
    trade_date: str
    bar_time: str
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    close: Optional[float] = None
    prev_close: Optional[float] = None
    pct_change: Optional[float] = None
    volume: Optional[float] = None
    amount: Optional[float] = None
    avg_price: Optional[float] = None
    period: str = "1"
    source: str


class HkGgtMinuteBarListResponse(BaseModel):
    hk_code: str
    trade_date: str
    total: int
    items: List[HkGgtMinuteBarItem] = Field(default_factory=list)


class HkStockRealtimeItem(BaseModel):
    hk_code: str
    name: Optional[str] = None
    latest_price: Optional[float] = None
    pct_change: Optional[float] = None
    bar_time: Optional[str] = None
    intraday_consecutive_drawdown_pct: Optional[float] = None
    intraday_consecutive_drawdown_minutes: Optional[int] = None
    intraday_consecutive_drawdown_start_time: Optional[str] = None
    intraday_consecutive_drawdown_end_time: Optional[str] = None
    minute_change_pct: Optional[float] = None
    minute_change_start_time: Optional[str] = None
    minute_change_end_time: Optional[str] = None


class HkAfternoonRiseItem(BaseModel):
    hk_code: str
    name: Optional[str] = None
    morning_close: float = Field(..., description="上午收盘价（13:00 前最后一根分钟收盘价）")
    first_cross_time: str = Field(..., description="下午首次超过上午收盘价的时间")
    first_cross_price: float = Field(..., description="首次超过时的分钟价")
    cross_gain_pct: float = Field(..., description="首次超过时相对上午收盘价的涨幅（%）")
    latest_price: Optional[float] = None
    latest_gain_pct: Optional[float] = Field(None, description="最新价相对上午收盘价的涨幅（%）")
    latest_bar_time: Optional[str] = None


class HkMinuteBollAlertItem(BaseModel):
    id: int
    trade_date: str
    hk_code: str
    name: Optional[str] = None
    bar_time: str
    band: str
    band_label: Optional[str] = None
    close: float
    band_value: float
    boll_mid: float
    boll_lower: float
    distance_pct: float
    source: str
    created_at: Optional[str] = None


class HkStockRealtimeResponse(BaseModel):
    trade_date: str
    updated_at: Optional[str] = None
    market_open: bool = False
    total: int
    items: List[HkStockRealtimeItem] = Field(default_factory=list)
    top_drawdowns: List[HkStockRealtimeItem] = Field(default_factory=list)
    top_gainers: List[HkStockRealtimeItem] = Field(default_factory=list)
    today_boll_alerts: List[HkMinuteBollAlertItem] = Field(default_factory=list)
    afternoon_rise_total: int = Field(0, description="下午超过上午收盘价的个股数")
    afternoon_scanned: int = Field(0, description="有上午收盘价数据的成份股数量")
    afternoon_risers: List[HkAfternoonRiseItem] = Field(default_factory=list)


class HkStockListItem(BaseModel):
    hk_code: str
    name: Optional[str] = None
    pinyin_full: Optional[str] = None
    pinyin_abbr: Optional[str] = None
    latest_price: Optional[float] = None
    pct_change: Optional[float] = None
    top_a_index: Optional[str] = None
    top_a_index_code: Optional[str] = None
    top_a_index_corr: Optional[float] = None
    boll_mid: Optional[float] = None
    boll_upper: Optional[float] = None
    boll_lower: Optional[float] = None
    boll_mid_dist_pct: Optional[float] = None
    boll_upper_dist_pct: Optional[float] = None
    boll_lower_dist_pct: Optional[float] = None
    high_n_price: Optional[float] = None
    drawdown_pct: Optional[float] = None
    latest_consecutive_drawdown_pct: Optional[float] = None
    latest_consecutive_drawdown_days: Optional[int] = None
    latest_consecutive_drawdown_start_date: Optional[str] = None
    latest_consecutive_drawdown_end_date: Optional[str] = None
    latest_consecutive_gain_pct: Optional[float] = None
    latest_consecutive_gain_days: Optional[int] = None
    latest_consecutive_gain_start_date: Optional[str] = None
    latest_consecutive_gain_end_date: Optional[str] = None
    indicator_signals: Optional[StockIndicatorSignals] = None
    kdj_score: Optional[int] = Field(
        None,
        description="技术评分（0-100，80% KDJ机会分 + 20% 趋势确认分 - 10% 过热分，与个股全量同口径）",
    )
    kdj_rating: Optional[str] = Field(None, description="技术评分评级：积极参与/逢低布局/观望/谨慎防御")
    trend_score: Optional[int] = Field(None, description="趋势确认分 0-100（MACD/RSI/OBV/MA）")
    opportunity_score: Optional[int] = Field(None, description="KDJ 机会分 0-100")
    overheat_score: Optional[int] = Field(None, description="过热风险分 0-100，越高越热")


class HkStockListResponse(BaseModel):
    trade_date: str
    recent_trade_dates: List[str] = Field(
        default_factory=list,
        description="行情批次中最近 5 个港股交易日，供近期回撤/涨幅展示筛选",
    )
    total: int
    items: List[HkStockListItem] = Field(default_factory=list)


class HkStockKLineItem(BaseModel):
    date: str
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    close: float
    volume: Optional[float] = None
    boll_mid: Optional[float] = None
    boll_upper: Optional[float] = None
    boll_lower: Optional[float] = None


class HkStockKLineResponse(BaseModel):
    hk_code: str
    start_date: str
    end_date: str
    data: List[HkStockKLineItem] = Field(default_factory=list)


class HkBollPickItem(BaseModel):
    hk_code: str
    name: str
    close: float
    band: str
    boll_mid: float
    boll_upper: float
    boll_lower: float
    dist_pct: Optional[float] = None


class HkBollPickListResponse(BaseModel):
    near_pct: float
    upper: List[HkBollPickItem] = Field(default_factory=list)
    mid: List[HkBollPickItem] = Field(default_factory=list)
    lower: List[HkBollPickItem] = Field(default_factory=list)


class HkRecentDeclineEndingItem(BaseModel):
    hk_code: str
    name: Optional[str] = None
    decline_days: int
    drawdown_pct: float
    start_date: str
    end_date: str
    rebound_pct: Optional[float] = Field(
        None, description="结束日收盘至最新收盘的反弹幅度（%）"
    )
    rebound_days: int = Field(0, description="结束日之后的交易日数")
    latest_price: Optional[float] = None
    latest_trade_date: Optional[str] = None


class HkRecentDeclineEndingSummary(BaseModel):
    avg_decline_days: Optional[float] = None
    avg_drawdown_pct: Optional[float] = None
    avg_rebound_pct: Optional[float] = None
    decline_days_dist: Dict[str, int] = Field(
        default_factory=dict, description="连跌天数分布，5+ 表示 5 天及以上"
    )


class HkRecentDeclineEndingResponse(BaseModel):
    trade_date: str
    recent_trade_dates: List[str] = Field(
        default_factory=list, description="行情批次中最近 N 个港股交易日（统计窗口）"
    )
    total: int
    summary: HkRecentDeclineEndingSummary = Field(default_factory=HkRecentDeclineEndingSummary)
    items: List[HkRecentDeclineEndingItem] = Field(default_factory=list)


class HkGgtPollResponse(BaseModel):
    polled: bool
    reason: Optional[str] = None
    trade_date: Optional[str] = None
    bar_time: Optional[str] = None
    saved: int = 0
    matched: Optional[int] = None
    alerts_created: int = 0


class EtfNewHighDateItem(BaseModel):
    date: str = Field(..., description="创新高日期 YYYYMMDD")
    close: float = Field(..., description="收盘价")


class EtfNewHighItem(BaseModel):
    ts_code: str
    stock_code: str
    stock_name: str
    category: Optional[str] = Field(None, description="ETF 分类：宽基/行业主题/跨境/商品/债券/货币")
    latest_new_high_date: str
    latest_new_high_close: float
    new_high_count: int
    current_close: Optional[float] = None
    drawdown_from_high_pct: Optional[float] = None
    ytd_return_pct: Optional[float] = Field(
        None, description="2026 年初首个交易日至今涨幅（%）"
    )
    new_high_dates: List[EtfNewHighDateItem] = Field(default_factory=list)


class EtfNewHighListResponse(BaseModel):
    start_date: str
    as_of_date: str
    total: int
    items: List[EtfNewHighItem] = Field(default_factory=list)


class EtfBollPickItem(BaseModel):
    ts_code: str
    stock_code: str
    stock_name: str
    category: Optional[str] = Field(None, description="ETF 分类：宽基/行业主题/跨境/商品/债券/货币")
    latest_new_high_date: str
    latest_new_high_close: Optional[float] = None
    current_close: float
    drawdown_from_high_pct: Optional[float] = Field(None, description="现价相对最近新高偏离（%），越接近 0 越近新高")
    boll_mid: float
    boll_lower: float
    boll_upper: Optional[float] = None
    dist_mid_pct: float = Field(..., description="现价相对 BOLL 中轨偏离（%）")
    dist_lower_pct: float = Field(..., description="现价相对 BOLL 下轨偏离（%）")
    dist_upper_pct: Optional[float] = Field(None, description="现价相对 BOLL 上轨偏离（%）")
    band_zone: str = Field(..., description="mid / lower / upper / 组合")
    mid_slope: Optional[float] = None


class EtfBollPickListResponse(BaseModel):
    start_date: str
    as_of_date: str
    lookback_days: int
    near_pct: float
    max_drawdown_from_high_pct: float = Field(
        default=30.0,
        description="距最近新高最大回撤（%），超出则排除",
    )
    cutoff_date: str
    total: int
    items: List[EtfBollPickItem] = Field(default_factory=list)


class EtfKLineItem(BaseModel):
    date: str
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    close: float
    volume: Optional[float] = None


class EtfKLineResponse(BaseModel):
    stock_code: str
    start_date: str
    end_date: str
    data: List[EtfKLineItem] = Field(default_factory=list)


class GlobalIndexNewHighDateItem(BaseModel):
    date: str = Field(..., description="创新高日期 YYYYMMDD")
    close: float = Field(..., description="收盘价")


class GlobalIndexNewHighItem(BaseModel):
    ts_code: str
    stock_code: str
    stock_name: str
    latest_new_high_date: str
    latest_new_high_close: float
    new_high_count: int
    current_close: Optional[float] = None
    drawdown_from_high_pct: Optional[float] = None
    ytd_return_pct: Optional[float] = Field(
        None, description="2026 年初首个交易日至今涨幅（%）"
    )
    new_high_dates: List[GlobalIndexNewHighDateItem] = Field(default_factory=list)


class GlobalIndexNewHighListResponse(BaseModel):
    start_date: str
    as_of_date: str
    total: int
    items: List[GlobalIndexNewHighItem] = Field(default_factory=list)


class GlobalIndexKLineItem(BaseModel):
    date: str
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    close: float
    volume: Optional[float] = None


class GlobalIndexKLineResponse(BaseModel):
    ts_code: str
    start_date: str
    end_date: str
    data: List[GlobalIndexKLineItem] = Field(default_factory=list)


class GlobalIndexBollPickItem(BaseModel):
    ts_code: str
    stock_code: str
    stock_name: str
    latest_new_high_date: str
    latest_new_high_close: Optional[float] = None
    current_close: float
    drawdown_from_high_pct: Optional[float] = None
    boll_mid: float
    boll_lower: float
    boll_upper: Optional[float] = None
    dist_mid_pct: float
    dist_lower_pct: float
    dist_upper_pct: Optional[float] = None
    band_zone: str


class GlobalIndexBollPickListResponse(BaseModel):
    start_date: str
    as_of_date: str
    lookback_days: int
    near_pct: float
    max_drawdown_from_high_pct: float = 30.0
    cutoff_date: str
    total: int
    items: List[GlobalIndexBollPickItem] = Field(default_factory=list)


# ── A 股指数（index_daily / index_weekly）──


class AIndexListItem(BaseModel):
    ts_code: str
    name: Optional[str] = None
    fullname: Optional[str] = None
    market: Optional[str] = None
    publisher: Optional[str] = None
    index_type: Optional[str] = None
    category: Optional[str] = None


class AIndexListResponse(BaseModel):
    total: int
    items: List[AIndexListItem] = Field(default_factory=list)


class AIndexNewHighDateItem(BaseModel):
    date: str = Field(..., description="创新高日期 YYYYMMDD")
    close: float = Field(..., description="收盘价")


class AIndexNewHighItem(BaseModel):
    ts_code: str
    stock_code: str
    stock_name: str
    category: Optional[str] = None
    latest_new_high_date: str
    latest_new_high_close: float
    new_high_count: int
    current_close: Optional[float] = None
    drawdown_from_high_pct: Optional[float] = None
    ytd_return_pct: Optional[float] = None
    new_high_dates: List[AIndexNewHighDateItem] = Field(default_factory=list)


class AIndexNewHighListResponse(BaseModel):
    start_date: str
    as_of_date: str
    total: int
    items: List[AIndexNewHighItem] = Field(default_factory=list)


class AIndexKLineItem(BaseModel):
    date: str
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    close: float
    volume: Optional[float] = None


class AIndexKLineResponse(BaseModel):
    ts_code: str
    start_date: str
    end_date: str
    freq: str = "daily"
    data: List[AIndexKLineItem] = Field(default_factory=list)


class AIndexBollPickItem(BaseModel):
    ts_code: str
    stock_code: str
    stock_name: str
    category: Optional[str] = None
    latest_new_high_date: str
    latest_new_high_close: Optional[float] = None
    current_close: float
    drawdown_from_high_pct: Optional[float] = None
    boll_mid: float
    boll_lower: float
    boll_upper: Optional[float] = None
    dist_mid_pct: float
    dist_lower_pct: float
    dist_upper_pct: Optional[float] = None
    band_zone: str


class AIndexBollPickListResponse(BaseModel):
    start_date: str
    as_of_date: str
    lookback_days: int
    near_pct: float
    max_drawdown_from_high_pct: float = 30.0
    cutoff_date: str
    total: int
    items: List[AIndexBollPickItem] = Field(default_factory=list)


class AIndexConstituentItem(BaseModel):
    con_code: str
    con_name: Optional[str] = None
    weight: Optional[float] = None
    trade_date: Optional[str] = None


class AIndexConstituentResponse(BaseModel):
    index_code: str
    total: int
    items: List[AIndexConstituentItem] = Field(default_factory=list)


class VixCurvePoint(BaseModel):
    date: str
    close: float
    pct_change: Optional[float] = None


class VixCurveResponse(BaseModel):
    start_date: str
    end_date: str
    total: int
    points: List[VixCurvePoint] = Field(default_factory=list)


class IndexOverlayPoint(BaseModel):
    t: int  # 相对启动日的交易日偏移（启动日=0，向前为负）
    date: str
    close: float
    pct: float  # 相对窗口起点（T-150）收盘涨跌幅 %


class IndexOverlayEvent(BaseModel):
    name: str
    date: str
    t: int
    close: float


class IndexOverlayWindow(BaseModel):
    key: str  # "519" | "924"
    name: str
    color: str
    event_date: str  # 启动日
    points: List[IndexOverlayPoint] = Field(default_factory=list)
    events: List[IndexOverlayEvent] = Field(default_factory=list)


class IndexOverlayStats(BaseModel):
    win519_days: int
    win924_days: int
    start519: float
    start924: float
    peak519: IndexOverlayPoint
    peak924: IndexOverlayPoint
    last924: IndexOverlayPoint


class IndexOverlayResponse(BaseModel):
    as_of: str  # 数据最新交易日 YYYY-MM-DD
    total_days: int  # 上证指数总交易日数
    windows: List[IndexOverlayWindow] = Field(default_factory=list)
    stats: IndexOverlayStats


class MvKlinePoint(BaseModel):
    date: str
    open: float
    high: float
    low: float
    close: float
    pct_change: Optional[float] = None  # 指数日涨跌 %
    mv: Optional[float] = None  # 总市值（万亿元）
    pe: Optional[float] = None  # 中证全指 PE-TTM


class AshareMvKlineResponse(BaseModel):
    start_date: str
    end_date: str
    total: int
    points: List[MvKlinePoint] = Field(default_factory=list)


class MarginMktRatioPoint(BaseModel):
    date: str  # YYYY-MM-DD
    ratio: float  # 平均维持担保比例 %（如 273.24 = 273.24%）
    fin_balance: Optional[float] = None  # 融资余额（亿元）
    total_balance: Optional[float] = None  # 两融余额（亿元）
    collateral_total: Optional[float] = None  # 担保物总价值（亿元）


class MarginMktRatioResponse(BaseModel):
    total: int
    points: List[MarginMktRatioPoint] = Field(default_factory=list)


class IndexPeBasicItem(BaseModel):
    ts_code: str
    name: str
    trade_date: str  # 最新交易日 YYYYMMDD
    pe: Optional[float] = None  # 静态 PE
    pe_ttm: Optional[float] = None  # PE-TTM
    pct: Optional[float] = None  # PE-TTM 全历史分位 %（0-100）


class IndexPeSeriesItem(BaseModel):
    ts_code: str
    # [YYYYMMDD, pe_ttm, 全史分位%] 紧凑对（null/NaN 已剔除）
    points: List[List[Union[str, float]]] = Field(default_factory=list)


class IndexPeBasicResponse(BaseModel):
    items: List[IndexPeBasicItem] = Field(default_factory=list)
    series: List[IndexPeSeriesItem] = Field(default_factory=list)  # with_series=true 时返回


class IndexPeDjItem(BaseModel):
    """蛋卷基金指数估值快照（覆盖 tushare 不支持的指数，如中概互联50）"""

    index_code: str  # 蛋卷代码，如 CSIH30533
    name: str
    date: str  # 数据日期 YYYY-MM-DD
    pe: Optional[float] = None
    pe_pct: Optional[float] = None  # PE 分位 %（0-100，自 begin_at 起算，一般约 10 年）
    pct_begin: Optional[str] = None  # 分位起算日期 YYYY-MM-DD
    pb: Optional[float] = None
    pb_pct: Optional[float] = None  # PB 分位 %（0-100）


class IndexPeDjResponse(BaseModel):
    items: List[IndexPeDjItem] = Field(default_factory=list)
    # with_history=true 时返回：周频 PE 历史序列（蛋卷 pe_history，day=all 约 10 年）
    history: List[IndexPeSeriesItem] = Field(default_factory=list)


class RiskBreadthPoint(BaseModel):
    date: str
    bull_pct: Optional[float] = None  # 多头形态个股占比 %（风控原始值）
    bull_pctile: Optional[float] = None  # 上述占比在全历史分布中的分位数 0-100（风控值）
    out_pct: Optional[float] = None  # 跑赢上证个股占比 %（贝塔与阿尔法）
    sh_close: Optional[float] = None  # 上证收盘
    sh_pct: Optional[float] = None  # 上证当日涨跌 %


class RiskBreadthResponse(BaseModel):
    latest_date: str
    stock_n: int  # 最新日参与统计的个股数
    bull_mean: float  # 多头形态占比的全历史均值 %
    bull_note: str  # 多头形态口径说明
    out_note: str  # 跑赢占比口径说明
    points: List[RiskBreadthPoint]


class KdjBreadthPoint(BaseModel):
    date: str
    over_pct: Optional[float] = None  # 超买占比 %（K>75 且 D>75）
    under_pct: Optional[float] = None  # 超卖占比 %（K<15 且 D<15）
    over_pctile_1y: Optional[float] = None  # 超买占比的近一年分位 0-100
    under_pctile_1y: Optional[float] = None  # 超卖占比的近一年分位 0-100
    over_n: Optional[int] = None
    under_n: Optional[int] = None
    stock_n: Optional[int] = None  # 当日参与统计个股数
    sh_close: Optional[float] = None  # 上证收盘
    sh_pct: Optional[float] = None  # 上证当日涨跌 %
    cyb_close: Optional[float] = None  # 创业板指收盘


class KdjBreadthResponse(BaseModel):
    latest_date: str
    stock_n: int  # 最新日参与统计个股数
    market_state: str  # 市场状态（偏热/中性/偏冷）
    rating: str  # 操作评级
    score: int  # 综合评分 0-100
    causal_rising: bool = False  # 当日处于因果上升段（滚动一年启动点中位数起点；旧版评分分档分段结束日）
    note: str  # 口径说明
    points: List[KdjBreadthPoint]


class IndustryKdjPoint(BaseModel):
    date: str
    over_pct: Optional[float] = None  # 行业超买占比 %
    under_pct: Optional[float] = None  # 行业超卖占比 %
    over_pctile_1y: Optional[float] = None
    under_pctile_1y: Optional[float] = None
    score: Optional[int] = None  # 当日综合评分 0-100
    trend_score: Optional[int] = None  # 趋势确认分 0-100
    opportunity_score: Optional[int] = None  # KDJ 机会分 0-100
    overheat_score: Optional[int] = None  # 过热风险分 0-100
    stock_n: Optional[int] = None
    index_close: Optional[float] = None  # 同花顺行业指数收盘（881xxx，ths_industry_index_daily）
    index_pct_chg: Optional[float] = None  # 行业指数当日涨跌幅 %


class IndustryKdjResponse(BaseModel):
    industry: str
    latest_date: str
    stock_n: int  # 行业个股数
    score: int  # 最新日综合评分 0-100
    trend_score: Optional[int] = None
    opportunity_score: Optional[int] = None
    overheat_score: Optional[int] = None
    market_state: str
    rating: str
    points: List[IndustryKdjPoint]
    indicator_signals: Optional[StockIndicatorSignals] = None


class IndustryKdjAllResponse(BaseModel):
    latest_date: str
    days: int
    items: List[IndustryKdjResponse]


# ---------- 个股级技术评分（机会/趋势确认/过热三分项） ----------

class StockKdjPoint(BaseModel):
    date: str
    close: Optional[float] = None  # 当日收盘价（个股走势线用）
    score: Optional[int] = None  # 技术评分 0-100
    trend_score: Optional[int] = None  # 趋势确认分 0-100
    opportunity_score: Optional[int] = None  # KDJ 机会分 0-100
    overheat_score: Optional[int] = None  # 过热风险分 0-100
    risk_pct: Optional[float] = None  # 风险分位（个股自身近1年）
    opp_pct: Optional[float] = None  # 机会分位
    k: Optional[float] = None
    d: Optional[float] = None
    j: Optional[float] = None
    bias20: Optional[float] = None
    dist_high60: Optional[float] = None
    dist_low60: Optional[float] = None
    up_streak: Optional[int] = None
    down_streak: Optional[int] = None


class StockKdjResponse(BaseModel):
    code: str
    latest_date: str
    score: int  # 最新日技术评分
    trend_score: Optional[int] = None
    opportunity_score: Optional[int] = None
    overheat_score: Optional[int] = None
    risk_pct: Optional[float] = None
    opp_pct: Optional[float] = None
    market_state: str  # 偏热/中性/偏冷
    rating: str  # 操作评级
    points: List[StockKdjPoint]
    indicator_signals: Optional[StockIndicatorSignals] = None
    is_intraday: bool = False  # 最新点是否为盘中实时行情临时评分
    as_of: Optional[str] = None  # 临时评分对应的行情快照时间


class StockKdjLatestItem(BaseModel):
    code: str  # A 股 6 位裸代码 / 港股 HK+5 位
    score: Optional[int] = None
    trend_score: Optional[int] = None
    opportunity_score: Optional[int] = None
    overheat_score: Optional[int] = None
    risk_pct: Optional[float] = None
    opp_pct: Optional[float] = None
    rating: Optional[str] = None


class StockKdjLatestResponse(BaseModel):
    latest_date: str
    total: int  # 参与评分个股数
    items: List[StockKdjLatestItem]
    is_intraday: bool = False  # 是否为盘中实时行情临时评分
    as_of: Optional[str] = None  # 临时评分对应的行情快照时间


class StockKdjRecommendItem(BaseModel):
    code: str  # A 股 6 位裸代码 / 港股 HK+5 位
    name: Optional[str] = None
    industry: Optional[str] = None  # 同花顺行业（未映射为 None）
    score: int
    rating: str
    trend_score: Optional[int] = None
    opportunity_score: Optional[int] = None
    overheat_score: Optional[int] = None
    risk_pct: float  # 当日风险值（近一年分位均值）
    opp_pct: float  # 当日机会值
    risk_chg: float  # 风险值环比（当日 - 上一交易日）
    opp_chg: float  # 机会值环比
    # 是否属于最新报告期基金持仓（实时标记，不进快照；False=非基金持仓，前端浅红底提示）
    in_holdings: bool = True
    # 量比：anchor 日成交量 / 此前 5 个交易日均量（实时计算，不进快照；≥1.5 视为放量）
    volume_ratio: Optional[float] = None
    # 回看效果（推荐日 = anchor；今日推荐时均为 None）
    close_rec: Optional[float] = None  # 推荐日收盘
    pct_1d: Optional[float] = None  # 推荐次日涨跌幅 %
    pct_5d: Optional[float] = None  # 推荐后第 5 个交易日涨跌幅 %
    pct_since: Optional[float] = None  # 推荐日 → 最新交易日累计涨跌幅 %


class StockKdjRecommendResponse(BaseModel):
    anchor_date: str  # 推荐基准日（回看时可能与 latest 不同）
    latest_date: str  # 最新交易日（效果统计截至日）
    total: int  # 满足条件的推荐个股数（A 股 + 港股通）
    items: List[StockKdjRecommendItem]
    from_snapshot: bool = False  # True=A 股读取已冻结快照（港股仍按 hk_stock_daily 独立计算）
    rule_version: int = 1  # 1=旧「评分≥70+风险↑机会↓」快照；2=机会/趋势/过热三维规则


class IndexRiskCurvePoint(BaseModel):
    date: str
    risk: Optional[float] = None  # 红线：指数级风控值 0-100（趋势/波动/回撤加权百分位）
    outperform: Optional[float] = None  # 黄线：20 日累计收益跑赢基准指数个股占比 %
    sh_close: Optional[float] = None  # 基准指数收盘
    sh_pct: Optional[float] = None  # 基准指数当日涨跌 %


class IndexRiskCurveResponse(BaseModel):
    latest_date: str  # 指数最新交易日
    stock_n: int  # 最新日参与黄线统计的个股数
    risk_note: str  # 红线口径说明
    out_note: str  # 黄线口径说明
    points: List[IndexRiskCurvePoint]


# ── 申万行业位置象限（sw_daily，滚动分位轨迹） ──────────────────────

class SwQuadrantLatest(BaseModel):
    """行业最新交易日原始指标（列表展示用）。"""
    date: str
    close: Optional[float] = None  # 收盘点位
    pe: Optional[float] = None  # 市盈率
    amount_yi: Optional[float] = None  # 成交额（亿元）
    turnover: Optional[float] = None  # 换手率 %（成交额/流通市值）
    pe_pct: Optional[float] = None  # 市盈率分位
    pe_chg: Optional[float] = None  # 当前 PE 较上月末变化幅度 %（(cur-prev)/prev*100）
    close_chg: Optional[float] = None  # 指数收盘较上月末涨跌幅 %（(cur-prev)/prev*100）
    amt_pct: Optional[float] = None  # 成交额分位
    tr_pct: Optional[float] = None  # 换手率分位
    price_pct: Optional[float] = None  # 价格分位


class SwQuadrantIndustry(BaseModel):
    code: str  # 如 801080.SI
    name: str  # 二级行业名，如 电子Ⅱ/半导体
    parent_name: Optional[str] = None  # 一级父行业名，如 电子
    latest: Optional[SwQuadrantLatest] = None


class SwQuadrantSeries(BaseModel):
    code: str
    # 逐日 [date, pe分位, 成交额分位, 换手率分位, 价格分位]，值 0-100 保留 1 位小数；
    # 预热期（样本不足）对应值为 None
    vals: List[List[Optional[Union[str, float]]]]


class SwQuadrantResponse(BaseModel):
    span: str  # 1m/3m/6m/1y/3y/5y/all
    span_days: int  # 轨迹交易日数
    latest_date: str  # 最新交易日 YYYY-MM-DD
    metric_note: str  # 指标口径说明
    industries: List[SwQuadrantIndustry]
    series: List[SwQuadrantSeries]


class SwMemberStock(BaseModel):
    """申万二级行业成分股（展开行展示）。"""
    code: str  # 如 600171.SH
    name: Optional[str] = None
    close: Optional[float] = None  # 最新收盘
    pct_chg: Optional[float] = None  # 最新交易日涨跌幅 %
    month_end_pct: Optional[float] = None  # 最新收盘较上月末涨跌幅 %
    date: Optional[str] = None  # 行情日期 YYYY-MM-DD


class SwMemberResponse(BaseModel):
    l2_code: str
    industry_name: str
    parent_name: Optional[str] = None
    total: int
    stocks: List[SwMemberStock]


# ── 资金看板（宽基 ETF 分类聚合规模日差值） ──────────────────────

class EtfFlowBoardRow(BaseModel):
    """一个交易日的差值行。"""
    date: str  # YYYY-MM-DD
    total: Optional[float] = None  # 该日宽基合计规模（亿元）
    vals: List[Optional[float]] = []  # 与 cols 一一对应：当日规模−前一日规模（亿元）


class EtfFlowCostItem(BaseModel):
    """宽基分类的区间买入成本（以指数点位计，VWAP 口径）。"""
    cost: Optional[float] = None  # 买入成本（指数点位）= 区间累计净流入 / 累计"指数份额"
    current: Optional[float] = None  # 最新指数收盘价
    pl_pct: Optional[float] = None  # 浮盈 %（现价相对成本）
    inflow: Optional[float] = None  # 区间累计净流入（亿元，含赎回日）
    days: int = 0  # 参与定价的净流入交易日数


class EtfFlowTopItem(BaseModel):
    """成交额前 20 宽基 ETF 的入选明细。"""
    code: str
    name: Optional[str] = None
    category: str
    amount: Optional[float] = None  # 入选日成交额（亿元）


class EtfFlowTopRow(BaseModel):
    """成交额前 20 宽基 ETF 的每日净买入合计。"""
    date: str  # YYYY-MM-DD
    net_buy: Optional[float] = None  # 当日净买入额（亿元）


class EtfFlowTop20(BaseModel):
    """按最新交易日成交额排名前 20 的宽基 ETF 每日净买入序列。"""
    selection_date: str  # YYYY-MM-DD
    items: List[EtfFlowTopItem] = []
    rows: List[EtfFlowTopRow] = []


class EtfFlowIndicatorRow(BaseModel):
    """宽基技术指标行：横轴为宽基分类，value=True 红 / False 绿。"""
    key: str  # macd / obv / kdj / rsi / ma
    label: str  # 纵轴标签
    condition: str = ""  # 判定条件说明
    values: Dict[str, Optional[bool]] = {}  # 分类名 → 是否满足条件（None=无数据）
    details: Dict[str, Optional[str]] = {}  # 分类名 → 指标数值（tooltip）


class EtfFlowIndicators(BaseModel):
    """宽基技术指标表（仅宽基看板返回）。"""
    date: str = ""  # 当前展示的信号日期 YYYY-MM-DD（所选日期对应的交易日）
    latest_date: str = ""  # 最新可查看日期 YYYY-MM-DD（日期选择器上限）
    available_dates: List[str] = []  # 可切换交易日（升序，预热完成后的全部交易日）
    rows: List[EtfFlowIndicatorRow] = []


class EtfFlowBoardResponse(BaseModel):
    cols: List[str]  # 宽基列名
    rows: List[EtfFlowBoardRow]
    note: str
    cost: Optional[Dict[str, EtfFlowCostItem]] = None  # 分类名 → 买入成本（仅宽基）
    sh_close: Optional[Dict[str, float]] = None  # YYYY-MM-DD → 上证指数收盘（仅宽基）
    sh_pct_chg: Optional[Dict[str, float]] = None  # YYYY-MM-DD → 上证指数当日涨跌幅%（仅宽基）
    top20: Optional[EtfFlowTop20] = None  # 成交额前 20 宽基 ETF 每日净买入（仅宽基）
    indicators: Optional[EtfFlowIndicators] = None  # 宽基技术指标信号表（仅宽基）


class EtfFlowRankItem(BaseModel):
    """一个宽基分类在区间内的累计净流入（亿元）。"""
    name: str
    value: Optional[float] = None


class EtfFlowRankResponse(BaseModel):
    period: str  # 5d / 21d / ytd
    end_date: str
    items: List[EtfFlowRankItem]  # 已按 value 降序


class StockPeriodPoint(BaseModel):
    """个股/港股日线点（用于机会风险面板叠加期间涨跌幅）。"""
    date: str  # YYYY-MM-DD
    close: Optional[float] = None  # A 股后复权 close × adj_factor；港股不复权 close
    score: Optional[int] = None  # 当日 v2 技术评分（include_score=true 且历史足够时返回）


class StockPeriodSeriesResponse(BaseModel):
    code: str
    name: Optional[str] = None
    market: str = "A"  # A / HK
    points: List[StockPeriodPoint] = []


class OverlaySymbolItem(BaseModel):
    market: str  # A / HK
    code: str
    name: str


class OverlaySymbolSearchResponse(BaseModel):
    items: List[OverlaySymbolItem] = []


class TopMoverItem(BaseModel):
    """上升段累计涨幅标的（机会风险面板 Top 榜）。"""
    code: str
    name: Optional[str] = None
    pct: float = Field(..., description="上升段累计涨幅 %（全市场上升段，段内首末后复权收盘复利）")
    days: int = Field(0, description="有效覆盖的上升段数")
    segs_total: int = Field(0, description="窗口内上升段总数")


class TopMoversResponse(BaseModel):
    start: str
    end: str
    items: List[TopMoverItem] = []
    hk_items: List[TopMoverItem] = Field(default=[], description="港股通成份上升段累计涨幅排名（hk_stock_daily 收盘，无复权）")


class OpriskRankSegment(BaseModel):
    """个股在单个上升段内的收益（收益阶段详情）。"""
    start: str
    end: str
    pct: float


class OpriskRankItem(BaseModel):
    """机会风险·上升段累计收益排行标的。"""
    code: str
    name: Optional[str] = None
    market: str = Field(..., description="A / HK")
    score: Optional[float] = Field(
        None, description="该股当前技术评分（与个股评分排行同口径；评分为空时缺省）"
    )
    trend_score: Optional[int] = Field(None, description="趋势确认分 0-100")
    opportunity_score: Optional[int] = Field(None, description="KDJ 机会分 0-100")
    overheat_score: Optional[int] = Field(None, description="过热风险分 0-100")
    pct: float = Field(..., description="窗口内各上升段段内首末收盘复利 %")
    days: int = Field(0, description="有效覆盖的上升段数")
    segs_total: int = Field(0, description="窗口内上升段总数")
    win_rate: float = Field(0.0, description="上升段胜率 %（段收益≥0 的有效上升段占比）")
    segments: List[OpriskRankSegment] = Field(default=[], description="各上升段收益明细")


class OpriskRankWindow(BaseModel):
    key: str = Field(..., description="1m / 3m / 1y / 3y / 5y / all")
    label: str
    start: str
    end: str
    items: List[OpriskRankItem] = []
    win_rate_items: List[OpriskRankItem] = Field(
        default=[], description="按上升段胜率排行（A 前10 + 港股通前5，同胜率按累计收益降序）"
    )


class OpriskRankBoard(BaseModel):
    board: str = Field(..., description="all / cyb / star")
    label: str
    windows: List[OpriskRankWindow] = []


class OpriskScoreRankItem(BaseModel):
    """机会风险·个股评分排行标的（来自收益榜 + 胜率榜候选池）。"""
    code: str
    name: Optional[str] = None
    market: str = Field(..., description="A / HK")
    score: float = Field(
        ..., description="技术评分（0-100，80% KDJ机会分 + 20% 趋势确认分 - 10% 过热分）"
    )
    trend_score: Optional[int] = Field(None, description="趋势确认分 0-100")
    opportunity_score: Optional[int] = Field(None, description="KDJ 机会分 0-100")
    overheat_score: Optional[int] = Field(None, description="过热风险分 0-100")
    previous_score: Optional[int] = Field(None, description="上一交易日 v2 技术评分")
    score_change: Optional[int] = Field(None, description="较上一交易日技术评分变化")
    return_rank: bool = Field(False, description="是否出现在收益榜")
    win_rate_rank: bool = Field(False, description="是否出现在胜率榜")


class OpriskRiseRankingsResponse(BaseModel):
    latest_date: str
    limit_a: int = 10
    limit_hk: int = 5
    boards: List[OpriskRankBoard] = []
    causal_boards: List[OpriskRankBoard] = Field(
        default=[],
        description="因果判断口径的上升段排行（与 boards 同结构，起点按滚动一年历史启动点风险/机会中位数门槛，结束沿用旧版综合评分分档分段结束日）",
    )
    snapshot_version: int = Field(1, description="快照结构版本；5 起排行项携带当前技术评分，6 起携带趋势/机会/过热分项，7 起全量评分排行携带上一交易日评分与变化，8 起包含因果判断排行，9 起因果判断排行项携带当前技术评分，10 起包含因果判断口径评分排行，11 起因果判断改用滚动一年历史启动点中位数门槛，12 起因果判断结束点沿用旧版综合评分分档分段结束日，13 起结束判定只按综合评分分档、不要求风险值逐日上升")
    score_ranking: List[OpriskScoreRankItem] = Field(
        default=[], description="评分榜入选：候选池为收益榜 + 胜率榜全部个股，A 股前 5 + 港股前 3（用于评分榜标记）"
    )
    score_ranking_all: List[OpriskScoreRankItem] = Field(
        default=[],
        description="全量个股评分排行：候选池为收益榜 + 胜率榜全部个股，含当前评分、分项、上一交易日评分与变化",
    )
    causal_score_ranking: List[OpriskScoreRankItem] = Field(
        default=[],
        description="因果判断口径评分榜入选：候选池为因果判断收益榜 + 胜率榜全部个股，A 股前 5 + 港股前 3",
    )
    causal_score_ranking_all: List[OpriskScoreRankItem] = Field(
        default=[],
        description="因果判断口径全量个股评分排行：候选池为因果判断收益榜 + 胜率榜全部个股",
    )
    score_date_a: Optional[str] = None
    score_date_hk: Optional[str] = None


class OpriskScorePercentileItem(BaseModel):
    """个股当前评分在外部所选日期区间历史评分中的分位。"""

    code: str
    market: str = Field(..., description="A / HK")
    score_percentile: Optional[float] = Field(
        None, description="所选区间内历史评分的 mid-rank 百分位（0-100），无有效样本时为空"
    )


class OpriskScorePercentilesResponse(BaseModel):
    latest_date: str
    start: str
    end: str
    items: List[OpriskScorePercentileItem] = []


class OpriskStrategySegment(BaseModel):
    """固定筛选策略在单个上升段开始日选出的个股及该段收益。"""

    start: str
    end: str
    code: Optional[str] = None
    name: Optional[str] = None
    market: Optional[str] = Field(None, description="A / HK")
    score: Optional[float] = Field(None, description="上升段开始日技术评分")
    top5_rank: Optional[int] = Field(None, description="当日平均盈利时段占比 TOP5 中的名次")
    avg_profit_ratio: Optional[float] = Field(
        None, description="当日该板块榜单的平均盈利时段占比均值 %"
    )
    stage_return_pct: Optional[float] = Field(
        None, description="选中个股在该上升段内的首末收盘涨跌 %"
    )


class OpriskStrategyYearMetric(BaseModel):
    """策略级近一年业绩，按近一年每个上升段开始日重新选股后逐段复利。"""

    return_pct: Optional[float] = Field(None, description="近一年上升段逐段复利收益 %")
    win_rate: Optional[float] = Field(None, description="盈利上升段数 / 有效上升段数 %")
    product: Optional[float] = Field(None, description="近一年收益 % × 胜率小数")
    segments_count: int = 0
    valid_segments_count: int = 0
    rank: Optional[int] = Field(None, description="四套策略中按收益×胜率降序的名次")
    weight_pct: Optional[float] = Field(
        None,
        description="收益×胜率占四套策略中非负收益策略乘积合计的比重 %；负收益策略记为 0",
    )


class OpriskStrategySummary(BaseModel):
    """一套固定筛选策略的近期选股与近一年策略业绩。"""

    key: str
    board: str = Field(..., description="cyb / star")
    board_label: str
    mode: str = Field(..., description="return / win_rate")
    mode_label: str
    segments: List[OpriskStrategySegment] = []
    year: OpriskStrategyYearMetric


class OpriskStrategySummariesResponse(BaseModel):
    latest_date: str
    window_start: Optional[str] = None
    segment_mode: str = Field(
        "history", description="策略回放使用的上升段口径：history 历史回测 / causal 因果判断"
    )
    snapshot_version: int = Field(
        1,
        description="策略快照结构版本；2 起以非负收益策略乘积合计计算 weight_pct，3 起区分历史/因果口径，4 起因果判断改用滚动一年历史启动点中位数门槛，5 起结束点沿用旧版综合评分分档分段结束日，6 起结束判定只按综合评分分档、不要求风险值逐日上升",
    )
    any_board_rising: bool = Field(
        False,
        description="创业板或科创板当前是否处于风险上升段（决定卡片默认显示口径）",
    )
    rising_boards: List[str] = Field(
        default=[], description="当前处于风险上升段的板块列表：cyb / star"
    )
    strategies: List[OpriskStrategySummary] = []
