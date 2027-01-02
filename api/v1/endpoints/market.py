# -*- coding: utf-8 -*-
"""Market statistics API endpoints."""

from __future__ import annotations

import logging
import math
from datetime import date, timedelta
import threading
from typing import Any, NamedTuple, Optional

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import bindparam, text

from api.v1.schemas.common import ErrorResponse
from api.v1.schemas.market import (
    AIndexBollPickListResponse,
    AIndexConstituentItem,
    AIndexConstituentResponse,
    AIndexKLineItem,
    AIndexKLineResponse,
    AIndexNewHighItem,
    AIndexNewHighListResponse,
    AIndexListResponse,
    EtfBollPickListResponse,
    EtfKLineItem,
    EtfKLineResponse,
    EtfNewHighListResponse,
    GlobalIndexBollPickListResponse,
    GlobalIndexKLineItem,
    GlobalIndexKLineResponse,
    GlobalIndexNewHighListResponse,
    HfqBollPickListResponse,
    HfqKLineItem,
    HfqKLineResponse,
    HfqNewHighListResponse,
    HkGgtComponentListResponse,
    HkGgtMinuteBarListResponse,
    HkGgtPollResponse,
    HkBollPickListResponse,
    HkRecentDeclineEndingResponse,
    HkStockListResponse,
    HkStockKLineResponse,
    HkStockRealtimeResponse,
    VixCurvePoint,
    VixCurveResponse,
    IndexOverlayEvent,
    IndexOverlayPoint,
    IndexOverlayResponse,
    IndexOverlayStats,
    IndexOverlayWindow,
    MvKlinePoint,
    AshareMvKlineResponse,
    MarginMktRatioPoint,
    MarginMktRatioResponse,
    RiskBreadthPoint,
    KdjBreadthPoint,
    KdjBreadthResponse,
    IndustryKdjPoint,
    IndustryKdjResponse,
    IndustryKdjAllResponse,
    StockIndicatorSignal,
    StockIndicatorSignals,
    StockKdjPoint,
    StockKdjResponse,
    StockKdjLatestItem,
    StockKdjLatestResponse,
    StockPeriodPoint,
    StockPeriodSeriesResponse,
    TopMoverItem,
    TopMoversResponse,
    OpriskRankBoard,
    OpriskRankItem,
    OpriskRankSegment,
    OpriskRankWindow,
    OpriskRiseRankingsResponse,
    OpriskScoreRankItem,
    OpriskScorePercentileItem,
    OpriskScorePercentilesResponse,
    OpriskStrategySegment,
    OpriskStrategySummariesResponse,
    OpriskStrategySummary,
    OpriskStrategyYearMetric,
    OverlaySymbolItem,
    OverlaySymbolSearchResponse,
    StockKdjRecommendItem,
    StockKdjRecommendResponse,
    RiskBreadthResponse,
    IndexRiskCurvePoint,
    IndexRiskCurveResponse,
    SwMemberResponse,
    SwMemberStock,
    EtfFlowBoardResponse,
    EtfFlowCostItem,
    EtfFlowIndicators,
    EtfFlowRankItem,
    EtfFlowRankResponse,
    EtfFlowBoardRow,
    EtfFlowTop20,
    EtfFlowTopItem,
    EtfFlowTopRow,
    SwQuadrantIndustry,
    SwQuadrantLatest,
    SwQuadrantResponse,
    SwQuadrantSeries,
    IndexPeBasicItem,
    IndexPeBasicResponse,
    IndexPeSeriesItem,
    IndexPeDjItem,
    IndexPeDjResponse,
)
from src.services.hk_ggt_monitor_service import HkGgtMonitorService
from src.services.hk_stock_service import HkStockService

# 港股服务共享单例：HkStockService / HkGgtMonitorService 的接口缓存都是实例属性，
# 之前端点每次请求都新建实例导致缓存从不命中，每次打开页面都是全量冷查询
# （boll-picks 冷查 10s+），多请求并发时偶发 30s 前端超时。
_HK_STOCK_SERVICE: Optional[HkStockService] = None
_HK_GGT_SERVICE: Optional[HkGgtMonitorService] = None
_HK_SERVICE_LOCK = threading.Lock()


def _is_real_instance(obj: Any, cls: Any) -> bool:
    """判断缓存的单例是否仍由当前（未被 mock 替换的）类创建。

    测试会把类 patch 成 MagicMock，此时 isinstance 会抛 TypeError，
    视为"类已更换"触发重建。
    """
    try:
        return isinstance(obj, cls)
    except TypeError:
        return False


def _get_hk_stock_service() -> HkStockService:
    global _HK_STOCK_SERVICE
    if _HK_STOCK_SERVICE is None or not _is_real_instance(_HK_STOCK_SERVICE, HkStockService):
        with _HK_SERVICE_LOCK:
            if _HK_STOCK_SERVICE is None or not _is_real_instance(_HK_STOCK_SERVICE, HkStockService):
                _HK_STOCK_SERVICE = HkStockService()
    return _HK_STOCK_SERVICE


def _get_hk_ggt_service() -> HkGgtMonitorService:
    global _HK_GGT_SERVICE
    if _HK_GGT_SERVICE is None or not _is_real_instance(_HK_GGT_SERVICE, HkGgtMonitorService):
        with _HK_SERVICE_LOCK:
            if _HK_GGT_SERVICE is None or not _is_real_instance(_HK_GGT_SERVICE, HkGgtMonitorService):
                _HK_GGT_SERVICE = HkGgtMonitorService()
    return _HK_GGT_SERVICE
from src.services.hfq_new_high_service import (
    DEFAULT_LOOKBACK_DAYS,
    DEFAULT_MAX_DRAWDOWN_FROM_HIGH_PCT,
    DEFAULT_NEAR_PCT,
    DEFAULT_START_DATE,
    HfqNewHighService,
)
from src.services.etf_new_high_service import EtfNewHighService
from src.services.global_index_new_high_service import GlobalIndexNewHighService
from src.services.a_index_new_high_service import AIndexNewHighService, compute_latest_boll, _band_distance_pct

logger = logging.getLogger(__name__)

router = APIRouter()


@router.get(
    "/hfq-new-highs",
    response_model=HfqNewHighListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="后复权收盘创新高列表",
    description="扫描全 A 股自 start_date 以来后复权收盘价创新高记录，按最近创新高日降序",
)
def list_hfq_new_highs(
    start_date: str = Query(DEFAULT_START_DATE, description="统计起始日 YYYYMMDD"),
    as_of_date: Optional[str] = Query(None, description="截止日 YYYYMMDD，默认今日"),
    refresh: bool = Query(False, description="强制刷新缓存"),
) -> HfqNewHighListResponse:
    try:
        result = HfqNewHighService().scan_new_highs(
            start_date=start_date,
            as_of_date=as_of_date,
            refresh=refresh,
        )
        return HfqNewHighListResponse(**result)
    except Exception as exc:
        logger.error("hfq-new-highs failed: %s", exc, exc_info=True)
        raise HTTPException(
            status_code=500,
            detail={"error": "internal_error", "message": f"扫描失败: {exc}"},
        ) from exc


@router.get(
    "/hfq-new-highs/boll-picks",
    response_model=HfqBollPickListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="BOLL 中轨/下轨附近且近月创新高推荐",
    description="筛选近 lookback_days 内创新高、后复权现价靠近 BOLL(20,2) 中轨或下轨的个股",
)
def list_hfq_boll_picks(
    start_date: str = Query(DEFAULT_START_DATE, description="统计起始日 YYYYMMDD"),
    as_of_date: Optional[str] = Query(None, description="截止日 YYYYMMDD，默认今日"),
    refresh: bool = Query(False, description="强制刷新缓存"),
    near_pct: float = Query(DEFAULT_NEAR_PCT, ge=0.5, le=20.0, description="靠近轨道阈值（%）"),
    lookback_days: int = Query(DEFAULT_LOOKBACK_DAYS, ge=7, le=90, description="最近创新高回溯自然日"),
    max_drawdown_from_high_pct: float = Query(
        DEFAULT_MAX_DRAWDOWN_FROM_HIGH_PCT,
        ge=1.0,
        le=50.0,
        description="距最近新高最大回撤（%），超出则排除",
    ),
) -> HfqBollPickListResponse:
    try:
        result = HfqNewHighService().scan_boll_near_picks(
            start_date=start_date,
            as_of_date=as_of_date,
            refresh=refresh,
            near_pct=near_pct,
            lookback_days=lookback_days,
            max_drawdown_from_high_pct=max_drawdown_from_high_pct,
        )
        return HfqBollPickListResponse(**result)
    except Exception as exc:
        logger.error("hfq-new-highs boll-picks failed: %s", exc, exc_info=True)
        raise HTTPException(
            status_code=500,
            detail={"error": "internal_error", "message": f"扫描失败: {exc}"},
        ) from exc


@router.get(
    "/hfq-new-highs/{stock_code}/klines",
    response_model=HfqKLineResponse,
    responses={500: {"model": ErrorResponse}},
    summary="单股后复权 K 线",
)
def get_hfq_new_high_klines(
    stock_code: str,
    start_date: str = Query(DEFAULT_START_DATE, description="起始日 YYYYMMDD"),
    end_date: Optional[str] = Query(None, description="截止日 YYYYMMDD"),
) -> HfqKLineResponse:
    try:
        service = HfqNewHighService()
        rows = service.get_hfq_klines(stock_code, start_date=start_date, end_date=end_date)
        end = end_date or date.today().strftime("%Y%m%d")
        data = [HfqKLineItem(**row) for row in rows]
        bare = str(stock_code).split(".")[0].strip().zfill(6)
        return HfqKLineResponse(
            stock_code=bare,
            start_date=start_date,
            end_date=end,
            data=data,
        )
    except Exception as exc:
        logger.error("hfq klines failed for %s: %s", stock_code, exc, exc_info=True)
        raise HTTPException(
            status_code=500,
            detail={"error": "internal_error", "message": f"获取 K 线失败: {exc}"},
        ) from exc


def _enrich_etf_categories(items: list) -> list:
    """给 ETF 新高 / BOLL 推荐条目补充分类（宽基/行业主题/跨境/商品/债券/货币）。

    复用公募页两融的 _classify_etf（Tushare fund_basic 名称模式匹配，进程内缓存
    24h）；分类失败置 None，不影响列表本身。
    """
    try:
        from api.v1.endpoints.public_fund import _classify_etf, _etf_names
        names = _etf_names()
    except Exception as exc:
        logger.warning("ETF 分类获取失败（跳过 category）: %s", exc)
        return items
    for it in items:
        code = str(it.get("stock_code") or it.get("ts_code") or "").strip()
        try:
            it["category"] = _classify_etf(names.get(code))
        except Exception:
            it["category"] = None
    return items


@router.get(
    "/etf-new-highs",
    response_model=EtfNewHighListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="ETF 收盘价新高列表",
    description="扫描全 ETF 自 start_date 以来收盘价创新高记录，按最近创新高日降序",
)
def list_etf_new_highs(
    start_date: str = Query(DEFAULT_START_DATE, description="统计起始日 YYYYMMDD"),
    as_of_date: Optional[str] = Query(None, description="截止日 YYYYMMDD，默认今日"),
    refresh: bool = Query(False, description="强制刷新缓存"),
) -> EtfNewHighListResponse:
    try:
        result = EtfNewHighService().scan_new_highs(
            start_date=start_date,
            as_of_date=as_of_date,
            refresh=refresh,
        )
        result["items"] = _enrich_etf_categories(result.get("items") or [])
        return EtfNewHighListResponse(**result)
    except Exception as exc:
        logger.error("etf-new-highs failed: %s", exc, exc_info=True)
        raise HTTPException(
            status_code=500,
            detail={"error": "internal_error", "message": f"扫描失败: {exc}"},
        ) from exc


@router.get(
    "/etf-new-highs/boll-picks",
    response_model=EtfBollPickListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="ETF BOLL 中轨/下轨附近且近月创新高推荐",
    description="筛选近 lookback_days 内创新高、收盘价靠近 BOLL(20,2) 中轨或下轨的 ETF",
)
def list_etf_boll_picks(
    start_date: str = Query(DEFAULT_START_DATE, description="统计起始日 YYYYMMDD"),
    as_of_date: Optional[str] = Query(None, description="截止日 YYYYMMDD，默认今日"),
    refresh: bool = Query(False, description="强制刷新缓存"),
    near_pct: float = Query(DEFAULT_NEAR_PCT, ge=0.5, le=20.0, description="靠近轨道阈值（%）"),
    lookback_days: int = Query(DEFAULT_LOOKBACK_DAYS, ge=7, le=90, description="最近创新高回溯自然日"),
    max_drawdown_from_high_pct: float = Query(
        30.0,
        ge=1.0,
        le=50.0,
        description="距最近新高最大回撤（%），超出则排除",
    ),
) -> EtfBollPickListResponse:
    try:
        result = EtfNewHighService().scan_boll_near_picks(
            start_date=start_date,
            as_of_date=as_of_date,
            refresh=refresh,
            near_pct=near_pct,
            lookback_days=lookback_days,
            max_drawdown_from_high_pct=max_drawdown_from_high_pct,
        )
        result["items"] = _enrich_etf_categories(result.get("items") or [])
        return EtfBollPickListResponse(**result)
    except Exception as exc:
        logger.error("etf-new-highs boll-picks failed: %s", exc, exc_info=True)
        raise HTTPException(
            status_code=500,
            detail={"error": "internal_error", "message": f"扫描失败: {exc}"},
        ) from exc


@router.get(
    "/etf-new-highs/{stock_code}/klines",
    response_model=EtfKLineResponse,
    responses={500: {"model": ErrorResponse}},
    summary="单只 ETF 日 K 线",
)
def get_etf_new_high_klines(
    stock_code: str,
    start_date: str = Query(DEFAULT_START_DATE, description="起始日 YYYYMMDD"),
    end_date: Optional[str] = Query(None, description="截止日 YYYYMMDD"),
) -> EtfKLineResponse:
    try:
        service = EtfNewHighService()
        rows = service.get_klines(stock_code, start_date=start_date, end_date=end_date)
        end = end_date or date.today().strftime("%Y%m%d")
        data = [EtfKLineItem(**row) for row in rows]
        bare = str(stock_code).split(".")[0].strip().zfill(6)
        return EtfKLineResponse(
            stock_code=bare,
            start_date=start_date,
            end_date=end,
            data=data,
        )
    except Exception as exc:
        logger.error("etf klines failed for %s: %s", stock_code, exc, exc_info=True)
        raise HTTPException(
            status_code=500,
            detail={"error": "internal_error", "message": f"获取 K 线失败: {exc}"},
        ) from exc


@router.get(
    "/global-index-new-highs",
    response_model=GlobalIndexNewHighListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="全球主要指数新高列表",
    description="扫描全球主要指数自 start_date 以来收盘价创新高记录",
)
def list_global_index_new_highs(
    start_date: str = Query(DEFAULT_START_DATE, description="统计起始日 YYYYMMDD"),
    as_of_date: Optional[str] = Query(None, description="截止日 YYYYMMDD，默认今日"),
    refresh: bool = Query(False, description="强制刷新缓存"),
) -> GlobalIndexNewHighListResponse:
    try:
        result = GlobalIndexNewHighService().scan_new_highs(
            start_date=start_date,
            as_of_date=as_of_date,
            refresh=refresh,
        )
        return GlobalIndexNewHighListResponse(**result)
    except Exception as exc:
        logger.error("global-index-new-highs failed: %s", exc, exc_info=True)
        raise HTTPException(
            status_code=500,
            detail={"error": "internal_error", "message": f"扫描失败: {exc}"},
        ) from exc


@router.get(
    "/global-index-new-highs/{ts_code}/klines",
    response_model=GlobalIndexKLineResponse,
    responses={500: {"model": ErrorResponse}},
    summary="单只全球指数日 K 线",
)
def get_global_index_klines(
    ts_code: str,
    start_date: str = Query(DEFAULT_START_DATE, description="起始日 YYYYMMDD"),
    end_date: Optional[str] = Query(None, description="截止日 YYYYMMDD"),
) -> GlobalIndexKLineResponse:
    try:
        service = GlobalIndexNewHighService()
        rows = service.get_klines(ts_code, start_date=start_date, end_date=end_date)
        end = end_date or date.today().strftime("%Y%m%d")
        data = [GlobalIndexKLineItem(**row) for row in rows]
        return GlobalIndexKLineResponse(
            ts_code=ts_code,
            start_date=start_date,
            end_date=end,
            data=data,
        )
    except Exception as exc:
        logger.error("global index klines failed for %s: %s", ts_code, exc, exc_info=True)
        raise HTTPException(
            status_code=500,
            detail={"error": "internal_error", "message": f"获取 K 线失败: {exc}"},
        ) from exc


@router.get(
    "/global-index-new-highs/boll-picks",
    response_model=GlobalIndexBollPickListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="全球主要指数 BOLL 推荐",
)
def list_global_index_boll_picks(
    start_date: str = Query(DEFAULT_START_DATE, description="统计起始日 YYYYMMDD"),
    as_of_date: Optional[str] = Query(None, description="截止日 YYYYMMDD，默认今日"),
    refresh: bool = Query(False, description="强制刷新缓存"),
    near_pct: float = Query(DEFAULT_NEAR_PCT, ge=0.5, le=20.0),
    lookback_days: int = Query(DEFAULT_LOOKBACK_DAYS, ge=7, le=90),
    max_drawdown_from_high_pct: float = Query(30.0, ge=1.0, le=50.0),
) -> GlobalIndexBollPickListResponse:
    try:
        result = GlobalIndexNewHighService().scan_boll_near_picks(
            start_date=start_date, as_of_date=as_of_date, refresh=refresh,
            near_pct=near_pct, lookback_days=lookback_days,
            max_drawdown_from_high_pct=max_drawdown_from_high_pct,
        )
        return GlobalIndexBollPickListResponse(**result)
    except Exception as exc:
        logger.error("global-index-new-highs boll-picks failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": f"扫描失败: {exc}"}) from exc


@router.get(
    "/a-index-list",
    response_model=AIndexListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="A 股指数列表",
)
def list_a_indices() -> AIndexListResponse:
    try:
        items = AIndexNewHighService().list_indices()
        return AIndexListResponse(total=len(items), items=items)
    except Exception as exc:
        logger.error("a-index-list failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


@router.get(
    "/a-index-new-highs",
    response_model=AIndexNewHighListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="A 股指数新高列表（日线/周线）",
)
def list_a_index_new_highs(
    start_date: str = Query(DEFAULT_START_DATE, description="统计起始日 YYYYMMDD"),
    as_of_date: Optional[str] = Query(None, description="截止日 YYYYMMDD，默认今日"),
    refresh: bool = Query(False, description="强制刷新缓存"),
    freq: str = Query("daily", description="频率: daily 或 weekly"),
) -> AIndexNewHighListResponse:
    try:
        result = AIndexNewHighService().scan_new_highs(
            start_date=start_date, as_of_date=as_of_date, refresh=refresh, freq=freq,
        )
        return AIndexNewHighListResponse(**result)
    except Exception as exc:
        logger.error("a-index-new-highs failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": f"扫描失败: {exc}"}) from exc


@router.get(
    "/a-index-new-highs/boll-picks",
    response_model=AIndexBollPickListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="A 股指数 BOLL 推荐（日线/周线）",
)
def list_a_index_boll_picks(
    start_date: str = Query(DEFAULT_START_DATE, description="统计起始日 YYYYMMDD"),
    as_of_date: Optional[str] = Query(None, description="截止日 YYYYMMDD，默认今日"),
    refresh: bool = Query(False, description="强制刷新缓存"),
    near_pct: float = Query(DEFAULT_NEAR_PCT, ge=0.5, le=20.0),
    lookback_days: int = Query(DEFAULT_LOOKBACK_DAYS, ge=7, le=90),
    max_drawdown_from_high_pct: float = Query(30.0, ge=1.0, le=50.0),
    freq: str = Query("daily", description="频率: daily 或 weekly"),
) -> AIndexBollPickListResponse:
    try:
        result = AIndexNewHighService().scan_boll_near_picks(
            start_date=start_date, as_of_date=as_of_date, refresh=refresh,
            near_pct=near_pct, lookback_days=lookback_days,
            max_drawdown_from_high_pct=max_drawdown_from_high_pct, freq=freq,
        )
        return AIndexBollPickListResponse(**result)
    except Exception as exc:
        logger.error("a-index-new-highs boll-picks failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": f"扫描失败: {exc}"}) from exc


@router.get(
    "/a-index-new-highs/{ts_code}/klines",
    response_model=AIndexKLineResponse,
    responses={500: {"model": ErrorResponse}},
    summary="A 股指数日/周 K 线",
)
def get_a_index_klines(
    ts_code: str,
    start_date: str = Query(DEFAULT_START_DATE, description="起始日 YYYYMMDD"),
    end_date: Optional[str] = Query(None, description="截止日 YYYYMMDD"),
    freq: str = Query("daily", description="频率: daily 或 weekly"),
) -> AIndexKLineResponse:
    try:
        service = AIndexNewHighService()
        rows = service.get_klines(ts_code, start_date=start_date, end_date=end_date, freq=freq)
        end = end_date or date.today().strftime("%Y%m%d")
        data = [AIndexKLineItem(**row) for row in rows]
        return AIndexKLineResponse(ts_code=ts_code, start_date=start_date, end_date=end, data=data, freq=freq)
    except Exception as exc:
        logger.error("a-index klines failed for %s: %s", ts_code, exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": f"获取 K 线失败: {exc}"}) from exc


@router.get(
    "/a-index-constituents/{index_code}",
    response_model=AIndexConstituentResponse,
    responses={500: {"model": ErrorResponse}},
    summary="A 股指数成分股列表",
)
def list_a_index_constituents(
    index_code: str,
) -> AIndexConstituentResponse:
    try:
        items = AIndexNewHighService().list_constituents(index_code)
        return AIndexConstituentResponse(index_code=index_code, total=len(items), items=items)
    except Exception as exc:
        logger.error("a-index-constituents failed for %s: %s", index_code, exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


@router.post(
    "/a-index-clear-disallowed",
    response_model=dict,
    responses={500: {"model": ErrorResponse}},
    summary="清除非宽基/申万一级行业的存量 A 股指数数据",
)
def clear_disallowed_index_data() -> dict:
    try:
        result = AIndexNewHighService().clear_non_allowed_data()
        return {"deleted": result, "message": "已清除非宽基/申万一级行业指数数据"}
    except Exception as exc:
        logger.error("a-index-clear-disallowed failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


@router.get(
    "/hk-ggt/components",
    response_model=HkGgtComponentListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="港股通成份股快照",
)
def list_hk_ggt_components(
    trade_date: Optional[str] = Query(None, description="交易日 YYYYMMDD，默认最新"),
    refresh: bool = Query(False, description="强制刷新 AkShare 成份"),
) -> HkGgtComponentListResponse:
    try:
        result = _get_hk_ggt_service().list_components(trade_date, refresh=refresh)
        return HkGgtComponentListResponse(**result)
    except Exception as exc:
        logger.error("hk-ggt/components failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc



@router.get(
    "/hk-stocks",
    response_model=HkStockListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="港股通成份股列表（含最新价）",
)
def list_hk_stocks(
    refresh: bool = Query(False, description="强制刷新港股通成份快照后再返回列表"),
) -> HkStockListResponse:
    try:
        result = _get_hk_stock_service().list_components(refresh=refresh)
        return HkStockListResponse(**result)
    except Exception as exc:
        logger.error("hk-stocks failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


@router.get(
    "/hk-stocks/realtime",
    response_model=HkStockRealtimeResponse,
    responses={500: {"model": ErrorResponse}},
    summary="港股通最新分钟价、日内连续最大回撤与分钟涨幅榜",
)
def get_hk_stock_realtime() -> HkStockRealtimeResponse:
    try:
        result = _get_hk_ggt_service().get_realtime_snapshot()
        return HkStockRealtimeResponse(**result)
    except Exception as exc:
        logger.error("hk-stocks realtime failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


@router.get(
    "/hk-stocks/{hk_code}/klines",
    response_model=HkStockKLineResponse,
    responses={500: {"model": ErrorResponse}},
    summary="港股通个股日 K 线（BOLL 叠加）",
)
def get_hk_stock_klines(
    hk_code: str,
    start_date: Optional[str] = Query(None, description="起始日 YYYYMMDD"),
    end_date: Optional[str] = Query(None, description="截止日 YYYYMMDD"),
) -> HkStockKLineResponse:
    try:
        result = _get_hk_stock_service().get_klines(hk_code, start_date=start_date, end_date=end_date)
        return HkStockKLineResponse(**result)
    except Exception as exc:
        logger.error("hk-stocks klines failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


@router.get(
    "/hk-stocks/boll-picks",
    response_model=HkBollPickListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="港股通 BOLL 推荐（上轨/中轨/下轨附近 ±1.5%）",
)
def list_hk_boll_picks(
    near_pct: float = Query(1.5, description="距轨道阈值（%）"),
) -> HkBollPickListResponse:
    try:
        result = _get_hk_stock_service().scan_boll_picks(near_pct=near_pct)
        return HkBollPickListResponse(**result)
    except Exception as exc:
        logger.error("hk-stocks boll-picks failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


@router.get(
    "/hk-stocks/recent-decline-endings",
    response_model=HkRecentDeclineEndingResponse,
    responses={500: {"model": ErrorResponse}},
    summary="港股通近 N 个交易日刚结束连续下跌且连收两根阳线个股统计（止跌统计）",
)
def list_hk_recent_decline_endings(
    days: int = Query(3, ge=2, le=10, description="统计窗口（交易日数），默认 3"),
) -> HkRecentDeclineEndingResponse:
    try:
        result = _get_hk_stock_service().scan_recent_decline_endings(days=days)
        return HkRecentDeclineEndingResponse(**result)
    except Exception as exc:
        logger.error("hk-stocks recent-decline-endings failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


@router.get(
    "/hk-ggt/{hk_code}/minutes",
    response_model=HkGgtMinuteBarListResponse,
    responses={500: {"model": ErrorResponse}},
    summary="港股通个股分钟行情",
)
def get_hk_ggt_minutes(
    hk_code: str,
    trade_date: Optional[str] = Query(None, description="交易日 YYYYMMDD，默认今日"),
) -> HkGgtMinuteBarListResponse:
    try:
        result = _get_hk_ggt_service().get_minute_bars(hk_code, trade_date)
        return HkGgtMinuteBarListResponse(**result)
    except Exception as exc:
        logger.error("hk-ggt minutes failed for %s: %s", hk_code, exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


@router.post(
    "/hk-ggt/poll",
    response_model=HkGgtPollResponse,
    responses={500: {"model": ErrorResponse}},
    summary="手动触发一轮腾讯港股实时行情轮询落库",
)
def poll_hk_ggt_rt() -> HkGgtPollResponse:
    try:
        result = _get_hk_ggt_service().poll_rt_once()
        return HkGgtPollResponse(**result)
    except Exception as exc:
        logger.error("hk-ggt poll failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc


# ── 美股 VIX 恐慌指数曲线（Tushare vix_index） ─────────────────────

_VIX_CACHE: dict = {}
_VIX_CACHE_TTL = 600  # 秒


def _vix_fetch_tushare(api: Any, start: str, end: str) -> list[dict]:
    """从 Tushare vix_index 拉取 [start, end]（YYYYMMDD），返回 [{'trade_date','close','pct_change'}]。"""
    frames = []
    offset = 0
    while True:
        df = api.vix_index(start_date=start, end_date=end, offset=offset)
        if df is None or df.empty:
            break
        frames.append(df)
        if len(df) < 300:  # 单次返回上限 300 行
            break
        offset += 300

    out: list[dict] = []
    for df in frames:
        for _, row in df.iterrows():
            raw = str(row.get("trade_date", ""))
            if len(raw) != 8:
                continue
            close = row.get("close")
            if close is None or close != close:  # NaN 过滤
                continue
            pct = row.get("pct_change")
            out.append({
                "trade_date": raw,
                "close": float(close),
                "pct_change": (float(pct) if pct is not None and pct == pct else None),
            })
    return out


@router.get(
    "/vix-curve",
    response_model=VixCurveResponse,
    responses={500: {"model": ErrorResponse}},
    summary="美股 VIX 恐慌指数日收盘曲线",
)
def get_vix_curve(
    start_date: str = Query(..., description="起始日期 YYYY-MM-DD"),
    end_date: str = Query(..., description="结束日期 YYYY-MM-DD"),
) -> VixCurveResponse:
    """按日期区间返回 VIX 日收盘序列（升序），供恐慌曲线展示。

    持久化：us_vix_daily 表（首次按区间回补，之后只增量抓缺口）。
    美股隔夜数据由 Tushare 次日发布，尾部暂缺时短缓存 30s 自动重试。
    """
    import time as _time
    from datetime import date as _date, timedelta as _timedelta

    from src.storage import DatabaseManager, UsVixDaily

    start = start_date.replace("-", "")
    end = end_date.replace("-", "")
    cache_key = (start, end)
    cached = _VIX_CACHE.get(cache_key)
    if cached is not None and _time.time() - cached[0] < cached[1]:
        return cached[2]

    db = DatabaseManager()
    with db.get_session() as session:
        rows = (
            session.query(UsVixDaily)
            .filter(UsVixDaily.trade_date >= start, UsVixDaily.trade_date <= end)
            .order_by(UsVixDaily.trade_date)
            .all()
        )
        min_stored = rows[0].trade_date if rows else None
        max_stored = rows[-1].trade_date if rows else None

        # 数据库未覆盖请求区间 → 从 Tushare 增量回补缺口（头/尾）
        from data_provider.tushare_fetcher import TushareFetcher

        api = TushareFetcher.get_instance()._api
        gaps: list[tuple[str, str]] = []
        if api is not None:
            if min_stored is None or min_stored > start:
                gap_end = end if max_stored is None else min(end, max_stored)
                if gap_end >= start:
                    gaps.append((start, gap_end))
            if max_stored is not None and max_stored < end:
                gaps.append((max_stored, end))
        fetched_new = False
        for g_start, g_end in gaps:
            try:
                fetched = _vix_fetch_tushare(api, g_start, g_end)
            except Exception as exc:
                logger.error("vix_index fetch failed [%s, %s]: %s", g_start, g_end, exc)
                raise HTTPException(
                    status_code=500, detail={"error": "internal_error", "message": str(exc)}
                ) from exc
            existing = {r.trade_date for r in rows}
            for item in fetched:
                if item["trade_date"] in existing:
                    continue
                session.add(UsVixDaily(**item))
                fetched_new = True
        if fetched_new:
            session.commit()
            rows = (
                session.query(UsVixDaily)
                .filter(UsVixDaily.trade_date >= start, UsVixDaily.trade_date <= end)
                .order_by(UsVixDaily.trade_date)
                .all()
            )

        points = [
            VixCurvePoint(
                date=f"{r.trade_date[:4]}-{r.trade_date[4:6]}-{r.trade_date[6:]}",
                close=float(r.close),
                pct_change=(float(r.pct_change) if r.pct_change is not None else None),
            )
            for r in rows
        ]

    resp = VixCurveResponse(start_date=start_date, end_date=end_date, total=len(points), points=points)
    # 尾部缺失（Tushare 发布延迟，美股隔夜数据次日才更新）时只短缓存 30s，避免 10 分钟内反复返回旧尾部
    end_is_recent = end >= (_date.today() - _timedelta(days=7)).strftime("%Y%m%d")
    tail_missing = bool(points) and points[-1].date.replace("-", "") < end
    ttl = 30 if (tail_missing and end_is_recent) else _VIX_CACHE_TTL
    _VIX_CACHE.clear()
    _VIX_CACHE[cache_key] = (_time.time(), ttl, resp)
    return resp


# ── 上证指数历史行情叠加（5·19 vs 9·24；AkShare 新浪接口直取全历史，无需回补） ──

_INDEX_OVERLAY_CACHE: dict = {}
_INDEX_OVERLAY_CACHE_TTL = 600  # 秒
_OVERLAY_FETCH_LOCK = threading.Lock()


def _overlay_fetch_sina() -> list[tuple[str, float]]:
    """AkShare 新浪接口一次性拉取上证指数全历史日线（1990 至今），返回升序 [(YYYYMMDD, close)]。"""
    import os as _os

    import akshare as ak

    # 新浪接口对代理环境敏感：调用期间临时摘掉代理环境变量，结束后恢复
    proxy_keys = ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY")
    saved = {k: _os.environ.pop(k) for k in proxy_keys if k in _os.environ}
    try:
        df = ak.stock_zh_index_daily(symbol="sh000001")
    finally:
        _os.environ.update(saved)

    if df is None or df.empty:
        raise RuntimeError("新浪接口未返回上证指数数据")
    series: list[tuple[str, float]] = []
    for _, row in df.iterrows():
        raw = str(row["date"])
        close = row["close"]
        if close is None or close != close:  # NaN 过滤
            continue
        series.append((raw.replace("-", ""), float(close)))
    series.sort(key=lambda x: x[0])
    return series


def _overlay_build_windows(rows: list[tuple[str, float]]) -> dict:
    """移植 scripts/build_519_924_overlay.py 的窗口/事件/统计逻辑（纯内存计算）。"""
    dates = [d for d, _ in rows]
    closes = [c for _, c in rows]

    def find_idx(target: str) -> int:
        target = target.replace("-", "")  # 兼容传入 YYYY-MM-DD
        if target in dates:
            return dates.index(target)
        for i, d in enumerate(dates):
            if d >= target:
                return i
        raise ValueError(f"日期 {target} 超出数据范围")

    def _dash(d: str) -> str:
        return f"{d[:4]}-{d[4:6]}-{d[6:]}"

    def build_window(event_idx: int, before: int, after: Optional[int]) -> list[dict]:
        lo = event_idx - before
        hi = len(rows) - 1 if after is None else min(event_idx + after, len(rows) - 1)
        base = closes[lo]
        return [
            {
                "t": i - event_idx,  # 以启动日为 T0，向前为负（-150 起）
                "date": _dash(dates[i]),
                "close": round(closes[i], 2),
                "pct": round((closes[i] / base - 1) * 100, 2),
            }
            for i in range(lo, hi + 1)
        ]

    def peak_in(win: list[dict], d1: str, d2: str) -> dict:
        sub = [p for p in win if d1 <= p["date"] <= d2]
        return max(sub, key=lambda p: p["close"])

    def point_by_date(win: list[dict], d: str) -> Optional[dict]:
        return next((p for p in win if p["date"] == d), None)

    def make_events(win: list[dict], specs: list[tuple[str, str]]) -> list[dict]:
        out = []
        for name, d in specs:
            p = point_by_date(win, d)
            if p:
                out.append({"name": name, "date": p["date"], "t": p["t"], "close": p["close"]})
        return out

    win519 = build_window(find_idx("1999-05-19"), 150, 1500)
    win924 = build_window(find_idx("2024-09-24"), 150, None)

    ev519_specs = [
        ("人民日报社论", "1999-06-15"),
        ("第一波高点", peak_in(win519, "1999-06-01", "1999-07-31")["date"]),
        ("2245 大顶", peak_in(win519, "2000-06-01", "2001-12-31")["date"]),
    ]
    ev924_specs = [
        ("9·26 政治局定调", "2024-09-26"),
        ("第一波高点", peak_in(win924, "2024-09-24", "2024-11-01")["date"]),
        ("区间最高", peak_in(win924, "2025-01-01", win924[-1]["date"])["date"]),
    ]

    start519 = point_by_date(win519, "1999-05-19")
    start924 = point_by_date(win924, "2024-09-24")
    if start519 is None or start924 is None:
        raise ValueError("窗口内缺少启动日数据")

    return {
        "windows": [
            {
                "key": "519",
                "name": "5·19 行情（1999-05-19，T+1500 交易日）",
                "color": "#f59e0b",
                "event_date": "1999-05-19",
                "points": win519,
                "events": make_events(win519, ev519_specs),
            },
            {
                "key": "924",
                "name": "9·24 行情（2024-09-24 启动）",
                "color": "#38bdf8",
                "event_date": "2024-09-24",
                "points": win924,
                "events": make_events(win924, ev924_specs),
            },
        ],
        "stats": {
            "win519_days": len(win519),
            "win924_days": len(win924),
            "start519": start519["close"],
            "start924": start924["close"],
            "peak519": max(win519, key=lambda p: p["close"]),
            "peak924": max(win924, key=lambda p: p["close"]),
            "last924": win924[-1],
        },
    }


@router.get(
    "/index-overlay",
    response_model=IndexOverlayResponse,
    responses={500: {"model": ErrorResponse}},
    summary="上证指数历史行情叠加（5·19 vs 9·24）",
)
def get_index_overlay() -> IndexOverlayResponse:
    """返回按启动日对齐的两段行情窗口（各含前 150 个交易日）。

    5·19 窗口至 T+1500；9·24 窗口至最新交易日。数据源：AkShare 新浪接口
    一次性返回全历史（含 5·19），进程内缓存；当天尾盘数据未出时短缓存 30s
    自动重试，曲线随交易日自动延伸。9·24 启动后的横向拉伸由前端渲染时应用。
    """
    import time as _time
    from datetime import date as _date

    cache_key = "index-overlay"
    cached = _INDEX_OVERLAY_CACHE.get(cache_key)
    if cached is not None and _time.time() - cached[0] < cached[1]:
        return cached[2]

    today = _date.today().strftime("%Y%m%d")
    with _OVERLAY_FETCH_LOCK:
        # 双检缓存：等锁期间其他请求可能已完成拉取
        cached = _INDEX_OVERLAY_CACHE.get(cache_key)
        if cached is not None and _time.time() - cached[0] < cached[1]:
            return cached[2]
        try:
            series = _overlay_fetch_sina()
        except Exception as exc:
            logger.error("sina index fetch failed: %s", exc, exc_info=True)
            raise HTTPException(
                status_code=500, detail={"error": "internal_error", "message": f"获取上证指数数据失败: {exc}"}
            ) from exc

    if len(series) < 200:
        raise HTTPException(
            status_code=500,
            detail={"error": "internal_error", "message": "上证指数日线数据不足"},
        )

    try:
        built = _overlay_build_windows(series)
    except ValueError as exc:
        raise HTTPException(
            status_code=500, detail={"error": "internal_error", "message": str(exc)}
        ) from exc

    resp = IndexOverlayResponse(
        as_of=f"{series[-1][0][:4]}-{series[-1][0][4:6]}-{series[-1][0][6:]}",
        total_days=len(series),
        windows=[IndexOverlayWindow(**w) for w in built["windows"]],
        stats=IndexOverlayStats(**built["stats"]),
    )

    # 尾部未到今天且今天是工作日（盘后数据发布延迟）时短缓存 30s，其余 10 分钟
    tail_missing = series[-1][0] < today
    is_weekday = _date.today().weekday() < 5
    ttl = 30 if (tail_missing and is_weekday) else _INDEX_OVERLAY_CACHE_TTL
    _INDEX_OVERLAY_CACHE.clear()
    _INDEX_OVERLAY_CACHE[cache_key] = (_time.time(), ttl, resp)
    return resp



# ── A 股总市值 K 线（中证全指 000985.CSI：index_daily OHLC + index_dailybasic 总市值/PE） ──

_MV_CACHE: dict = {}
_MV_CACHE_TTL = 600  # 秒

_MV_INDEX_CODE = '000985.CSI'


@router.get(
    "/ashare-mv-kline",
    response_model=AshareMvKlineResponse,
    responses={500: {"model": ErrorResponse}},
    summary="A 股总市值 K 线（中证全指 OHLC + 总市值/PE）",
)
def get_ashare_mv_kline(
    start_date: str = Query(..., description="起始日期 YYYY-MM-DD"),
    end_date: str = Query(..., description="结束日期 YYYY-MM-DD"),
) -> AshareMvKlineResponse:
    """按日期区间返回全 A 蜡烛图数据（升序）。

    蜡烛：中证全指日 OHLC（index_daily）；总市值/PE：index_dailybasic。
    中证全指 ≈ 全 A 剔除 ST/上市不满 3 个月次新，总市值比全市场 daily_basic 加总口径低约 5%。
    """
    import time as _time

    import pandas as _pd

    from data_provider.tushare_fetcher import TushareFetcher

    start = start_date.replace("-", "")
    end = end_date.replace("-", "")
    cache_key = (start, end)
    cached = _MV_CACHE.get(cache_key)
    if cached is not None and _time.time() - cached[0] < _MV_CACHE_TTL:
        return cached[1]

    api = TushareFetcher.get_instance()._api
    if api is None:
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Tushare API 未初始化"})

    try:
        # 1) 指数 OHLC（一次拉齐，10 年约 2440 行）
        kline = api.index_daily(
            ts_code=_MV_INDEX_CODE, start_date=start, end_date=end,
            fields='trade_date,open,high,low,close,pct_chg',
        )
        # 2) 总市值/PE（分页）
        frames = []
        offset = 0
        while True:
            df = api.index_dailybasic(
                ts_code=_MV_INDEX_CODE, start_date=start, end_date=end, offset=offset,
                fields='trade_date,total_mv,pe',
            )
            if df is None or df.empty:
                break
            frames.append(df)
            if len(df) < 3000:  # 单次返回上限 3000 行
                break
            offset += 3000
    except Exception as exc:
        logger.error("ashare-mv-kline fetch failed [%s, %s]: %s", start_date, end_date, exc)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc

    basic = _pd.concat(frames).drop_duplicates("trade_date") if frames else _pd.DataFrame()
    basic_map = {str(r.trade_date): (r.total_mv, r.pe) for r in basic.itertuples()}

    points: list[MvKlinePoint] = []
    if kline is not None and not kline.empty:
        kline = kline.sort_values("trade_date")
        for r in kline.itertuples():
            raw = str(r.trade_date)
            if any(v is None or v != v for v in (r.open, r.high, r.low, r.close)):
                continue
            mv, pe = basic_map.get(raw, (None, None))
            points.append(
                MvKlinePoint(
                    date=f"{raw[:4]}-{raw[4:6]}-{raw[6:]}",
                    open=float(r.open),
                    high=float(r.high),
                    low=float(r.low),
                    close=float(r.close),
                    pct_change=float(r.pct_chg) if r.pct_chg is not None and r.pct_chg == r.pct_chg else None,
                    mv=round(float(mv) / 1e12, 4) if mv is not None and mv == mv and mv > 0 else None,
                    pe=float(pe) if pe is not None and pe == pe else None,
                )
            )

    resp = AshareMvKlineResponse(start_date=start_date, end_date=end_date, total=len(points), points=points)
    _MV_CACHE.clear()
    _MV_CACHE[cache_key] = (_time.time(), resp)
    return resp


# ---------- 全市场平均维持担保比例（tushare margin_mkt_d，数据源中证数据 csdata.cn） ----------

_MMR_CACHE: dict = {}
_MMR_CACHE_TTL = 3600  # 秒（数据每日更新一次，缓存 1 小时足够）


@router.get(
    "/margin-mkt-ratio",
    response_model=MarginMktRatioResponse,
    responses={500: {"model": ErrorResponse}},
    summary="全市场融资融券平均维持担保比例全历史（日频，2012-09 起）",
)
def get_margin_mkt_ratio() -> MarginMktRatioResponse:
    """全市场平均维持担保比例全历史序列（升序）。

    数据源：中证数据（证监会直管机构，csdata.cn）每日披露的融资融券市场统计，
    经 tushare margin_mkt_d 接口读取。担保比例 = 担保物总价值 / 融资融券债务，
    130% 为平仓警戒线；2012-09-27 起有数据。
    同步返回融资余额、两融余额、担保物总价值（亿元）供 tooltip 展示。
    """
    import time as _time

    from data_provider.tushare_fetcher import TushareFetcher

    cached = _MMR_CACHE.get("all")
    if cached is not None and _time.time() - cached[0] < _MMR_CACHE_TTL:
        return cached[1]

    api = TushareFetcher.get_instance()._api
    if api is None:
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Tushare API 未初始化"})

    # 全量分页拉取（接口单次上限约 4000 行，留余量按 3000 分页）
    frames = []
    offset = 0
    try:
        while True:
            df = api.margin_mkt_d(
                offset=offset,
                fields="trade_date,fin_balance,total_balance,maintenance_ratio,collateral_total",
            )
            if df is None or df.empty:
                break
            frames.append(df)
            if len(df) < 3000:
                break
            offset += 3000
    except Exception as exc:
        logger.error("margin-mkt-ratio fetch failed: %s", exc)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc

    import pandas as _pd

    full = _pd.concat(frames).drop_duplicates("trade_date").sort_values("trade_date") if frames else _pd.DataFrame()
    points: list[MarginMktRatioPoint] = []
    for r in full.itertuples():
        ratio = getattr(r, "maintenance_ratio", None)
        if ratio is None or ratio != ratio:
            continue

        def _opt(v) -> Optional[float]:
            return round(float(v), 2) if v is not None and v == v else None

        raw = str(r.trade_date)
        points.append(
            MarginMktRatioPoint(
                date=f"{raw[:4]}-{raw[4:6]}-{raw[6:]}",
                ratio=round(float(ratio), 2),
                fin_balance=_opt(getattr(r, "fin_balance", None)),
                total_balance=_opt(getattr(r, "total_balance", None)),
                collateral_total=_opt(getattr(r, "collateral_total", None)),
            )
        )

    resp = MarginMktRatioResponse(total=len(points), points=points)
    _MMR_CACHE.clear()
    _MMR_CACHE["all"] = (_time.time(), resp)
    return resp


# ---------- 指数 PE 估值（index_dailybasic） ----------

_PE_CACHE: dict = {}
_PE_CACHE_TTL = 600  # 秒


@router.get("/index-pe-basic", response_model=IndexPeBasicResponse)
def get_index_pe_basic(
    codes: str = Query(..., description="逗号分隔的指数代码，如 399006.SZ,000922.CSI"),
    with_series: bool = Query(False, description="是否附带 pe_ttm 全历史序列（供 tooltip 按日查询）"),
):
    """批量返回指数最新 PE（pe/pe_ttm）及 PE-TTM 全历史分位（index_dailybasic）。

    仅部分指数支持：A 股规模/风格指数（创业板指、科创50、中证1000、沪深300、中证红利等）；
    港股/国证指数与全球指数无此数据。分位基于该指数全历史 pe_ttm 计算。
    with_series=true 时响应含 series 字段（ts_code → [YYYYMMDD, pe_ttm] 紧凑对）。
    """
    import time as _time

    import pandas as _pd

    from data_provider.tushare_fetcher import TushareFetcher

    code_list = [c.strip() for c in codes.split(",") if c.strip()]
    if not code_list:
        raise HTTPException(status_code=400, detail={"error": "bad_request", "message": "codes 不能为空"})
    if len(code_list) > 10:
        raise HTTPException(status_code=400, detail={"error": "bad_request", "message": "codes 最多 10 个"})
    cache_key = tuple(code_list) + (with_series,)
    cached = _PE_CACHE.get(cache_key)
    if cached is not None and _time.time() - cached[0] < _PE_CACHE_TTL:
        return cached[1]

    api = TushareFetcher.get_instance()._api
    if api is None:
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Tushare API 未初始化"})

    items: list[IndexPeBasicItem] = []
    series_items: list[IndexPeSeriesItem] = []
    for code in code_list:
        try:
            frames = []
            offset = 0
            while True:
                df = api.index_dailybasic(
                    ts_code=code, start_date="20100101", end_date="20991231", offset=offset,
                    fields="trade_date,pe,pe_ttm",
                )
                if df is None or df.empty:
                    break
                frames.append(df)
                if len(df) < 3000:
                    break
                offset += 3000
        except Exception as exc:
            logger.warning("index-pe-basic fetch failed for %s: %s", code, exc)
            continue
        if not frames:
            continue
        full = _pd.concat(frames).drop_duplicates("trade_date").sort_values("trade_date")
        latest = full.iloc[-1]
        pe_ttm_val = latest["pe_ttm"] if "pe_ttm" in full.columns else None
        pct = None
        if pe_ttm_val is not None and pe_ttm_val == pe_ttm_val:
            pe_series = full["pe_ttm"].dropna()
            if len(pe_series):
                pct = round(float((pe_series <= pe_ttm_val).mean() * 100), 1)
        items.append(
            IndexPeBasicItem(
                ts_code=code,
                name=code,
                trade_date=str(latest["trade_date"]),
                pe=float(latest["pe"]) if latest["pe"] is not None and latest["pe"] == latest["pe"] else None,
                pe_ttm=float(pe_ttm_val) if pe_ttm_val is not None and pe_ttm_val == pe_ttm_val else None,
                pct=pct,
            )
        )
        if with_series:
            # 每个点的分位 = 该 PE 值在全历史分布中的位置（与最新值分位同口径：<= 计数占比），
            # 用排序数组 + bisect 批量计算，与头部「当前 PE 分位」在最新日一致
            import bisect as _bisect

            pe_vals = [v for v in full["pe_ttm"] if v == v]
            sorted_vals = sorted(pe_vals)
            total_n = len(sorted_vals)
            pts = []
            for r in full.itertuples():
                if r.pe_ttm is None or r.pe_ttm != r.pe_ttm:
                    continue
                pct_v = round(_bisect.bisect_right(sorted_vals, r.pe_ttm) / total_n * 100, 1) if total_n else 0.0
                pts.append([str(r.trade_date), float(r.pe_ttm), pct_v])
            series_items.append(IndexPeSeriesItem(ts_code=code, points=pts))

    resp = IndexPeBasicResponse(items=items)
    if with_series:
        resp.series = series_items
    _PE_CACHE.clear()
    _PE_CACHE[cache_key] = (_time.time(), resp)
    return resp


# ---------- 指数 PE 估值（蛋卷基金快照，覆盖 tushare 不支持的指数） ----------

_DJ_PE_CACHE: dict = {}
_DJ_PE_URL = "https://danjuanfunds.com/djapi/index_eva/dj"
_DJ_PE_HISTORY_URL = "https://danjuanfunds.com/djapi/index_eva/pe_history"
_DJ_HEADERS = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)"}


@router.get("/index-pe-dj", response_model=IndexPeDjResponse)
def get_index_pe_dj(
    codes: str = Query(..., description="逗号分隔的蛋卷指数代码，如 CSIH30533,CSIH11136"),
    with_history: bool = Query(False, description="是否附带周频 PE 历史序列（day=all，约 10 年）"),
):
    """蛋卷基金指数估值快照：PE/PB 及自 begin_at 起的分位（一般约 10 年口径）。

    覆盖 tushare index_dailybasic 不支持的指数：中概互联50（CSIH30533）、中国互联（CSIH11136）等。
    PE 为成份股加权口径（与万得一致），与中证官网总股本加权数值存在差异。
    每日更新一次，后端缓存 600 秒。with_history=true 时响应含 history 字段
    （蛋卷 pe_history 接口，周频采样，point 格式 [YYYYMMDD, pe, 分位%]，分位按该周频序列 <= 计数占比）。
    """
    import bisect as _bisect
    import json as _json
    import time as _time
    from urllib.request import Request, urlopen

    code_list = [c.strip().upper() for c in codes.split(",") if c.strip()]
    if not code_list:
        raise HTTPException(status_code=400, detail={"error": "bad_request", "message": "codes 不能为空"})
    if len(code_list) > 10:
        raise HTTPException(status_code=400, detail={"error": "bad_request", "message": "codes 最多 10 个"})
    cache_key = tuple(code_list) + (with_history,)
    cached = _DJ_PE_CACHE.get(cache_key)
    if cached is not None and _time.time() - cached[0] < _PE_CACHE_TTL:
        return cached[1]

    def _dj_get(path: str, timeout: int = 15):
        req = Request(_DJ_PE_URL.replace("/index_eva/dj", path), headers=_DJ_HEADERS)
        with urlopen(req, timeout=timeout) as f:
            return _json.loads(f.read().decode("utf-8"))

    try:
        payload = _dj_get("/index_eva/dj")
    except Exception as exc:
        logger.warning("index-pe-dj fetch failed: %s", exc)
        raise HTTPException(status_code=502, detail={"error": "upstream_error", "message": f"蛋卷接口请求失败: {exc}"})

    raw = {it.get("index_code"): it for it in (payload.get("data") or {}).get("items") or []}

    def _fmt(ms) -> Optional[str]:
        try:
            return date.fromtimestamp(ms / 1000).isoformat() if ms else None
        except Exception:
            return None

    items: list[IndexPeDjItem] = []
    history_items: list[IndexPeSeriesItem] = []
    for code in code_list:
        it = raw.get(code)
        if not it:
            continue
        pe = it.get("pe")
        pe_pct = it.get("pe_percentile")
        pb = it.get("pb")
        pb_pct = it.get("pb_percentile")
        items.append(
            IndexPeDjItem(
                index_code=code,
                name=it.get("name") or code,
                date=_fmt(it.get("ts")) or "",
                pe=float(pe) if pe else None,
                pe_pct=round(float(pe_pct) * 100, 2) if pe_pct is not None else None,
                pct_begin=_fmt(it.get("begin_at")),
                pb=float(pb) if pb else None,
                pb_pct=round(float(pb_pct) * 100, 2) if pb_pct is not None else None,
            )
        )
        if with_history:
            try:
                hp = _dj_get(f"/index_eva/pe_history/{code}?day=all")
                rows = (hp.get("data") or {}).get("index_eva_pe_growths") or []
                vals = sorted(float(r["pe"]) for r in rows if r.get("pe") is not None)
                total_n = len(vals)
                pts = []
                for r in rows:
                    if r.get("pe") is None:
                        continue
                    ts_ms = r.get("ts")
                    if not ts_ms:
                        continue
                    d = date.fromtimestamp(ts_ms / 1000)
                    pct_v = round(_bisect.bisect_right(vals, float(r["pe"])) / total_n * 100, 1) if total_n else 0.0
                    pts.append([d.strftime("%Y%m%d"), float(r["pe"]), pct_v])
                pts.sort(key=lambda x: x[0])
                history_items.append(IndexPeSeriesItem(ts_code=code, points=pts))
            except Exception as exc:
                logger.warning("index-pe-dj history fetch failed for %s: %s", code, exc)

    resp = IndexPeDjResponse(items=items)
    if with_history:
        resp.history = history_items
    _DJ_PE_CACHE.clear()
    _DJ_PE_CACHE[cache_key] = (_time.time(), resp)
    return resp


# ---------- 市场风险宽度（风控=多头形态个股占比、贝塔与阿尔法=跑赢上证个股占比） ----------

_RB_CACHE: dict = {}  # key: 最新个股交易日 → (时间戳, RiskBreadthResponse)
_RB_CACHE_TTL = 600  # 秒
_RB_BULL_NOTE = "风控=当日上涨个股占比（|涨跌幅|≤21%有效样本），复刻参考图口径；全史分位仅供对照"
_RB_OUT_NOTE = "贝塔与阿尔法=当日跑赢上证指数的个股占比（|涨跌幅|>21%剔除）；越低越只有指数行情"
_RB_WINDOW_DAYS = 130  # 增量计算时向前取的缓冲自然日（覆盖60个交易日均线窗口）


def _ensure_breadth_table(session) -> None:
    """宽度结果持久化表（scripts/backfill_market_breadth.py 全量回填，端点内只做增量）。"""
    session.execute(text("""
        CREATE TABLE IF NOT EXISTS market_breadth_daily(
            date TEXT PRIMARY KEY, bull_pct REAL, out_pct REAL, stock_n INTEGER
        )
    """))


def _compute_breadth_days(session, sh_ret: dict[str, float], win_start: str, end_date: str, only_dates: set[str]) -> int:
    """窗口聚合 [win_start, end_date] 并仅写入 only_dates 内的日期，返回写入行数。"""
    session.execute(text("CREATE TEMP TABLE IF NOT EXISTS shret(date TEXT PRIMARY KEY, ret FLOAT)"))
    session.execute(text("DELETE FROM shret"))
    for d, r in sh_ret.items():
        if d >= win_start:
            session.execute(text("INSERT INTO shret VALUES(:d,:r)"), {"d": d, "r": round(r, 6)})
    session.commit()
    rows = session.execute(text("""
        WITH w AS (
          SELECT code, date,
            close * 1.0 / NULLIF(LAG(close) OVER (PARTITION BY code ORDER BY date), 0) - 1 AS stock_ret
          FROM stock_daily
          WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK' AND date >= :ws AND date <= :we
        )
        SELECT w.date,
          SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 AND stock_ret > 0 THEN 1 ELSE 0 END) * 100.0
            / NULLIF(SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 THEN 1 ELSE 0 END), 0) AS bull_pct,
          SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 AND stock_ret * 100 > sh.ret THEN 1 ELSE 0 END) * 100.0
            / NULLIF(SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 THEN 1 ELSE 0 END), 0) AS out_pct,
          SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 THEN 1 ELSE 0 END) AS stock_n
        FROM w LEFT JOIN shret sh ON sh.date = w.date
        GROUP BY w.date ORDER BY w.date
    """), {"ws": win_start, "we": end_date}).fetchall()
    ins = 0
    for r in rows:
        d = r.date.strftime("%Y-%m-%d") if hasattr(r.date, "strftime") else str(r.date)
        if d not in only_dates:
            continue
        session.execute(text("INSERT OR REPLACE INTO market_breadth_daily VALUES(:d,:b,:o,:n)"),
                        {"d": d,
                         "b": round(float(r.bull_pct), 4) if r.bull_pct is not None else None,
                         "o": round(float(r.out_pct), 4) if r.out_pct is not None else None,
                         "n": int(r.stock_n or 0)})
        ins += 1
    session.commit()
    return ins


@router.get(
    "/risk-breadth",
    response_model=RiskBreadthResponse,
    responses={500: {"model": ErrorResponse}},
    summary="市场风险宽度（日频）：多头形态占比 + 跑赢上证占比 + 上证指数",
)
def get_risk_breadth() -> RiskBreadthResponse:
    """全市场宽度两条线：风控（多头形态个股占比）与贝塔与阿尔法（跑赢上证个股占比）。

    结果持久化在 market_breadth_daily（首次全量回填见 scripts/backfill_market_breadth.py），
    端点只对缺失日期做增量窗口聚合（缓冲130自然日，秒级），随后读表返回。
    """
    import time as _time
    from datetime import timedelta as _timedelta

    from data_provider.tushare_fetcher import TushareFetcher
    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        latest = session.execute(text("SELECT MAX(date) FROM stock_daily")).scalar()
    if latest is None:
        raise HTTPException(status_code=404, detail={"error": "not_found", "message": "stock_daily 无数据"})
    latest_str = latest.strftime("%Y-%m-%d") if hasattr(latest, "strftime") else str(latest)

    cached = _RB_CACHE.get(latest_str)
    if cached is not None and _time.time() - cached[0] < _RB_CACHE_TTL:
        return cached[1]

    api = TushareFetcher.get_instance()._api
    if api is None:
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Tushare API 未初始化"})
    idx = api.index_daily(ts_code="000001.SH", start_date="20190901", end_date="20261231",
                          fields="trade_date,close")
    sh_close = {str(r.trade_date): float(r.close) for r in idx.itertuples() if r.close is not None}
    sh_dates = sorted(sh_close)
    sh_ret = {d: (sh_close[d] / sh_close[pv] - 1) * 100 for pv, d in zip(sh_dates, sh_dates[1:])}

    with db.get_session() as session:
        _ensure_breadth_table(session)
        have = {r.date for r in session.execute(text("SELECT date FROM market_breadth_daily")).fetchall()}
        all_dates = [str(r.date) for r in session.execute(
            text("SELECT DISTINCT date FROM stock_daily WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK' AND date >= '2019-10-01' ORDER BY date")).fetchall()]
        # 以指数交易日历为准：假日脏数据日（孤立A股/纯港股记录）不参与统计
        sh_days = {f"{k[:4]}-{k[4:6]}-{k[6:]}" for k in sh_close}
        all_dates = [d for d in all_dates if d in sh_days]
        missing = [d for d in all_dates if d not in have]
        if missing and len(missing) <= 40:
            # 日常增量：缓冲窗口内聚合，只写缺失日期
            win_start = (date.fromisoformat(missing[0]) - _timedelta(days=_RB_WINDOW_DAYS)).isoformat()
            _compute_breadth_days(session, sh_ret, win_start, latest_str, set(missing))
        elif missing:
            # 缺失过多（未回填/大段缺口）：只算近 1 年，其余提示跑回填脚本
            cutoff = (date.fromisoformat(latest_str) - _timedelta(days=365)).isoformat()
            recent = [d for d in missing if d >= cutoff]
            if recent:
                win_start = (date.fromisoformat(recent[0]) - _timedelta(days=_RB_WINDOW_DAYS)).isoformat()
                _compute_breadth_days(session, sh_ret, win_start, latest_str, set(recent))

        rows = session.execute(text("SELECT * FROM market_breadth_daily ORDER BY date")).fetchall()

    # 风控值 = 当日 MA 多头排列占比在全历史分布中的分位数（0-100），与历史水平直接可比
    import bisect as _bisect

    bull_all = sorted(float(r.bull_pct) for r in rows if r.bull_pct is not None)

    def _bull_pctile(v: float) -> float:
        lo = _bisect.bisect_left(bull_all, v)
        hi = _bisect.bisect_right(bull_all, v)
        return round(((lo + hi) / 2) / len(bull_all) * 100, 2)

    bull_mean = round(sum(bull_all) / len(bull_all), 2)

    points: list[RiskBreadthPoint] = []
    latest_stock_n = 0
    for r in rows:
        if r.date == latest_str:
            latest_stock_n = int(r.stock_n or 0)
        d = r.date
        bull_v = round(float(r.bull_pct), 2) if r.bull_pct is not None else None
        points.append(RiskBreadthPoint(
            date=d,
            bull_pct=bull_v,
            bull_pctile=_bull_pctile(float(r.bull_pct)) if bull_v is not None else None,
            out_pct=round(float(r.out_pct), 2) if r.out_pct is not None else None,
            sh_close=sh_close.get(d.replace("-", "")),
            sh_pct=sh_ret.get(d.replace("-", "")),
        ))

    resp = RiskBreadthResponse(
        latest_date=latest_str,
        stock_n=latest_stock_n,
        bull_mean=bull_mean,
        bull_note=_RB_BULL_NOTE,
        out_note=_RB_OUT_NOTE,
        points=points,
    )
    _RB_CACHE.clear()
    _RB_CACHE[latest_str] = (_time.time(), resp)
    return resp


# ---------- 机会与风险分析（KDJ 全市场超买/超卖占比，复刻参考工具口径） ----------

_KDJ_CACHE: dict = {}  # key: 最新表日期 → (时间戳, KdjBreadthResponse)
_KDJ_CACHE_TTL = 1800  # 秒
_KDJ_WINDOW_DAYS = 130  # 增量窗口缓冲（KDJ ewm 收敛预热）
_KDJ_HISTORY_START = "2020-01-02"  # 机会风险曲线最早展示日（往前 130 天为 KDJ 预热窗口）
_KDJ_NOTE = "KDJ(9,3,3)；统计范围为沪深 A 股（不含北交所）；风险值=K>75且D>75超买占比，机会值=K<15且D<15超卖占比；分母为当日有效样本（停牌/无效行情不计入）；3%-5%为常态波动区间"


@router.get(
    "/kdj-breadth",
    response_model=KdjBreadthResponse,
    responses={500: {"model": ErrorResponse}},
    summary="机会与风险分析：KDJ 超买/超卖占比 + 板块指数（all=沪深A股(不含北交所) cyb=创业板 star=科创板）",
)
def get_kdj_breadth(
    board: str = Query("all", pattern="^(all|cyb|star)$", description="统计范围：all=沪深A股(不含北交所) cyb=创业板 star=科创板"),
) -> KdjBreadthResponse:
    """KDJ 超买/超卖占比（全市场结果持久化 market_kdj_daily，scripts/backfill_kdj_breadth.py 全量回填）。

    board=cyb/star 为板块成分股实时计算（结果缓存 30 分钟）；
    端点对缺失日期及已落库但原始行情覆盖不足的残缺日期做增量补算（窗口含 ewm 收敛预热），
    写入前校验原始股票覆盖度，随后读表返回。
    附近一年分位、日环比、市场状态/评级/综合评分。
    """
    if board != "all":
        return _board_kdj_breadth(board)

    import bisect as _bisect
    import time as _time
    from datetime import timedelta as _timedelta

    from data_provider.tushare_fetcher import TushareFetcher
    from src.market_kdj import (
        complete_market_kdj_dates,
        compute_kdj_breadth,
        find_incomplete_kdj_dates,
        load_market_stock_counts,
        write_kdj_rows,
    )
    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS market_kdj_daily(
                date TEXT PRIMARY KEY, over_pct REAL, under_pct REAL,
                over_n INTEGER, under_n INTEGER, stock_n INTEGER
            )
        """))
        rows = conn.execute(text("SELECT * FROM market_kdj_daily ORDER BY date")).fetchall()
        session.commit()
    if not rows:
        raise HTTPException(status_code=404, detail={"error": "not_found",
            "message": "market_kdj_daily 无数据，请先运行 scripts/backfill_kdj_breadth.py"})

    latest_str = rows[-1].date
    cached = _KDJ_CACHE.get(latest_str)
    if cached is not None and _time.time() - cached[0] < _KDJ_CACHE_TTL:
        return cached[1]

    # 板块曲线快照命中（且 stock_daily 没有更新的交易日待补算）：直接返回，跳过全历史覆盖检查
    with db.get_session() as session:
        latest_stock = session.connection().execute(text(
            "SELECT MAX(date) FROM stock_daily WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.%'"
        )).scalar()
        session.commit()
    if not latest_stock or str(latest_stock) <= latest_str:
        snapshot = _load_oprisk_board_snapshot("all", latest_str)
        if snapshot is not None:
            _KDJ_CACHE[latest_str] = (_time.time(), snapshot)
            return snapshot

    # 上证日行情（叠画 + 涨跌）
    api = TushareFetcher.get_instance()._api
    if api is None:
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Tushare API 未初始化"})
    idx = api.index_daily(ts_code="000001.SH", start_date="20190901", end_date="20261231",
                          fields="trade_date,close")
    sh_close = {str(r.trade_date): float(r.close) for r in idx.itertuples() if r.close is not None}
    sh_dates = sorted(sh_close)
    sh_ret = {d: (sh_close[d] / sh_close[pv] - 1) * 100 for pv, d in zip(sh_dates, sh_dates[1:])}
    sh_days = {f"{k[:4]}-{k[4:6]}-{k[6:]}" for k in sh_close}

    # 创业板指日行情（叠画）
    cyb = api.index_daily(ts_code="399006.SZ", start_date="20190901", end_date="20261231",
                          fields="trade_date,close")
    cyb_close = {str(r.trade_date): float(r.close) for r in cyb.itertuples() if r.close is not None}

    # 增量补算缺失日期 + 修复已落库的残缺日期（指数日历内、自 _KDJ_HISTORY_START 起）。
    # 只写入原始行情覆盖充分的日期，避免 stock_daily 分批落库时把盘中残缺快照固化。
    with db.get_session() as session:
        conn = session.connection()
        raw_counts = load_market_stock_counts(
            conn,
            (date.fromisoformat(_KDJ_HISTORY_START) - _timedelta(days=_KDJ_WINDOW_DAYS)).isoformat(),
        )
        session.commit()
    have = {r.date for r in rows}
    all_dates = {d for d in raw_counts if d >= _KDJ_HISTORY_START and d in sh_days}
    missing = all_dates - have
    incomplete = find_incomplete_kdj_dates([(r.date, r.stock_n) for r in rows], raw_counts)
    candidates = (missing | incomplete) & sh_days
    to_recalc = sorted(complete_market_kdj_dates(candidates, raw_counts))
    if to_recalc:
        with db.get_session() as session:
            conn = session.connection()
            win_start = (date.fromisoformat(to_recalc[0]) - _timedelta(days=_KDJ_WINDOW_DAYS)).isoformat()
            agg = compute_kdj_breadth(conn, win_start, to_recalc[-1])
            write_kdj_rows(conn, agg, only_dates=set(to_recalc))
            session.commit()
        with db.get_session() as session:
            conn = session.connection()
            rows = conn.execute(text("SELECT * FROM market_kdj_daily ORDER BY date")).fetchall()
            session.commit()
    latest_str = rows[-1].date

    # 近一年（250 交易日）滚动分位
    over_seq = [r.over_pct for r in rows if r.over_pct is not None]
    under_seq = [r.under_pct for r in rows if r.under_pct is not None]
    date_list = [r.date for r in rows]

    def _pctile_1y(seq_by_date: dict, d: str) -> float | None:
        v = seq_by_date.get(d)
        if v is None:
            return None
        i = date_list.index(d)
        win = [seq_by_date.get(x) for x in date_list[max(0, i - 249):i + 1]]
        win = sorted(x for x in win if x is not None)
        if len(win) < 30:
            return None
        lo = _bisect.bisect_left(win, v)
        hi = _bisect.bisect_right(win, v)
        return round(((lo + hi) / 2) / len(win) * 100, 1)

    over_by = {r.date: r.over_pct for r in rows}
    under_by = {r.date: r.under_pct for r in rows}

    points: list[KdjBreadthPoint] = []
    for r in rows:
        d = r.date
        points.append(KdjBreadthPoint(
            date=d,
            over_pct=round(float(r.over_pct), 2) if r.over_pct is not None else None,
            under_pct=round(float(r.under_pct), 2) if r.under_pct is not None else None,
            over_pctile_1y=_pctile_1y(over_by, d),
            under_pctile_1y=_pctile_1y(under_by, d),
            over_n=int(r.over_n or 0),
            under_n=int(r.under_n or 0),
            stock_n=int(r.stock_n or 0),
            sh_close=sh_close.get(d.replace("-", "")),
            sh_pct=sh_ret.get(d.replace("-", "")),
            cyb_close=cyb_close.get(d.replace("-", "")),
        ))

    last = points[-1]
    prev = points[-2] if len(points) > 1 else None
    score = round(50 + ((last.under_pctile_1y or 50) - (last.over_pctile_1y or 50)) / 2)
    score = max(0, min(100, score))
    op = last.over_pctile_1y or 50
    market_state = "偏热" if op >= 80 else "偏冷" if op <= 20 else "中性"
    if score >= 70:
        rating = "积极参与"
    elif score >= 50:
        rating = "逢低布局"
    elif score >= 30:
        rating = "观望"
    else:
        rating = "谨慎防御"

    resp = KdjBreadthResponse(
        latest_date=latest_str,
        stock_n=int(last.stock_n or 0),
        market_state=market_state,
        rating=rating,
        score=score,
        causal_rising=_oprisk_causal_rising_from_points(points),
        note=_KDJ_NOTE,
        points=points,
    )
    try:
        _save_oprisk_board_snapshot("all", resp)
    except Exception:  # noqa: BLE001 - snapshot save is best-effort
        logger.warning("oprisk board snapshot save failed for all", exc_info=True)
    _KDJ_CACHE.clear()
    _KDJ_CACHE[latest_str] = (_time.time(), resp)
    return resp


# ---------- 行业级技术评分（行业仓位 tab 展开行用：KDJ 机会 80% + 行业趋势 20% - 过热） ----------

_INDUSTRY_KDJ_CACHE: dict = {}  # key: (industry, days, 最新交易日) → (时间戳, IndustryKdjResponse)
_INDUSTRY_KDJ_CACHE_TTL = 1800
_INDUSTRY_KDJ_WINDOW_DAYS = 130  # KDJ ewm 收敛预热
_INDUSTRY_KDJ_NOTE = "行业成分股 KDJ(9,3,3)；风险值=K>75且D>75超买占比，机会值=K<15且D<15超卖占比（停牌/无效行情不计入）；评分=50+(超卖分位−超买分位)/2"


# ---------- 板块级机会风险（创业板/科创板实时计算） ----------

_KDJ_BOARD_NOTE = "{label}成分股 KDJ(9,3,3)；风险值=K>75且D>75超买占比，机会值=K<15且D<15超卖占比；评分=50+(超卖分位−超买分位)/2；叠画{index_name}"
_BOARD_KDJ_META = {
    "cyb": {"label": "创业板", "index_name": "创业板指", "index_code": "399006.SZ", "like": ("30%",)},
    "star": {"label": "科创板", "index_name": "科创50", "index_code": "000688.SH", "like": ("688%", "689%")},
}
_BOARD_KDJ_CACHE: dict = {}  # key: (board, latest_str) → (时间戳, KdjBreadthResponse)
_BOARD_KDJ_LOCKS: dict = {}  # board → threading.Lock（重算去重：同板块并发请求共享一次计算）
_KDJ_BOARD_WINDOW_DAYS = 130  # KDJ ewm 收敛预热


def _board_kdj_breadth(board: str) -> KdjBreadthResponse:
    """板块 breadth 入口：同板块并发请求串行化，避免重复重算（冷缓存下单次计算需数分钟）。"""
    import threading as _threading
    lock = _BOARD_KDJ_LOCKS.setdefault(board, _threading.Lock())
    with lock:
        return _board_kdj_breadth_uncached(board)


def _board_kdj_breadth_uncached(board: str) -> KdjBreadthResponse:
    """创业板/科创板成分股 KDJ 超买/超卖占比（实时计算，缓存 30 分钟）。

    序列起点与 market_kdj_daily 对齐（自 _KDJ_HISTORY_START 起，win_start 前推预热窗口）；
    叠画对应板块指数（创业板指 / 科创50），sh_close/sh_pct 字段承载该指数。
    """
    import bisect as _bisect
    import time as _time
    from datetime import timedelta as _timedelta

    from data_provider.tushare_fetcher import TushareFetcher
    from src.market_kdj import compute_kdj_breadth
    from src.storage import DatabaseManager

    meta = _BOARD_KDJ_META[board]
    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        latest_str = conn.execute(text(
            "SELECT MAX(date) FROM stock_daily WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.%'"
        )).scalar()
        session.commit()
    if not latest_str:
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "stock_daily 无数据"})

    cached = _BOARD_KDJ_CACHE.get((board, latest_str))
    if cached is not None and _time.time() - cached[0] < _KDJ_CACHE_TTL:
        return cached[1]

    snapshot = _load_oprisk_board_snapshot(board, latest_str)
    if snapshot is not None:
        _BOARD_KDJ_CACHE[(board, latest_str)] = (_time.time(), snapshot)
        return snapshot

    with db.get_session() as session:
        conn = session.connection()
        like_clause = " OR ".join(f"code LIKE '{p}'" for p in meta["like"])
        codes = {r[0] for r in conn.execute(text(
            f"SELECT DISTINCT code FROM stock_daily WHERE ({like_clause}) AND code NOT LIKE 'HK%' AND code NOT LIKE '%.%'"
        )).fetchall()}
        session.commit()
    if not codes:
        raise HTTPException(status_code=404, detail={"error": "not_found", "message": f"{meta['label']}无成分股行情"})

    # 板块指数日行情（叠画 + 当日涨跌）
    api = TushareFetcher.get_instance()._api
    if api is None:
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Tushare API 未初始化"})
    idx = api.index_daily(ts_code=meta["index_code"], start_date="20190101", end_date="20261231",
                          fields="trade_date,close")
    idx_close = {str(r.trade_date): float(r.close) for r in idx.itertuples() if r.close is not None}
    idx_dates = sorted(idx_close)
    idx_ret = {d: (idx_close[d] / idx_close[pv] - 1) * 100 for pv, d in zip(idx_dates, idx_dates[1:])}

    # 序列起点对齐 market_kdj_daily，前置预热窗口供 KDJ ewm 收敛
    win_start = (date.fromisoformat(_KDJ_HISTORY_START) - _timedelta(days=_KDJ_BOARD_WINDOW_DAYS)).isoformat()
    with db.get_session() as session:
        conn = session.connection()
        agg = compute_kdj_breadth(conn, win_start, latest_str, codes=codes)
        session.commit()
    if agg.empty:
        raise HTTPException(status_code=404, detail={"error": "not_found", "message": f"{meta['label']}窗口内无行情数据"})

    # 裁掉预热期，序列起点与 market_kdj_daily 对齐
    agg = agg[agg.index >= _KDJ_HISTORY_START]
    date_list: list[str] = [d.strftime("%Y-%m-%d") if hasattr(d, "strftime") else str(d) for d in agg.index]
    over_by = {d: (float(v) if v == v else None) for d, v in zip(date_list, agg["over_pct"])}
    under_by = {d: (float(v) if v == v else None) for d, v in zip(date_list, agg["under_pct"])}

    def _pctile_1y(seq_by_date: dict, d: str) -> float | None:
        v = seq_by_date.get(d)
        if v is None:
            return None
        i = date_list.index(d)
        win = [seq_by_date.get(x) for x in date_list[max(0, i - 249):i + 1]]
        win = sorted(x for x in win if x is not None)
        if len(win) < 30:
            return None
        lo = _bisect.bisect_left(win, v)
        hi = _bisect.bisect_right(win, v)
        return round(((lo + hi) / 2) / len(win) * 100, 1)

    points: list[KdjBreadthPoint] = []
    for i, d in enumerate(date_list):
        d_compact = d.replace("-", "")
        points.append(KdjBreadthPoint(
            date=d,
            over_pct=round(over_by[d], 2) if over_by[d] is not None else None,
            under_pct=round(under_by[d], 2) if under_by[d] is not None else None,
            over_pctile_1y=_pctile_1y(over_by, d),
            under_pctile_1y=_pctile_1y(under_by, d),
            over_n=int(agg["over_n"].iloc[i] or 0),
            under_n=int(agg["under_n"].iloc[i] or 0),
            stock_n=int(agg["stock_n"].iloc[i] or 0),
            sh_close=idx_close.get(d_compact),
            sh_pct=idx_ret.get(d_compact),
            cyb_close=None,
        ))

    last = points[-1]
    score = round(50 + ((last.under_pctile_1y or 50) - (last.over_pctile_1y or 50)) / 2)
    score = max(0, min(100, score))
    op = last.over_pctile_1y or 50
    market_state = "偏热" if op >= 80 else "偏冷" if op <= 20 else "中性"
    if score >= 70:
        rating = "积极参与"
    elif score >= 50:
        rating = "逢低布局"
    elif score >= 30:
        rating = "观望"
    else:
        rating = "谨慎防御"

    resp = KdjBreadthResponse(
        latest_date=latest_str,
        stock_n=int(last.stock_n or 0),
        market_state=market_state,
        rating=rating,
        score=score,
        causal_rising=_oprisk_causal_rising_from_points(points),
        note=_KDJ_BOARD_NOTE.format(label=meta["label"], index_name=meta["index_name"]),
        points=points,
    )
    try:
        _save_oprisk_board_snapshot(board, resp)
    except Exception:  # noqa: BLE001 - snapshot save is best-effort
        logger.warning("oprisk board snapshot save failed for %s", board, exc_info=True)
    _BOARD_KDJ_CACHE[(board, latest_str)] = (_time.time(), resp)
    return resp


def _build_industry_indicator_signals(idx_ind: dict) -> StockIndicatorSignals:
    """行业指数 5 指标信号：复用宽基/个股同口径，基于同花顺行业指数 OHLCV。"""
    from src.etf_flow_indicators import (
        build_indicator_signal_items,
        compute_etf_flow_indicator_signals,
    )
    from src.market_kdj import build_industry_index_frame

    frame = build_industry_index_frame(idx_ind)
    if frame.empty:
        return StockIndicatorSignals(
            date=None,
            items=[StockIndicatorSignal(**it) for it in build_indicator_signal_items()],
        )
    signals = compute_etf_flow_indicator_signals(frame)
    return StockIndicatorSignals(
        date=str(frame["date"].iloc[-1]),
        items=[StockIndicatorSignal(**it) for it in build_indicator_signal_items(signals)],
    )


def _industry_score_inputs_by_date(idx_ind: dict) -> dict[str, dict]:
    """行业指数逐日技术条件、趋势确认分与过热分。"""
    from src.market_kdj import build_industry_index_frame
    from src.technical_score import (
        SCORE_INDICATOR_KEYS,
        compute_technical_metrics,
    )

    frame = build_industry_index_frame(idx_ind)
    if frame.empty:
        return {}
    metrics = compute_technical_metrics(frame)
    if metrics.empty:
        return {}
    return {
        str(row.date)[:10]: {
            "flags": {key: bool(getattr(row, key)) for key in SCORE_INDICATOR_KEYS},
            "trend_score": int(row.trend_score),
            "overheat_score": int(row.overheat_score),
        }
        for row in metrics.itertuples(index=False)
    }


@router.get(
    "/industry-kdj-breadth",
    response_model=IndustryKdjResponse,
    responses={500: {"model": ErrorResponse}},
    summary="行业 KDJ 超买/超卖占比评分（同花顺行业成分股）",
)
def get_industry_kdj_breadth(
    industry: str = Query(..., min_length=1, description="同花顺行业名，如 半导体"),
    days: int = Query(250, ge=60, le=750, description="返回序列长度（交易日）"),
) -> IndustryKdjResponse:
    """对行业成分股集合按全市场同口径计算 KDJ 超买/超卖占比与综合评分。

    实时计算（行业个股数百只，秒级），结果缓存 30 分钟。
    """
    import bisect as _bisect
    import time as _time
    from datetime import timedelta as _timedelta

    from src.market_kdj import compute_kdj_breadth, load_industry_index_daily
    from src.technical_score import weighted_technical_score
    from src.storage import DatabaseManager, ThsIndustryMap

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        latest_str = conn.execute(text(
            "SELECT MAX(date) FROM stock_daily WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK'"
        )).scalar()
        if not latest_str:
            raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "stock_daily 无数据"})
        codes = [str(r.stock_code) for r in session.query(ThsIndustryMap.stock_code)
                 .filter(ThsIndustryMap.industry_name == industry).all()]
        session.commit()
    if not codes:
        raise HTTPException(status_code=404, detail={"error": "not_found",
            "message": f"行业「{industry}」无成分股映射（ths_industry_map）"})

    cached = _INDUSTRY_KDJ_CACHE.get((industry, days, latest_str))
    if cached is not None and _time.time() - cached[0] < _INDUSTRY_KDJ_CACHE_TTL:
        return cached[1]

    # 窗口：目标交易日序列 + KDJ 预热缓冲
    win_start = (date.fromisoformat(latest_str) - _timedelta(days=int(days * 1.7) + _INDUSTRY_KDJ_WINDOW_DAYS)).isoformat()
    with db.get_session() as session:
        conn = session.connection()
        agg = compute_kdj_breadth(conn, win_start, latest_str, codes=set(codes))
        session.commit()
    if agg.empty:
        raise HTTPException(status_code=404, detail={"error": "not_found", "message": "窗口内无行情数据"})

    dates_iso = [d.strftime("%Y-%m-%d") if hasattr(d, "strftime") else str(d) for d in agg.index]
    over_seq = [float(v) if v == v and v is not None else None for v in agg["over_pct"]]
    under_seq = [float(v) if v == v and v is not None else None for v in agg["under_pct"]]
    stock_seq = [int(v) for v in agg["stock_n"]]
    # 只保留尾部 days 个交易日
    keep = days if len(dates_iso) > days else len(dates_iso)
    dates_iso = dates_iso[-keep:]
    over_seq = over_seq[-keep:]
    under_seq = under_seq[-keep:]
    stock_seq = stock_seq[-keep:]
    full_dates = dates_iso  # 分位窗口与序列一致（近 N 交易日）

    def _pctile(seq_by_date: dict, d: str) -> float | None:
        v = seq_by_date.get(d)
        if v is None:
            return None
        i = full_dates.index(d)
        win = sorted(x for x in (seq_by_date.get(x) for x in full_dates[max(0, i - days + 1):i + 1]) if x is not None)
        if len(win) < 30:
            return None
        lo = _bisect.bisect_left(win, v)
        hi = _bisect.bisect_right(win, v)
        return round(((lo + hi) / 2) / len(win) * 100, 1)

    over_by = dict(zip(dates_iso, over_seq))
    under_by = dict(zip(dates_iso, under_seq))

    # 同花顺行业指数（881xxx），收盘前向填充、涨跌幅缺失日为 None
    with db.get_session() as session:
        idx_map = load_industry_index_daily(session.connection(), win_start, latest_str)
        session.commit()
    idx_ind = idx_map.get(industry, {})
    score_inputs_by_date = _industry_score_inputs_by_date(idx_ind)
    idx_close_seq: list[float | None] = []
    idx_pct_seq: list[float | None] = []
    _last_close: float | None = None
    for d in dates_iso:
        v = idx_ind.get(d)
        if v is not None:
            _last_close = v[0]
            idx_pct_seq.append(v[1])
        else:
            idx_pct_seq.append(None)
        idx_close_seq.append(_last_close)

    points: list[IndustryKdjPoint] = []
    for i, d in enumerate(dates_iso):
        o, u = over_seq[i], under_seq[i]
        op = _pctile(over_by, d)
        up = _pctile(under_by, d)
        base_score = round(50 + (up - op) / 2) if (op is not None and up is not None) else None
        score_inputs = score_inputs_by_date.get(d)
        s = None
        if base_score is not None:
            s = weighted_technical_score(base_score, score_inputs)
        points.append(IndustryKdjPoint(
            date=d, over_pct=round(o, 2) if o is not None else None,
            under_pct=round(u, 2) if u is not None else None,
            over_pctile_1y=op, under_pctile_1y=up, score=s,
            trend_score=score_inputs["trend_score"] if score_inputs and base_score is not None else None,
            opportunity_score=base_score,
            overheat_score=score_inputs["overheat_score"] if score_inputs and base_score is not None else None,
            stock_n=int(stock_seq[i]),
            index_close=idx_close_seq[i],
            index_pct_chg=idx_pct_seq[i],
        ))

    last = points[-1]
    op = last.over_pctile_1y or 50
    up = last.under_pctile_1y or 50
    score = last.score or 50
    market_state = "偏热" if op >= 80 else "偏冷" if op <= 20 else "中性"
    if score >= 70:
        rating = "积极参与"
    elif score >= 50:
        rating = "逢低布局"
    elif score >= 30:
        rating = "观望"
    else:
        rating = "谨慎防御"

    resp = IndustryKdjResponse(
        industry=industry,
        latest_date=last.date,
        stock_n=len(codes),
        score=score,
        trend_score=last.trend_score,
        opportunity_score=last.opportunity_score,
        overheat_score=last.overheat_score,
        market_state=market_state,
        rating=rating,
        points=points,
        indicator_signals=_build_industry_indicator_signals(idx_ind),
    )
    _INDUSTRY_KDJ_CACHE.clear()
    _INDUSTRY_KDJ_CACHE[(industry, days, latest_str)] = (_time.time(), resp)
    return resp


@router.get(
    "/industry-kdj-all",
    response_model=IndustryKdjAllResponse,
    responses={500: {"model": ErrorResponse}},
    summary="全部行业 KDJ 超买/超卖占比评分（批量，行业仓位列表用）",
)
def get_industry_kdj_all(
    days: int = Query(250, ge=60, le=750, description="返回序列长度（交易日）"),
) -> IndustryKdjAllResponse:
    """一次全市场 KDJ 计算按行业分组，返回所有行业的评分序列（含同花顺行业指数曲线）。

    全市场级计算约 5-10 秒，结果缓存 30 分钟；前端列表评分列与展开行卡片共用本数据。
    """
    import time as _time
    from datetime import timedelta as _timedelta

    from src.market_kdj import compute_industry_kdj_daily, load_industry_index_daily
    from src.technical_score import weighted_technical_score
    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        latest_str = conn.execute(text(
            "SELECT MAX(date) FROM stock_daily WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK'"
        )).scalar()
        if not latest_str:
            raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "stock_daily 无数据"})
        session.commit()

    cached = _INDUSTRY_KDJ_CACHE.get(("__all__", days, latest_str))
    if cached is not None and _time.time() - cached[0] < _INDUSTRY_KDJ_CACHE_TTL:
        return cached[1]

    win_start = (date.fromisoformat(latest_str) - _timedelta(days=int(days * 1.7) + _INDUSTRY_KDJ_WINDOW_DAYS)).isoformat()
    with db.get_session() as session:
        conn = session.connection()
        agg = compute_industry_kdj_daily(conn, win_start, latest_str)
        idx_map = load_industry_index_daily(conn, win_start, latest_str)
        session.commit()
    if agg.empty:
        raise HTTPException(status_code=404, detail={"error": "not_found", "message": "窗口内无行情数据"})

    def _build_points(industry: str, sub: "pd.DataFrame") -> IndustryKdjResponse:
        dates_iso = [d.strftime("%Y-%m-%d") if hasattr(d, "strftime") else str(d) for d in sub.index.get_level_values("date")]
        over_seq = [float(v) if v == v else None for v in sub["over_pct"]]
        under_seq = [float(v) if v == v else None for v in sub["under_pct"]]
        stock_seq = [int(v) for v in sub["stock_n"]]
        keep = min(days, len(dates_iso))
        dates_iso, over_seq, under_seq, stock_seq = (
            dates_iso[-keep:], over_seq[-keep:], under_seq[-keep:], stock_seq[-keep:])
        over_by, under_by = dict(zip(dates_iso, over_seq)), dict(zip(dates_iso, under_seq))
        idx_ind = idx_map.get(industry, {})
        score_inputs_by_date = _industry_score_inputs_by_date(idx_ind)
        # 缺失交易日指数收盘前向填充（同步日错位），涨跌幅缺失日为 None
        idx_close_filled: list[float | None] = []
        idx_pct_seq: list[float | None] = []
        _last_close: float | None = None
        for d in dates_iso:
            v = idx_ind.get(d)
            if v is not None:
                _last_close = v[0]
                idx_pct_seq.append(v[1])
            else:
                idx_pct_seq.append(None)
            idx_close_filled.append(_last_close)
        points: list[IndustryKdjPoint] = []
        for i, d in enumerate(dates_iso):
            o, u = over_seq[i], under_seq[i]

            def _pct(seq_by_date: dict) -> float | None:
                v = seq_by_date.get(d)
                if v is None:
                    return None
                win = sorted(x for x in (seq_by_date.get(x) for x in dates_iso[max(0, i - days + 1):i + 1]) if x is not None)
                if len(win) < 30:
                    return None
                lo = _bisect.bisect_left(win, v)
                hi = _bisect.bisect_right(win, v)
                return round(((lo + hi) / 2) / len(win) * 100, 1)

            op, up = _pct(over_by), _pct(under_by)
            base_score = round(50 + (up - op) / 2) if (op is not None and up is not None) else None
            score_inputs = score_inputs_by_date.get(d)
            s = weighted_technical_score(base_score, score_inputs) if base_score is not None else None
            points.append(IndustryKdjPoint(
                date=d, over_pct=round(o, 2) if o is not None else None,
                under_pct=round(u, 2) if u is not None else None,
                over_pctile_1y=op, under_pctile_1y=up, score=s,
                trend_score=score_inputs["trend_score"] if score_inputs and base_score is not None else None,
                opportunity_score=base_score,
                overheat_score=score_inputs["overheat_score"] if score_inputs and base_score is not None else None,
                stock_n=int(stock_seq[i]),
                index_close=idx_close_filled[i],
                index_pct_chg=idx_pct_seq[i],
            ))

        last = points[-1]
        op = last.over_pctile_1y or 50
        score = last.score or 50
        market_state = "偏热" if op >= 80 else "偏冷" if op <= 20 else "中性"
        if score >= 70:
            rating = "积极参与"
        elif score >= 50:
            rating = "逢低布局"
        elif score >= 30:
            rating = "观望"
        else:
            rating = "谨慎防御"
        return IndustryKdjResponse(
            industry=industry, latest_date=last.date, stock_n=int(last.stock_n or 0),
            score=score, trend_score=last.trend_score, opportunity_score=last.opportunity_score,
            overheat_score=last.overheat_score, market_state=market_state, rating=rating, points=points,
            indicator_signals=_build_industry_indicator_signals(idx_ind),
        )

    import bisect as _bisect
    import pandas as _pd

    items: list[IndustryKdjResponse] = []
    for industry, sub in agg.groupby(level="industry"):
        sub = sub.droplevel("industry")
        items.append(_build_points(industry, sub))
    items.sort(key=lambda r: r.industry)

    resp = IndustryKdjAllResponse(latest_date=latest_str, days=days, items=items)
    _INDUSTRY_KDJ_CACHE.clear()
    _INDUSTRY_KDJ_CACHE[("__all__", days, latest_str)] = (_time.time(), resp)
    return resp


# ---------- 个股级技术评分（KDJ 机会分 + MACD/RSI/OBV/MA 趋势确认 - 过热扣分） ----------

_STOCK_KDJ_CACHE: dict = {}  # key: (code, days, latest) → (时间戳, StockKdjResponse)
_STOCK_KDJ_LATEST_CACHE: dict = {}  # key: latest → (时间戳, StockKdjLatestResponse)
_STOCK_KDJ_LATEST_INTRADAY_CACHE: dict = {}  # key: (完整日, 实时日期, 快照时间) → (时间戳, StockKdjLatestResponse)
_STOCK_KDJ_UNIVERSE_CACHE: dict = {}  # key: 完整日 → (时间戳, code tuple)
_STOCK_KDJ_CACHE_TTL = 1800
_STOCK_KDJ_POSTCLOSE_CACHE_TTL = 12 * 3600
_STOCK_KDJ_UNIVERSE_CACHE_TTL = 6 * 3600
_STOCK_KDJ_PCT_WINDOW = 250  # 分位窗口（交易日，近1年）


def _a_share_code_filter(alias: str = "") -> str:
    """A 股 6 位主格式代码过滤（stock_kdj_daily 不再包含港股）。"""
    col = f"{alias}.code" if alias else "code"
    return f"{col} GLOB '[0-9][0-9][0-9][0-9][0-9][0-9]'"


_STOCK_KDJ_INCREMENTAL_LOCK = threading.Lock()
_STOCK_KDJ_LATEST_LOCKS: dict[str, threading.Lock] = {}
_STOCK_KDJ_LATEST_LOCKS_GUARD = threading.Lock()
_STOCK_KDJ_PREWARM_LOCK = threading.Lock()
_STOCK_KDJ_PREWARMED_SIGNATURE: Optional[tuple[str, int]] = None
_STOCK_KDJ_PREWARMED_INTRADAY_SIGNATURE: Optional[tuple[str, str, str]] = None
_RECOMMEND_RULE_VERSION = 2
_RECOMMEND_MIN_SCORE = 60
_RECOMMEND_MIN_TREND_SCORE = 62
_RECOMMEND_MIN_OPPORTUNITY_SCORE = 50
_RECOMMEND_OVERHEAT_LIMIT = 50  # overheat_score 必须严格小于该值
_STOCK_SCORE_INPUTS_CACHE: dict = {}  # key: end_date → (时间戳, code → 评分输入/分项)
_STOCK_SCORE_INPUTS_TTL = 1800
_STOCK_SCORE_INPUTS_LOCK = threading.Lock()

_STOCK_DAILY_COMPLETE_RATIO = 0.98
_STOCK_DAILY_COMPLETE_LOOKBACK_DAYS = 20


def _stock_kdj_latest_lock(key: str) -> threading.Lock:
    """Return the per-key lock used to coalesce cold latest-score calculations."""
    with _STOCK_KDJ_LATEST_LOCKS_GUARD:
        lock = _STOCK_KDJ_LATEST_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _STOCK_KDJ_LATEST_LOCKS[key] = lock
        return lock


def _load_stock_score_inputs(db, end_date: str) -> dict[str, dict]:
    """批量读取每只 A 股截至 end_date 的趋势信号、趋势确认分与过热分。"""
    import time as _time
    from datetime import date as _dt_date
    from datetime import timedelta as _timedelta

    import pandas as _pd

    from src.technical_score import latest_technical_score_inputs_batch

    cached = _STOCK_SCORE_INPUTS_CACHE.get(end_date)
    if cached is not None and _time.time() - cached[0] < _STOCK_SCORE_INPUTS_TTL:
        return cached[1]
    with _STOCK_SCORE_INPUTS_LOCK:
        cached = _STOCK_SCORE_INPUTS_CACHE.get(end_date)
        if cached is not None and _time.time() - cached[0] < _STOCK_SCORE_INPUTS_TTL:
            return cached[1]
        try:
            start = (_dt_date.fromisoformat(str(end_date)) - _timedelta(days=300)).isoformat()
        except ValueError:
            return {}
        with db.get_session() as session:
            conn = session.connection()
            df = _pd.read_sql(
                text(f"""
                    SELECT code, date, close, volume FROM (
                        SELECT code, date, close, volume,
                               ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
                        FROM stock_daily
                        WHERE {_a_share_code_filter()} AND date >= :start AND date <= :end
                    ) t
                    WHERE rn <= 180
                    ORDER BY code, date
                """),
                conn,
                params={"start": start, "end": str(end_date)},
            )
            session.commit()
        inputs = latest_technical_score_inputs_batch(df)
        if len(_STOCK_SCORE_INPUTS_CACHE) > 12:
            _STOCK_SCORE_INPUTS_CACHE.clear()
        _STOCK_SCORE_INPUTS_CACHE[end_date] = (_time.time(), inputs)
        return inputs


def _load_stock_score_metrics_history(db, code: str, end_date: str):
    """读取单只个股截至 end_date 的逐日技术指标、趋势分与过热分。"""
    import pandas as _pd

    from src.technical_score import compute_technical_metrics

    with db.get_session() as session:
        conn = session.connection()
        df = _pd.read_sql(
            text("SELECT date, close, volume FROM stock_daily "
                 "WHERE code = :c AND date <= :e ORDER BY date"),
            conn,
            params={"c": code, "e": str(end_date)},
        )
        session.commit()
    return compute_technical_metrics(df)


def _technical_score_inputs_by_date(metrics_df) -> dict[str, dict]:
    """把逐日技术指标转为 ``weighted_technical_score`` 所需的分项输入。"""
    from src.technical_score import SCORE_INDICATOR_KEYS

    if metrics_df is None or metrics_df.empty:
        return {}
    return {
        str(row.date)[:10]: {
            "flags": {key: bool(getattr(row, key)) for key in SCORE_INDICATOR_KEYS},
            "trend_score": int(row.trend_score),
            "overheat_score": int(row.overheat_score),
        }
        for row in metrics_df.itertuples(index=False)
    }


def _a_stock_score_periods(code: str, end_date: str) -> dict[str, int]:
    """A 股逐日 v2 技术评分（读 stock_kdj_daily 与日线行情，不落库）。"""
    import pandas as _pd

    from src.stock_kdj import add_pctiles_and_score
    from src.storage import DatabaseManager
    from src.technical_score import weighted_technical_score

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        kdj = _pd.read_sql(
            text(
                "SELECT date, k, bias20, dist_high60, up_streak, dist_low60, down_streak "
                f"FROM stock_kdj_daily WHERE code = :c AND {_a_share_code_filter()} "
                "AND date <= :e ORDER BY date"
            ),
            conn,
            params={"c": code, "e": str(end_date)},
        )
        session.commit()
    if kdj.empty:
        return {}
    scored = add_pctiles_and_score(kdj, window=_STOCK_KDJ_PCT_WINDOW)
    inputs_by_date = _technical_score_inputs_by_date(
        _load_stock_score_metrics_history(db, code, end_date)
    )
    out: dict[str, int] = {}
    for base, dt in zip(scored["score"], scored["date"]):
        if base is None or _pd.isna(base):
            continue
        day = str(dt)[:10]
        out[day] = weighted_technical_score(base, inputs_by_date.get(day))
    return out


def _hk_stock_score_periods(code: str, end_date: str) -> dict[str, int]:
    """港股逐日 v2 技术评分（与港股通监控最新评分同源，按日线现算）。"""
    import pandas as _pd

    from src.stock_kdj import add_pctiles_and_score, compute_stock_kdj_signals_from_frame
    from src.storage import DatabaseManager
    from src.technical_score import compute_technical_metrics, weighted_technical_score

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        rows = conn.execute(
            text(
                "SELECT trade_date, close, high, low, volume FROM hk_stock_daily "
                "WHERE hk_code = :c AND trade_date <= :e ORDER BY trade_date"
            ),
            {"c": code, "e": str(end_date).replace("-", "")},
        ).fetchall()
        session.commit()
    if not rows:
        return {}

    raw = _pd.DataFrame(
        [tuple(r) for r in rows],
        columns=["trade_date", "close", "high", "low", "volume"],
    )
    raw["date"] = _pd.to_datetime(
        raw["trade_date"].astype(str).str.replace("-", "", regex=False),
        format="%Y%m%d",
        errors="coerce",
    )
    for col in ("close", "high", "low", "volume"):
        raw[col] = _pd.to_numeric(raw[col], errors="coerce")
    raw = raw.dropna(subset=["date", "close", "high", "low"])
    raw = raw[(raw["close"] > 0) & (raw["high"] > 0) & (raw["low"] > 0)]
    raw = raw.drop_duplicates("date", keep="last").sort_values("date").reset_index(drop=True)
    if raw.empty:
        return {}
    raw["date"] = raw["date"].dt.strftime("%Y-%m-%d")
    raw["volume"] = raw["volume"].fillna(0.0)

    price_frame = raw[["date", "close", "high", "low"]].copy()
    price_frame["code"] = "HK"
    signals = compute_stock_kdj_signals_from_frame(price_frame)
    if signals.empty:
        return {}
    scored = add_pctiles_and_score(signals, window=_STOCK_KDJ_PCT_WINDOW)
    inputs_by_date = _technical_score_inputs_by_date(
        compute_technical_metrics(raw[["date", "close", "volume"]])
    )
    out: dict[str, int] = {}
    for base, dt in zip(scored["score"], scored["date"]):
        if base is None or _pd.isna(base):
            continue
        day = str(dt)[:10]
        out[day] = weighted_technical_score(base, inputs_by_date.get(day))
    return out


_HK_KDJ_LOOKBACK_DAYS = 600


def _stock_kdj_code_identity(code: str) -> tuple[str, Optional[str]]:
    """解析 KDJ 查询代码：返回 (接口代码, 港股裸代码)；A 股裸代码为 None。"""
    raw = str(code or "").strip().upper()
    hk_suffix = raw.endswith(".HK")
    if hk_suffix:
        raw = raw[:-3]
    digits: Optional[str] = None
    if raw.startswith("HK") and raw[2:].isdigit() and 1 <= len(raw[2:]) <= 5:
        digits = raw[2:]
    elif hk_suffix and raw.isdigit() and 1 <= len(raw) <= 5:
        digits = raw
    elif raw.isdigit() and len(raw) == 5:
        digits = raw
    if digits is not None:
        digits = digits.zfill(5)
        return f"HK{digits}", digits
    return _norm_stock_code(code), None


def _hk_component_universe(db) -> tuple[str, dict[str, str]]:
    """最新港股通成分；返回 (成分日期, {HK00700: 名称})。"""
    with db.get_session() as session:
        conn = session.connection()
        comp_date = conn.execute(text("SELECT MAX(trade_date) FROM hk_ggt_component")).scalar()
        if not comp_date:
            session.commit()
            return "", {}
        rows = conn.execute(text(
            "SELECT hk_code, name FROM hk_ggt_component "
            "WHERE trade_date = :d ORDER BY hk_code"
        ), {"d": comp_date}).fetchall()
        session.commit()
    names: dict[str, str] = {}
    for hk_code, name in rows:
        raw = str(hk_code or "").strip().zfill(5)
        api_code = f"HK{raw}"
        names[api_code] = str(name).strip() if name else api_code
    return str(comp_date), names


def _load_hk_stock_bars(
    db,
    raw_codes: list[str],
    start_date: str,
    end_date: str,
) -> Any:
    """读取港股通标的 hk_stock_daily 日线，返回统一 ISO 日期与 HK+5 位代码。"""
    import pandas as _pd

    codes: list[str] = []
    for code in raw_codes:
        value = str(code or "").strip().upper()
        if value.startswith("HK"):
            value = value[2:]
        value = value.zfill(5)
        if value.isdigit():
            codes.append(value)
    codes = sorted(set(codes))
    if not codes:
        return _pd.DataFrame(columns=["code", "date", "open", "close", "high", "low", "volume"])

    start_compact = str(start_date).replace("-", "")[:8]
    end_compact = str(end_date).replace("-", "")[:8]
    rows: list[tuple] = []
    with db.get_session() as session:
        conn = session.connection()
        for offset in range(0, len(codes), 300):
            chunk = codes[offset:offset + 300]
            stmt = text(
                "SELECT hk_code, trade_date, open, close, high, low, volume "
                "FROM hk_stock_daily "
                "WHERE hk_code IN :codes AND trade_date >= :start AND trade_date <= :end "
                "ORDER BY hk_code, trade_date"
            ).bindparams(bindparam("codes", expanding=True))
            rows.extend(conn.execute(stmt, {
                "codes": chunk,
                "start": start_compact,
                "end": end_compact,
            }).fetchall())
        session.commit()

    if not rows:
        return _pd.DataFrame(columns=["code", "date", "open", "close", "high", "low", "volume"])
    raw = _pd.DataFrame(
        rows,
        columns=["hk_code", "trade_date", "open", "close", "high", "low", "volume"],
    )
    raw["trade_date"] = (
        raw["trade_date"].astype(str).str.replace("-", "", regex=False).str.slice(0, 8)
    )
    raw["date"] = _pd.to_datetime(raw["trade_date"], format="%Y%m%d", errors="coerce")
    for col in ("open", "close", "high", "low", "volume"):
        raw[col] = _pd.to_numeric(raw[col], errors="coerce")
    raw = raw.dropna(subset=["date", "close", "high", "low"])
    raw = raw[(raw["close"] > 0) & (raw["high"] > 0) & (raw["low"] > 0)].copy()
    if raw.empty:
        return _pd.DataFrame(columns=["code", "date", "open", "close", "high", "low", "volume"])
    raw["open"] = raw["open"].where(raw["open"] > 0, raw["close"])
    raw["volume"] = raw["volume"].fillna(0.0)
    raw["code"] = "HK" + raw["hk_code"].astype(str).str.zfill(5)
    raw["date"] = raw["date"].dt.strftime("%Y-%m-%d")
    raw = (
        raw[["code", "date", "open", "close", "high", "low", "volume"]]
        .drop_duplicates(["code", "date"], keep="last")
        .sort_values(["code", "date"])
        .reset_index(drop=True)
    )
    return raw


def _compute_hk_kdj_signals(bars) -> Any:
    """按 hk_stock_daily 日线计算港股 KDJ 原始信号（与 A 股同口径）。"""
    from src.stock_kdj import compute_stock_kdj_signals_from_frame

    if bars is None or bars.empty:
        return bars.iloc[0:0] if bars is not None else None
    return compute_stock_kdj_signals_from_frame(
        bars[["code", "date", "close", "high", "low"]]
    )


def _hk_stock_kdj_latest_items(db, end_date: str) -> list[StockKdjLatestItem]:
    """按 end_date 从 hk_stock_daily 计算当前港股通成分的最新评分。"""
    from src.technical_score import latest_technical_score_inputs_batch

    _comp_date, names = _hk_component_universe(db)
    if not names:
        return []
    raw_codes = [api_code[2:] for api_code in names]
    start_date = (
        date.fromisoformat(str(end_date)[:10]) - timedelta(days=_HK_KDJ_LOOKBACK_DAYS)
    ).isoformat()
    bars = _load_hk_stock_bars(db, raw_codes, start_date, str(end_date)[:10])
    if bars.empty:
        return []
    signals = _compute_hk_kdj_signals(bars)
    if signals is None or signals.empty:
        return []
    score_inputs = latest_technical_score_inputs_batch(
        bars[["code", "date", "close", "volume"]]
    )
    tail = signals.groupby("code", sort=False).tail(_STOCK_KDJ_PCT_WINDOW)
    return _stock_kdj_latest_items(tail, score_inputs)


def _hk_latest_trade_date_for_code(
    db, raw_code: str, end_date: Optional[str] = None
) -> Optional[str]:
    """返回港股 hk_stock_daily 中该代码截至 end_date 的最新交易日（ISO）。"""
    with db.get_session() as session:
        if end_date:
            value = session.connection().execute(text(
                "SELECT MAX(trade_date) FROM hk_stock_daily "
                "WHERE hk_code = :c AND trade_date <= :e"
            ), {"c": raw_code, "e": str(end_date).replace("-", "")[:8]}).scalar()
        else:
            value = session.connection().execute(text(
                "SELECT MAX(trade_date) FROM hk_stock_daily WHERE hk_code = :c"
            ), {"c": raw_code}).scalar()
        session.commit()
    if not value:
        return None
    digits = str(value).replace("-", "")[:8]
    if len(digits) != 8:
        return None
    return f"{digits[:4]}-{digits[4:6]}-{digits[6:]}"


def _hk_stock_kdj_detail(db, raw_code: str, end_date: str) -> Any:
    """港股单标的逐日 KDJ 明细（含近 250 日分位、技术评分与分项）。"""
    import pandas as _pd

    from src.stock_kdj import add_pctiles_and_score
    from src.technical_score import compute_technical_metrics, weighted_technical_score

    bars = _load_hk_stock_bars(db, [raw_code], "1990-01-01", end_date)
    if bars.empty:
        return _pd.DataFrame()
    signals = _compute_hk_kdj_signals(bars)
    if signals is None or signals.empty:
        return _pd.DataFrame()
    scored = add_pctiles_and_score(signals, window=_STOCK_KDJ_PCT_WINDOW)
    inputs_by_date = _technical_score_inputs_by_date(
        compute_technical_metrics(bars[["date", "close", "volume"]])
    )
    base_scores = scored["score"].tolist()
    days = [str(day)[:10] for day in scored["date"]]
    scored["opportunity_score"] = [
        None if _pd.isna(value) else int(round(float(value))) for value in base_scores
    ]
    scored["trend_score"] = [
        inputs_by_date.get(day, {}).get("trend_score") for day in days
    ]
    scored["overheat_score"] = [
        inputs_by_date.get(day, {}).get("overheat_score") for day in days
    ]
    scored["score"] = [
        None if _pd.isna(base) else weighted_technical_score(base, inputs_by_date.get(day))
        for base, day in zip(base_scores, days)
    ]
    return scored


def _load_hk_indicator_signals(
    db, raw_code: str, end_date: str
) -> Optional[StockIndicatorSignals]:
    """港股单标的 5 指标信号；失败时返回 None，不影响 KDJ 评分主体。"""
    try:
        from src.etf_flow_indicators import (
            build_indicator_signal_items,
            compute_etf_flow_indicator_signals,
        )

        start = (date.fromisoformat(end_date) - timedelta(days=420)).isoformat()
        bars = _load_hk_stock_bars(db, [raw_code], start, end_date)
        if bars.empty:
            return None
        frame = bars.tail(180)[["date", "open", "high", "low", "close", "volume"]].copy()
        signals = compute_etf_flow_indicator_signals(frame)
        return StockIndicatorSignals(
            date=str(frame["date"].iloc[-1]),
            items=build_indicator_signal_items(signals),
        )
    except Exception:  # noqa: BLE001 - optional indicator signals
        logger.warning("HK indicator signals unavailable for %s", raw_code, exc_info=True)
        return None


def _get_hk_stock_kdj_score_official(
    api_code: str,
    raw_code: str,
    days: int,
    *,
    target_date: Optional[str] = None,
) -> StockKdjResponse:
    """港股单股评分：从 hk_stock_daily 现算，不读取 A 股 stock_kdj_daily。"""
    import time as _time

    import pandas as _pd

    from src.stock_kdj import market_state_of, rating_of
    from src.storage import DatabaseManager

    db = DatabaseManager()
    end_date = _hk_latest_trade_date_for_code(db, raw_code, target_date)
    if not end_date:
        raise HTTPException(status_code=404, detail={
            "error": "not_found",
            "message": f"港股「{api_code}」无评分数据（未上市或窗口内无行情）",
        })
    cached = _STOCK_KDJ_CACHE.get((api_code, days, end_date))
    if cached is not None and _time.time() - cached[0] < _STOCK_KDJ_CACHE_TTL:
        return cached[1]

    scored = _hk_stock_kdj_detail(db, raw_code, end_date)
    if scored.empty:
        raise HTTPException(status_code=404, detail={
            "error": "not_found",
            "message": f"港股「{api_code}」无评分数据（未上市或窗口内无行情）",
        })

    def _v(value) -> Optional[float]:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return None
        return round(number, 2) if _pd.notna(number) and number == number else None

    def _i(value) -> Optional[int]:
        if value is None or value != value:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    n = min(days, len(scored))
    points: list[StockKdjPoint] = []
    for row in scored.tail(n).itertuples():
        points.append(StockKdjPoint(
            date=str(row.date)[:10],
            close=_v(row.close),
            score=_i(row.score),
            trend_score=_i(row.trend_score),
            opportunity_score=_i(row.opportunity_score),
            overheat_score=_i(row.overheat_score),
            risk_pct=_v(row.risk_pct),
            opp_pct=_v(row.opp_pct),
            k=_v(row.k), d=_v(row.d), j=_v(row.j),
            bias20=_v(row.bias20),
            dist_high60=_v(row.dist_high60), dist_low60=_v(row.dist_low60),
            up_streak=_i(row.up_streak), down_streak=_i(row.down_streak),
        ))
    last = points[-1]
    score = last.score or 50
    resp = StockKdjResponse(
        code=api_code,
        latest_date=last.date,
        score=score,
        trend_score=last.trend_score,
        opportunity_score=last.opportunity_score,
        overheat_score=last.overheat_score,
        risk_pct=last.risk_pct,
        opp_pct=last.opp_pct,
        market_state=market_state_of(last.risk_pct),
        rating=rating_of(score),
        points=points,
        indicator_signals=_load_hk_indicator_signals(db, raw_code, end_date),
    )
    _STOCK_KDJ_CACHE[(api_code, days, end_date)] = (_time.time(), resp)
    return resp


def _stock_score_periods(market: str, code: str, end_date: str) -> dict[str, int]:
    """返回个股逐日技术评分；仅用于机会风险叠加 tooltip。"""
    if market == "HK":
        return _hk_stock_score_periods(code, end_date)
    return _a_stock_score_periods(code, end_date)


def _recommend_rule_passes(
    score: int,
    base_score: int,
    inputs: Optional[dict],
    risk_t: float,
    risk_p: float,
    opp_t: float,
    opp_p: float,
) -> bool:
    """当日个股推荐规则 v2：机会/趋势确认/过热三分项 + KDJ 风险机会环比方向。"""
    return (
        score >= _RECOMMEND_MIN_SCORE
        and inputs is not None
        and int(inputs.get("trend_score", 0)) >= _RECOMMEND_MIN_TREND_SCORE
        and base_score >= _RECOMMEND_MIN_OPPORTUNITY_SCORE
        and int(inputs.get("overheat_score", 0)) < _RECOMMEND_OVERHEAT_LIMIT
        and risk_t > risk_p
        and opp_t < opp_p
    )


def _norm_stock_code(code: str) -> str:
    """'000001.SZ' / 'SZ000001' / '000001' → 6 位裸代码。"""
    c = str(code).strip().upper()
    if "." in c:
        c = c.split(".")[0]
    return c


def load_stock_indicator_signals_batch(
    db, codes: list[str], end_date: Optional[str] = None
) -> dict[str, StockIndicatorSignals]:
    """批量计算个股 5 指标信号（6 位裸码 → 信号），复用资金看板同一口径。

    单次查询每个代码截至 end_date 的最近 180 根 stock_daily OHLCV；无行情代码
    返回 5 项均为 None 的结构（前端展示为灰横线/数据不足）。
    """
    import pandas as _pd

    from src.etf_flow_indicators import (
        build_indicator_signal_items,
        compute_etf_flow_indicator_signals,
    )

    bare_codes = sorted({
        str(c or "").split(".")[0].strip()
        for c in codes
        if str(c or "").strip()
    })
    if not bare_codes:
        return {}
    out: dict[str, StockIndicatorSignals] = {
        code: StockIndicatorSignals(
            date=None,
            items=[StockIndicatorSignal(**it) for it in build_indicator_signal_items()],
        )
        for code in bare_codes
    }

    with db.get_session() as session:
        conn = session.connection()
        effective_date = end_date
        if not effective_date:
            effective_date = conn.execute(text(
                "SELECT MAX(date) FROM stock_daily "
                "WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK'"
            )).scalar()
        if not effective_date:
            session.commit()
            return out
        stmt = text("""
            SELECT code, date, open, high, low, close, volume
            FROM (
                SELECT code, date, open, high, low, close, volume,
                       ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
                FROM stock_daily
                WHERE code IN :codes AND date <= :d
            ) t
            WHERE rn <= 180
            ORDER BY code, date
        """).bindparams(bindparam("codes", expanding=True))
        df = _pd.read_sql(
            stmt,
            conn,
            params={"codes": bare_codes, "d": effective_date},
            parse_dates=["date"],
        )
        session.commit()
    if df.empty:
        return out
    for code, sub in df.groupby("code", sort=False):
        sub = sub.reset_index(drop=True)
        signals = compute_etf_flow_indicator_signals(sub)
        out[str(code).split(".")[0].strip()] = StockIndicatorSignals(
            date=str(sub["date"].iloc[-1])[:10],
            items=[StockIndicatorSignal(**it) for it in build_indicator_signal_items(signals)],
        )
    return out


def _load_stock_indicator_signals(db, code: str, end_date: str) -> Optional[StockIndicatorSignals]:
    """单只个股 5 指标信号（个股展开行等单股场景）。"""
    try:
        return load_stock_indicator_signals_batch(db, [code], end_date).get(
            str(code).split(".")[0].strip()
        )
    except Exception as exc:
        logger.warning("Failed to load stock indicator bars for %s: %s", code, exc)
        return None


class _AShareIntradaySnapshot(NamedTuple):
    trade_date: str
    official_date: str
    as_of: Optional[str]
    bars: Any


def _a_share_today_iso() -> str:
    """A 股当前自然日（Asia/Shanghai，YYYY-MM-DD）。"""
    from src.core.trading_calendar import get_market_now

    return get_market_now("cn").date().isoformat()


def _a_share_is_after_close() -> bool:
    """A 股是否已收盘并留出最后一轮扫描的落库时间。"""
    from src.core.trading_calendar import get_market_now

    now = get_market_now("cn")
    return (now.hour, now.minute) >= (15, 5)


def _stock_date_iso(value: Any) -> str:
    digits = "".join(ch for ch in str(value) if ch.isdigit())[:8]
    if len(digits) == 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:]}"
    return str(value)[:10]


class _AShareDailyCoverage(NamedTuple):
    latest_date: str
    is_complete: bool
    latest_complete_date: Optional[str]
    current_count: int
    baseline_count: int


def _a_share_daily_coverage(conn) -> Optional[_AShareDailyCoverage]:
    """判断 stock_daily 最新 A 股日线是否完整，并返回最近完整交易日。

    盘后同步会分批写入 stock_daily。不能只看 MAX(date)：只要第一只股票写入当日
    数据，最新日期就会变成当日。这里将当日覆盖数与最近 20 个交易日的最大覆盖数
    比较，达到 98% 才视为完整；否则继续使用最后一个完整交易日作为正式口径基线。
    """
    latest_raw = conn.execute(text(
        f"SELECT MAX(date) FROM stock_daily WHERE {_a_share_code_filter()}"
    )).scalar()
    if not latest_raw:
        return None
    latest_date = _stock_date_iso(latest_raw)
    count_sql = text(
        f"SELECT COUNT(DISTINCT code) FROM stock_daily "
        f"WHERE date = :d AND {_a_share_code_filter()}"
    )
    current_count = int(conn.execute(count_sql, {"d": latest_date}).scalar() or 0)

    prior_rows = conn.execute(text(f"""
        SELECT DISTINCT date FROM stock_daily
        WHERE {_a_share_code_filter()} AND date < :d
        ORDER BY date DESC LIMIT :n
    """), {"d": latest_date, "n": _STOCK_DAILY_COMPLETE_LOOKBACK_DAYS}).fetchall()
    prior_counts = []
    for (raw_date,) in prior_rows:
        d = _stock_date_iso(raw_date)
        count = int(conn.execute(count_sql, {"d": d}).scalar() or 0)
        if count > 0:
            prior_counts.append((d, count))

    baseline_count = max((count for _, count in prior_counts), default=0)
    if baseline_count <= 0:
        is_complete = current_count > 0
    else:
        is_complete = current_count >= baseline_count * _STOCK_DAILY_COMPLETE_RATIO

    latest_complete_date: Optional[str] = latest_date if is_complete else None
    if not is_complete and baseline_count > 0:
        threshold = baseline_count * _STOCK_DAILY_COMPLETE_RATIO
        latest_complete_date = next(
            (d for d, count in prior_counts if count >= threshold),
            None,
        )
    return _AShareDailyCoverage(
        latest_date=latest_date,
        is_complete=is_complete,
        latest_complete_date=latest_complete_date,
        current_count=current_count,
        baseline_count=baseline_count,
    )


def _a_share_intraday_snapshot(db) -> Optional[_AShareIntradaySnapshot]:
    """读取今日 A 股实时快照；最新日线不完整时沿用上一完整日作为基线。

    实时快照只用于临时评分，不写入 stock_daily / stock_kdj_daily。
    最新 stock_daily 日线达到覆盖阈值后才切换到正式日线口径；盘后部分写入的
    当日数据不会提前截断最后一次盘中快照。
    停牌、无成交（volume<=0）或 OHLC 无效的标的不会进入临时评分。
    """
    import pandas as _pd

    today = _a_share_today_iso()

    with db.get_session() as session:
        conn = session.connection()
        coverage = _a_share_daily_coverage(conn)
        latest_rt_raw = conn.execute(text("SELECT MAX(trade_date) FROM realtime_spot")).scalar()
        if coverage is None or not latest_rt_raw:
            session.commit()
            return None
        rt_date = _stock_date_iso(latest_rt_raw)
        if rt_date != today or rt_date < coverage.latest_date:
            session.commit()
            return None
        if coverage.is_complete and rt_date <= coverage.latest_date:
            session.commit()
            return None
        official_date = (
            coverage.latest_date if coverage.is_complete
            else coverage.latest_complete_date
        )
        if not official_date:
            session.commit()
            return None
        bars = _pd.read_sql(
            text(f"""
                SELECT code, open_price AS open, high, low, price AS close, volume
                FROM realtime_spot
                WHERE trade_date = :d
                  AND {_a_share_code_filter()}
                  AND open_price > 0 AND high > 0 AND low > 0 AND price > 0
                  AND volume > 0
            """),
            conn,
            params={"d": latest_rt_raw},
        )
        as_of = conn.execute(
            text("SELECT MAX(updated_at) FROM realtime_spot WHERE trade_date = :d"),
            {"d": latest_rt_raw},
        ).scalar()
        session.commit()

    if bars.empty:
        return None
    bars["code"] = bars["code"].astype(str).str.strip()
    bars = bars[bars["code"].str.fullmatch(r"\d{6}", na=False)].copy()
    if bars.empty:
        return None
    bars["date"] = rt_date
    return _AShareIntradaySnapshot(
        trade_date=rt_date,
        official_date=str(official_date),
        as_of=str(as_of) if as_of is not None else None,
        bars=bars,
    )


def _load_recent_a_daily_bars(
    db, end_date: str, *, code: Optional[str] = None, limit: int = 180
):
    """取截至 end_date 的最近 N 根 A 股日线（供当日临时 KDJ/指标延展）。"""
    import pandas as _pd
    from datetime import timedelta as _td

    start = (date.fromisoformat(str(end_date)) - _td(days=420)).isoformat()
    params: dict[str, Any] = {"start": start, "end": str(end_date), "limit": limit}
    code_filter = ""
    if code:
        params["code"] = str(code)
        code_filter = "\n              AND code = :code"
    sql = text(f"""
        SELECT code, date, close, high, low, volume
        FROM (
            SELECT code, date, close, high, low, volume,
                   ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
            FROM stock_daily
            WHERE {_a_share_code_filter()}
              AND date >= :start AND date <= :end
              AND close > 0 AND high > 0 AND low > 0
              {code_filter}
        ) t
        WHERE rn <= :limit
        ORDER BY code, date
    """)
    with db.get_session() as session:
        df = _pd.read_sql(sql, session.connection(), params=params)
        session.commit()
    return df


def _compute_intraday_signal_inputs(
    db,
    snapshot: _AShareIntradaySnapshot,
    *,
    code: Optional[str] = None,
):
    """用截至上一完整交易日的日线 + 今日实时价，计算今日临时 KDJ 行与趋势输入。"""
    import pandas as _pd

    from src.stock_kdj import compute_stock_kdj_signals_from_frame
    from src.technical_score import latest_technical_score_inputs_batch

    bars = snapshot.bars
    if code is not None:
        bars = bars[bars["code"].astype(str) == str(code)]
    if bars.empty:
        return _pd.DataFrame(), {}
    raw = _load_recent_a_daily_bars(db, snapshot.official_date, code=str(code) if code else None)
    if raw.empty:
        return _pd.DataFrame(), {}
    raw = raw.copy()
    raw["code"] = raw["code"].astype(str).str.strip()
    raw["date"] = raw["date"].astype(str).str[:10]
    bar_codes = set(bars["code"].astype(str))
    raw = raw[raw["code"].isin(bar_codes)]
    if raw.empty:
        return _pd.DataFrame(), {}
    today = bars[["code", "date", "close", "high", "low", "volume"]].copy()
    today["code"] = today["code"].astype(str)
    today["date"] = snapshot.trade_date
    full = _pd.concat(
        [raw[["code", "date", "close", "high", "low", "volume"]], today],
        ignore_index=True,
    )
    full = (
        full.drop_duplicates(["code", "date"], keep="last")
        .sort_values(["code", "date"])
        .reset_index(drop=True)
    )
    signals = compute_stock_kdj_signals_from_frame(
        full[["code", "date", "close", "high", "low"]]
    )
    if signals.empty:
        return _pd.DataFrame(), {}
    signals["date"] = signals["date"].astype(str).str[:10]
    today_signals = signals[signals["date"] == snapshot.trade_date].copy()
    if today_signals.empty:
        return today_signals, {}
    inputs = latest_technical_score_inputs_batch(full[["code", "date", "close", "volume"]])
    today_codes = set(today_signals["code"].astype(str))
    inputs = {str(k): v for k, v in inputs.items() if str(k) in today_codes}
    return today_signals, inputs


def _stock_kdj_latest_items(tail, score_inputs: dict) -> list[StockKdjLatestItem]:
    """对每只股票近 250 个交易日窗口取最新分位，组装批量评分行。"""
    from src.stock_kdj import rating_of
    from src.technical_score import weighted_technical_score

    if tail.empty:
        return []
    work = tail.copy()
    for col in ("k", "bias20", "dist_high60", "up_streak", "dist_low60", "down_streak"):
        work[f"_p_{col}"] = work.groupby("code", sort=False)[col].rank(pct=True) * 100
    last = work.groupby("code", sort=False).tail(1).set_index("code")

    def _ok(v) -> bool:
        return v is not None and v == v

    items: list[StockKdjLatestItem] = []
    for code, row in last.iterrows():
        kp = row["_p_k"]
        if not _ok(kp):
            continue
        bp, dp, up = row["_p_bias20"], row["_p_dist_high60"], row["_p_up_streak"]
        lp, dsp = row["_p_dist_low60"], row["_p_down_streak"]
        vals_r = [p for p in (kp, bp, dp, up) if _ok(p)]
        vals_o = [p for p in ((100 - kp), (100 - lp) if _ok(lp) else None, dsp) if _ok(p)]
        if not vals_r or not vals_o:
            continue
        risk = round(sum(vals_r) / len(vals_r), 1)
        opp = round(sum(vals_o) / len(vals_o), 1)
        base_score = int(max(0, min(100, round(50 + (opp - risk) / 2))))
        inputs = score_inputs.get(str(code))
        score = weighted_technical_score(base_score, inputs)
        items.append(StockKdjLatestItem(
            code=str(code),
            score=score,
            trend_score=inputs["trend_score"] if inputs else None,
            opportunity_score=base_score,
            overheat_score=inputs["overheat_score"] if inputs else None,
            risk_pct=risk,
            opp_pct=opp,
            rating=rating_of(score),
        ))
    return items


def _stock_kdj_incremental(db, target_date: Optional[str] = None) -> str:
    """串行执行 KDJ 增量补算，避免并发请求重复写入同一批缺失个股。"""
    with _STOCK_KDJ_INCREMENTAL_LOCK:
        return _stock_kdj_incremental_locked(db, target_date=target_date)


def _stock_kdj_incremental_locked(db, target_date: Optional[str] = None) -> str:
    """确保 stock_kdj_daily 补到目标交易日，返回该日期。

    最新 KDJ 日可能因 stock_daily 分批落库被只写入部分个股；仅比较 MAX(date)
    会把残缺日误判为已补齐。另有停牌数日后在最新交易日复牌的个股，其上一 KDJ
    交易日并无记录，因此按“当日有行情但当日无 KDJ”对比全部个股并补算。
    未指定 target_date 时沿用全局最新 stock_daily 日期；盘中临时口径只补最后
    完整交易日，避免当日部分写入提前触发正式日数据重算。
    """
    from datetime import timedelta as _timedelta

    import pandas as _pd

    from src.stock_kdj import compute_stock_kdj_signals, ensure_stock_kdj_table, write_stock_kdj_rows
    global _STOCK_KDJ_PREWARMED_SIGNATURE, _STOCK_KDJ_PREWARMED_INTRADAY_SIGNATURE

    with db.get_session() as session:
        conn = session.connection()
        ensure_stock_kdj_table(conn)
        if target_date:
            latest_str = str(target_date)[:10]
        else:
            latest_str = conn.execute(text(
                f"SELECT MAX(date) FROM stock_daily WHERE {_a_share_code_filter()}"
            )).scalar()
        if not latest_str:
            raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "stock_daily 无数据"})
        have_str = conn.execute(text(
            f"SELECT MAX(date) FROM stock_kdj_daily WHERE {_a_share_code_filter()}"
        )).scalar()
        session.commit()
    latest_str = str(latest_str)

    # 表空：兜底算近 2 年
    if have_str is None:
        win_start = (date.fromisoformat(latest_str) - _timedelta(days=760)).isoformat()
        with db.get_session() as session:
            conn = session.connection()
            df = compute_stock_kdj_signals(conn, win_start, latest_str)
            write_stock_kdj_rows(conn, df)
            session.commit()
        return latest_str

    have_str = str(have_str)
    if have_str > latest_str:
        return latest_str

    gap_days = (date.fromisoformat(latest_str) - date.fromisoformat(have_str)).days
    win_start = (date.fromisoformat(have_str) - _timedelta(days=gap_days + 130)).isoformat()

    # 检查表内最新 KDJ 日与当日行情相比的全部缺失个股（分批写入修复 + 停牌复牌）
    missing_codes: set[str] = set()
    with db.get_session() as session:
        conn = session.connection()
        rows = conn.execute(text(f"""
            SELECT DISTINCT d.code FROM stock_daily d
            WHERE d.date = :have
              AND {_a_share_code_filter('d')}
              AND d.close > 0 AND d.high > 0 AND d.low > 0
              AND NOT EXISTS (
                  SELECT 1 FROM stock_kdj_daily k
                  WHERE k.code = d.code AND k.date = :have
              )
              AND (
                  SELECT COUNT(*) FROM stock_daily s
                  WHERE s.code = d.code
                    AND s.date >= :ws AND s.date <= :have
                    AND s.close > 0 AND s.high > 0 AND s.low > 0
              ) >= 9
        """), {"have": have_str, "ws": win_start}).fetchall()
        missing_codes = {str(r[0]) for r in rows}
        session.commit()

    need_new = have_str < latest_str
    if not need_new and not missing_codes:
        return latest_str

    # 缺失区间 + 预热窗口增量补算；无新交易日时只计算缺失个股
    with db.get_session() as session:
        conn = session.connection()
        df = (
            compute_stock_kdj_signals(conn, win_start, latest_str)
            if need_new
            else compute_stock_kdj_signals(conn, win_start, latest_str, codes=sorted(missing_codes))
        )
        have_ts = _pd.Timestamp(have_str)
        parts = []
        if missing_codes:
            rep = df[(df["date"] == have_ts) & (df["code"].isin(missing_codes))]
            if not rep.empty:
                parts.append(rep)
        if need_new:
            new_rows = df[df["date"] > have_ts]
            if not new_rows.empty:
                parts.append(new_rows)
        patched = _pd.concat(parts) if len(parts) > 1 else (parts[0] if parts else df.iloc[0:0])
        n = write_stock_kdj_rows(conn, patched)
        session.commit()
    if n:
        _STOCK_KDJ_CACHE.clear()
        _STOCK_KDJ_LATEST_CACHE.clear()
        _STOCK_KDJ_LATEST_INTRADAY_CACHE.clear()
        _STOCK_KDJ_UNIVERSE_CACHE.clear()
        _STOCK_SCORE_INPUTS_CACHE.clear()
        _STOCK_KDJ_PREWARMED_SIGNATURE = None
        _STOCK_KDJ_PREWARMED_INTRADAY_SIGNATURE = None
    return latest_str


def _get_stock_kdj_score_official(
    code: str,
    days: int,
    *,
    target_date: Optional[str] = None,
) -> StockKdjResponse:
    """单只个股截至指定交易日的评分（A 股读 KDJ 表，港股读 hk_stock_daily 现算）。"""
    api_code, hk_raw = _stock_kdj_code_identity(code)
    if hk_raw is not None:
        return _get_hk_stock_kdj_score_official(
            api_code, hk_raw, days, target_date=target_date,
        )

    import math as _math
    import time as _time

    import pandas as _pd

    from src.stock_kdj import (
        add_pctiles_and_score,
        market_state_of,
        rating_of,
    )
    from src.technical_score import (
        SCORE_INDICATOR_KEYS,
        weighted_technical_score,
    )
    from src.storage import DatabaseManager

    code = api_code
    db = DatabaseManager()
    latest_str = _stock_kdj_incremental(db, target_date=target_date)

    cached = _STOCK_KDJ_CACHE.get((code, days, latest_str))
    if cached is not None and _time.time() - cached[0] < _STOCK_KDJ_CACHE_TTL:
        return cached[1]

    with db.get_session() as session:
        conn = session.connection()
        df = _pd.read_sql(
            text(
                "SELECT * FROM stock_kdj_daily "
                f"WHERE code = :c AND {_a_share_code_filter()} AND date <= :e ORDER BY date"
            ),
            conn,
            params={"c": code, "e": latest_str},
            parse_dates=["date"],
        )
        session.commit()
    if df.empty:
        raise HTTPException(status_code=404, detail={"error": "not_found",
            "message": f"个股「{code}」无评分数据（未上市或窗口内无行情）"})

    scored = add_pctiles_and_score(df, window=_STOCK_KDJ_PCT_WINDOW)
    # 按 v2 公式合成：80% 机会分 + 20% 趋势确认分 - 10% 过热分
    metrics_df = _load_stock_score_metrics_history(db, code, latest_str)
    inputs_by_date = {
        str(row.date)[:10]: {
            "flags": {key: bool(getattr(row, key)) for key in SCORE_INDICATOR_KEYS},
            "trend_score": int(row.trend_score),
            "overheat_score": int(row.overheat_score),
        }
        for row in metrics_df.itertuples(index=False)
    } if not metrics_df.empty else {}
    scored["opportunity_score"] = [
        None if _pd.isna(base) else int(round(float(base)))
        for base in scored["score"]
    ]
    scored["trend_score"] = [
        inputs_by_date.get(str(dt)[:10], {}).get("trend_score")
        for dt in scored["date"]
    ]
    scored["overheat_score"] = [
        inputs_by_date.get(str(dt)[:10], {}).get("overheat_score")
        for dt in scored["date"]
    ]
    scored["score"] = [
        base if _pd.isna(base) else weighted_technical_score(
            base, inputs_by_date.get(str(dt)[:10])
        )
        for base, dt in zip(scored["score"], scored["date"])
    ]
    n = min(days, len(scored))
    sub = scored.tail(n)

    def _v(v) -> float | None:
        try:
            fv = float(v)
        except (TypeError, ValueError):
            return None
        return round(fv, 2) if _math.isfinite(fv) else None

    def _i(v) -> int | None:
        try:
            return int(v)
        except (TypeError, ValueError):
            return None

    points: list[StockKdjPoint] = []
    for row in sub.itertuples():
        sc = _i(row.score) if row.score == row.score else None
        points.append(StockKdjPoint(
            date=str(row.date)[:10],
            close=_v(row.close),
            score=sc,
            trend_score=_i(row.trend_score) if row.trend_score == row.trend_score else None,
            opportunity_score=(
                _i(row.opportunity_score) if row.opportunity_score == row.opportunity_score else None
            ),
            overheat_score=(
                _i(row.overheat_score) if row.overheat_score == row.overheat_score else None
            ),
            risk_pct=_v(row.risk_pct),
            opp_pct=_v(row.opp_pct),
            k=_v(row.k), d=_v(row.d), j=_v(row.j),
            bias20=_v(row.bias20),
            dist_high60=_v(row.dist_high60), dist_low60=_v(row.dist_low60),
            up_streak=_i(row.up_streak), down_streak=_i(row.down_streak),
        ))

    last = points[-1]
    score = last.score or 50
    resp = StockKdjResponse(
        code=code,
        latest_date=last.date,
        score=score,
        trend_score=last.trend_score,
        opportunity_score=last.opportunity_score,
        overheat_score=last.overheat_score,
        risk_pct=last.risk_pct,
        opp_pct=last.opp_pct,
        market_state=market_state_of(last.risk_pct),
        rating=rating_of(score),
        points=points,
        indicator_signals=_load_stock_indicator_signals(db, code, latest_str),
    )
    _STOCK_KDJ_CACHE.clear()
    _STOCK_KDJ_CACHE[(code, days, latest_str)] = (_time.time(), resp)
    return resp


def _get_stock_kdj_score_intraday(
    db,
    official: StockKdjResponse,
    snapshot: _AShareIntradaySnapshot,
    days: int,
) -> Optional[StockKdjResponse]:
    """给单只个股官方评分序列追加今日盘中临时点。"""
    import math as _math

    import pandas as _pd

    from src.stock_kdj import add_pctiles_and_score, market_state_of, rating_of
    from src.technical_score import weighted_technical_score

    code = official.code
    today_signals, score_inputs = _compute_intraday_signal_inputs(db, snapshot, code=code)
    if today_signals.empty:
        return None
    today_row = today_signals.iloc[-1]

    with db.get_session() as session:
        conn = session.connection()
        hist = _pd.read_sql(
            text(f"""
                SELECT date, k, bias20, dist_high60, dist_low60, up_streak, down_streak
                FROM stock_kdj_daily
                WHERE code = :c AND {_a_share_code_filter()} AND date < :e
                ORDER BY date DESC LIMIT 250
            """),
            conn,
            params={"c": code, "e": snapshot.trade_date},
        )
        session.commit()
    if hist.empty:
        return None
    hist["date"] = hist["date"].astype(str).str[:10]
    cols = ["date", "k", "bias20", "dist_high60", "dist_low60", "up_streak", "down_streak"]
    today_hist = _pd.DataFrame([{col: today_row[col] for col in cols}])
    today_hist["date"] = snapshot.trade_date
    combined = _pd.concat([hist[cols], today_hist], ignore_index=True)
    combined = combined.drop_duplicates("date", keep="last").sort_values("date")
    scored = add_pctiles_and_score(combined, window=_STOCK_KDJ_PCT_WINDOW)
    if scored.empty or _pd.isna(scored.iloc[-1]["score"]):
        return None
    last_scored = scored.iloc[-1]
    risk_pct = round(float(last_scored["risk_pct"]), 1)
    opp_pct = round(float(last_scored["opp_pct"]), 1)
    base_score = int(round(float(last_scored["score"])))

    inputs = score_inputs.get(code)
    score = weighted_technical_score(base_score, inputs)

    def _v(v) -> float | None:
        try:
            fv = float(v)
        except (TypeError, ValueError):
            return None
        return round(fv, 2) if _math.isfinite(fv) else None

    def _i(v) -> int | None:
        try:
            return int(v)
        except (TypeError, ValueError):
            return None

    point = StockKdjPoint(
        date=snapshot.trade_date,
        close=_v(today_row["close"]),
        score=score,
        trend_score=inputs["trend_score"] if inputs else None,
        opportunity_score=base_score,
        overheat_score=inputs["overheat_score"] if inputs else None,
        risk_pct=risk_pct,
        opp_pct=opp_pct,
        k=_v(today_row["k"]),
        d=_v(today_row["d"]),
        j=_v(today_row["j"]),
        bias20=_v(today_row["bias20"]),
        dist_high60=_v(today_row["dist_high60"]),
        dist_low60=_v(today_row["dist_low60"]),
        up_streak=_i(today_row["up_streak"]),
        down_streak=_i(today_row["down_streak"]),
    )
    points = [pt for pt in official.points if pt.date < snapshot.trade_date]
    points.append(point)
    if len(points) > days:
        points = points[-days:]
    return official.model_copy(update={
        "latest_date": snapshot.trade_date,
        "score": score,
        "trend_score": point.trend_score,
        "opportunity_score": base_score,
        "overheat_score": point.overheat_score,
        "risk_pct": risk_pct,
        "opp_pct": opp_pct,
        "market_state": market_state_of(risk_pct),
        "rating": rating_of(score),
        "points": points,
        "is_intraday": True,
        "as_of": snapshot.as_of,
    })


@router.get(
    "/stock-kdj-score",
    response_model=StockKdjResponse,
    responses={404: {"model": ErrorResponse}, 500: {"model": ErrorResponse}},
    summary="A股/港股单股技术评分（机会 80% + 趋势确认 20% - 过热扣分）",
)
def get_stock_kdj_score(
    code: str = Query(..., min_length=5, max_length=12, description="A 股代码（000001 / 000001.SZ）或港股代码（HK00700 / 00700.HK）"),
    days: int = Query(250, ge=30, le=750, description="返回序列长度（交易日）"),
    include_intraday: bool = False,
) -> StockKdjResponse:
    _api_code, hk_raw = _stock_kdj_code_identity(code)
    if hk_raw is not None:
        return _get_stock_kdj_score_official(code, days)
    if include_intraday:
        try:
            from src.storage import DatabaseManager

            db = DatabaseManager()
            snapshot = _a_share_intraday_snapshot(db)
            if snapshot is not None:
                base = _get_stock_kdj_score_official(
                    code, days, target_date=snapshot.official_date,
                )
                intraday = _get_stock_kdj_score_intraday(db, base, snapshot, days)
                if intraday is not None:
                    return intraday
        except Exception as exc:
            logger.warning("Intraday score unavailable for %s, using daily bars: %s", code, exc)
    return _get_stock_kdj_score_official(code, days)


def _get_stock_kdj_scores_latest_official(db, latest_str: str) -> StockKdjLatestResponse:
    """A 股 + 当前港股通成分最新评分（官方日线口径，带缓存；同日期并发请求只算一次）。

    港股不读 stock_kdj_daily，按 hk_stock_daily 日线截断到同一个 latest_str 计算。
    """
    import time as _time
    from datetime import timedelta as _timedelta

    import pandas as _pd

    cached = _STOCK_KDJ_LATEST_CACHE.get(latest_str)
    if cached is not None and _time.time() - cached[0] < _STOCK_KDJ_CACHE_TTL:
        return cached[1]

    with _stock_kdj_latest_lock(latest_str):
        cached = _STOCK_KDJ_LATEST_CACHE.get(latest_str)
        if cached is not None and _time.time() - cached[0] < _STOCK_KDJ_CACHE_TTL:
            return cached[1]

        # 窗口起点：近 250 交易日（约 400 自然日，多取无害）
        cutoff = (date.fromisoformat(latest_str) - _timedelta(days=430)).isoformat()
        with db.get_session() as session:
            conn = session.connection()
            df = _pd.read_sql(
                text(f"""
                    SELECT code, date, k, bias20, dist_high60, dist_low60, up_streak, down_streak
                    FROM stock_kdj_daily
                    WHERE {_a_share_code_filter()} AND date >= :ws ORDER BY code, date
                """),
                conn,
                params={"ws": cutoff},
            )
            session.commit()
        if df.empty:
            raise HTTPException(
                status_code=500,
                detail={"error": "internal_error", "message": "stock_kdj_daily 无数据"},
            )
        df = df.sort_values(["code", "date"])
        tail = df.groupby("code", sort=False).tail(_STOCK_KDJ_PCT_WINDOW)
        score_inputs = _load_stock_score_inputs(db, latest_str)
        items = _stock_kdj_latest_items(tail, score_inputs)
        try:
            items = items + _hk_stock_kdj_latest_items(db, latest_str)
        except Exception:  # noqa: BLE001 - HK data failure must not break A-share scores
            logger.warning("HK KDJ latest scores unavailable for %s", latest_str, exc_info=True)
        resp = StockKdjLatestResponse(latest_date=latest_str, total=len(items), items=items)
        _STOCK_KDJ_LATEST_CACHE.clear()
        _STOCK_KDJ_LATEST_CACHE[latest_str] = (_time.time(), resp)
        return resp


def _stock_kdj_universe_codes(db, end_date: str) -> tuple[str, ...]:
    """返回该完整交易日前后 KDJ 历史中出现的代码全集，避免临时口径缩表。"""
    import time as _time
    from datetime import timedelta as _timedelta

    cached = _STOCK_KDJ_UNIVERSE_CACHE.get(end_date)
    if cached is not None and _time.time() - cached[0] < _STOCK_KDJ_UNIVERSE_CACHE_TTL:
        return cached[1]
    window_start = (date.fromisoformat(end_date) - _timedelta(days=430)).isoformat()
    with db.get_session() as session:
        conn = session.connection()
        rows = conn.execute(
            text(f"""
                SELECT DISTINCT code FROM stock_kdj_daily
                WHERE {_a_share_code_filter()} AND date >= :ws AND date <= :we
            """),
            {"ws": window_start, "we": end_date},
        ).scalars().all()
        session.commit()
    codes = tuple(sorted({
        str(code).strip() for code in rows
        if code is not None and str(code).strip()
    }))
    if len(_STOCK_KDJ_UNIVERSE_CACHE) > 12:
        _STOCK_KDJ_UNIVERSE_CACHE.clear()
    _STOCK_KDJ_UNIVERSE_CACHE[end_date] = (_time.time(), codes)
    return codes


def _get_stock_kdj_scores_latest_intraday(
    db,
    snapshot: _AShareIntradaySnapshot,
) -> Optional[StockKdjLatestResponse]:
    """读取或生成最新快照的临时评分；同一完整日的并发冷计算只执行一次。"""
    import time as _time

    cache_key = (snapshot.official_date, snapshot.trade_date, snapshot.as_of or "")
    ttl = (
        _STOCK_KDJ_POSTCLOSE_CACHE_TTL
        if _a_share_is_after_close()
        else _STOCK_KDJ_CACHE_TTL
    )
    cached = _STOCK_KDJ_LATEST_INTRADAY_CACHE.get(cache_key)
    if cached is not None and _time.time() - cached[0] < ttl:
        return cached[1]

    with _stock_kdj_latest_lock(snapshot.official_date):
        cached = _STOCK_KDJ_LATEST_INTRADAY_CACHE.get(cache_key)
        if cached is not None and _time.time() - cached[0] < ttl:
            return cached[1]
        resp = _compute_stock_kdj_scores_latest_intraday(db, snapshot)
        if resp is None:
            return None
        _STOCK_KDJ_LATEST_INTRADAY_CACHE.clear()
        _STOCK_KDJ_LATEST_INTRADAY_CACHE[cache_key] = (_time.time(), resp)
        return resp


def _compute_stock_kdj_scores_latest_intraday(
    db,
    snapshot: _AShareIntradaySnapshot,
) -> Optional[StockKdjLatestResponse]:
    """用实时快照和最后一个完整交易日延展 KDJ，生成全市场临时评分。"""
    from datetime import timedelta as _timedelta

    import pandas as _pd

    # 仅补齐临时口径依赖的“最后一个完整交易日”；当日部分日线不参与计算。
    _stock_kdj_incremental(db, target_date=snapshot.official_date)

    today_signals, score_inputs = _compute_intraday_signal_inputs(db, snapshot)
    if today_signals.empty:
        return None
    today_codes = set(today_signals["code"].astype(str))

    cutoff = (date.fromisoformat(snapshot.official_date) - _timedelta(days=430)).isoformat()
    with db.get_session() as session:
        conn = session.connection()
        hist = _pd.read_sql(
            text(f"""
                SELECT code, date, k, bias20, dist_high60, dist_low60, up_streak, down_streak
                FROM stock_kdj_daily
                WHERE {_a_share_code_filter()} AND date >= :ws ORDER BY code, date
            """),
            conn,
            params={"ws": cutoff},
        )
        session.commit()
    if hist.empty:
        return None
    hist = hist[hist["code"].astype(str).isin(today_codes)].copy()
    if hist.empty:
        return None
    hist["date"] = hist["date"].astype(str).str[:10]
    today_signals["date"] = snapshot.trade_date
    signal_cols = [
        "code", "date", "k", "bias20", "dist_high60", "dist_low60", "up_streak", "down_streak"
    ]
    combined = _pd.concat([hist[signal_cols], today_signals[signal_cols]], ignore_index=True)
    combined = (
        combined.drop_duplicates(["code", "date"], keep="last")
        .sort_values(["code", "date"])
        .reset_index(drop=True)
    )
    tail = combined.groupby("code", sort=False).tail(_STOCK_KDJ_PCT_WINDOW)
    items = _stock_kdj_latest_items(tail, score_inputs)
    if not items:
        return None

    provisional = {item.code: item for item in items}
    merged: list[StockKdjLatestItem] = []
    for code in _stock_kdj_universe_codes(db, snapshot.official_date):
        merged.append(provisional.pop(code, None) or StockKdjLatestItem(code=code))
    merged.extend(provisional.values())
    try:
        merged.extend(_hk_stock_kdj_latest_items(db, snapshot.official_date))
    except Exception:  # noqa: BLE001 - HK data failure must not break A-share scores
        logger.warning(
            "HK KDJ latest scores unavailable for %s", snapshot.official_date, exc_info=True
        )

    return StockKdjLatestResponse(
        latest_date=snapshot.trade_date,
        total=sum(1 for item in merged if item.score is not None),
        items=merged,
        is_intraday=True,
        as_of=snapshot.as_of,
    )


@router.get(
    "/stock-kdj-scores-latest",
    response_model=StockKdjLatestResponse,
    responses={500: {"model": ErrorResponse}},
    summary="A股+当前港股通成份最新日批量技术评分",
)
def get_stock_kdj_scores_latest(
    include_intraday: bool = False,
) -> StockKdjLatestResponse:
    """A 股读 stock_kdj_daily，港股通按 hk_stock_daily 截断到同一最新交易日计算。"""
    from src.storage import DatabaseManager

    db = DatabaseManager()
    if include_intraday:
        try:
            snapshot = _a_share_intraday_snapshot(db)
            if snapshot is not None:
                intraday = _get_stock_kdj_scores_latest_intraday(db, snapshot)
                if intraday is not None:
                    return intraday
        except Exception as exc:
            logger.warning("Intraday A-share scores unavailable, using daily bars: %s", exc)
    latest_str = _stock_kdj_incremental(db)
    return _get_stock_kdj_scores_latest_official(db, latest_str)


def prewarm_stock_kdj_scores_cache() -> bool:
    """盘后预热评分缓存：日线完整时预热正式口径，否则预热最后实时快照口径。

    由 API 进程的定时任务调用。今日日线覆盖达到阈值后预热正式评分；尚未达到
    阈值且已收盘时，预热最后一次实时扫描快照，避免首次打开个股全量等待全市场
    临时评分计算。
    """
    global _STOCK_KDJ_PREWARMED_SIGNATURE, _STOCK_KDJ_PREWARMED_INTRADAY_SIGNATURE

    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        coverage = _a_share_daily_coverage(session.connection())
        session.commit()

    if (
        coverage is not None
        and coverage.is_complete
        and coverage.latest_date == _a_share_today_iso()
    ):
        signature = (coverage.latest_date, coverage.current_count)
        with _STOCK_KDJ_PREWARM_LOCK:
            if signature == _STOCK_KDJ_PREWARMED_SIGNATURE:
                return False
            latest_str = _stock_kdj_incremental(db, target_date=coverage.latest_date)
            _get_stock_kdj_scores_latest_official(db, latest_str)
            _STOCK_KDJ_PREWARMED_SIGNATURE = signature
        logger.info(
            "Prewarmed latest A-share KDJ score cache for %s (%d stocks)",
            coverage.latest_date,
            coverage.current_count,
        )
        return True

    if not _a_share_is_after_close():
        return False
    snapshot = _a_share_intraday_snapshot(db)
    if snapshot is None:
        return False
    signature = (snapshot.official_date, snapshot.trade_date, snapshot.as_of or "")
    with _STOCK_KDJ_PREWARM_LOCK:
        if signature == _STOCK_KDJ_PREWARMED_INTRADAY_SIGNATURE:
            return False
        resp = _get_stock_kdj_scores_latest_intraday(db, snapshot)
        if resp is None:
            return False
        _STOCK_KDJ_PREWARMED_INTRADAY_SIGNATURE = signature
    logger.info(
        "Prewarmed last intraday A-share KDJ score cache for %s (snapshot %s)",
        snapshot.trade_date,
        snapshot.as_of,
    )
    return True


_STOCK_KDJ_RECOMMEND_CACHE: dict = {}  # key: latest → (时间戳, StockKdjRecommendResponse)


def _recommend_items_from_kdj_frame(
    df,
    ind_map: dict[str, str],
    score_inputs: dict[str, dict],
    name_resolver,
    anchor_eff: str,
    latest_str: str,
) -> list[StockKdjRecommendItem]:
    """对已加载的逐日 KDJ 数据执行推荐筛选；A 股与港股共用同一规则。"""
    from src.stock_kdj import rating_of
    from src.technical_score import weighted_technical_score

    df_hist = df[df["date"] <= anchor_eff].sort_values(["code", "date"])
    tail = df_hist.groupby("code", sort=False).tail(_STOCK_KDJ_PCT_WINDOW)
    for col in ("k", "bias20", "dist_high60", "up_streak", "dist_low60", "down_streak"):
        tail[f"_p_{col}"] = tail.groupby("code", sort=False)[col].rank(pct=True) * 100

    def _risk_opp(row) -> tuple[float, float] | None:
        def _ok(v) -> bool:
            return v is not None and v == v

        kp = row["_p_k"]
        if not _ok(kp):
            return None
        vals_r = [p for p in (kp, row["_p_bias20"], row["_p_dist_high60"], row["_p_up_streak"]) if _ok(p)]
        lp = row["_p_dist_low60"]
        vals_o = [p for p in ((100 - kp), (100 - lp) if _ok(lp) else None, row["_p_down_streak"]) if _ok(p)]
        if not vals_r or not vals_o:
            return None
        return round(sum(vals_r) / len(vals_r), 1), round(sum(vals_o) / len(vals_o), 1)

    # 每股最后两行分位 → 上一交易日/基准日 (risk, opp) 序列
    last2 = tail.groupby("code", sort=False).tail(2)
    seq_map: dict[str, list[tuple[float, float]]] = {}
    for code, grp in last2.groupby("code", sort=False):
        seq: list[tuple[float, float]] = []
        for _, row in grp.iterrows():
            ro = _risk_opp(row)
            if ro is not None:
                seq.append(ro)
        if seq:
            seq_map[str(code)] = seq

    # 效果统计：基准日及之后的收盘序列（df 覆盖全窗口，含基准日之后的交易日）
    fwd: dict[str, list[tuple[str, float]]] = {}
    if anchor_eff != latest_str:
        fdf = df[df["date"] >= anchor_eff]
        for code, grp in fdf.groupby("code", sort=False):
            fwd[str(code)] = [(str(r.date), float(r.close)) for r in grp.itertuples(index=False)]
    items: list[StockKdjRecommendItem] = []
    for code, seq in seq_map.items():
        if len(seq) < 2:
            continue
        risk_t, opp_t = seq[-1]
        risk_p, opp_p = seq[-2]
        base_score = int(max(0, min(100, round(50 + (opp_t - risk_t) / 2))))
        inputs = score_inputs.get(code)
        score = weighted_technical_score(base_score, inputs)
        if not _recommend_rule_passes(score, base_score, inputs, risk_t, risk_p, opp_t, opp_p):
            continue
        # 排除 ST（风险警示）个股：按名称判断，解析失败（None）时保留
        name = name_resolver(code)
        if name and 'ST' in name.upper():
            continue

        close_rec = pct_1d = pct_5d = pct_since = None
        fw = fwd.get(code)
        if fw and fw[0][0] == anchor_eff and len(fw) >= 2:
            close_rec = fw[0][1]
            pct_1d = round((fw[1][1] / close_rec - 1) * 100, 2)
            pct_5d = round((fw[min(5, len(fw) - 1)][1] / close_rec - 1) * 100, 2)
            pct_since = round((fw[-1][1] / close_rec - 1) * 100, 2)

        items.append(StockKdjRecommendItem(
            code=code,
            name=name,
            industry=ind_map.get(code),
            score=score,
            trend_score=inputs["trend_score"] if inputs else None,
            opportunity_score=base_score,
            overheat_score=inputs["overheat_score"] if inputs else None,
            rating=rating_of(score),
            risk_pct=risk_t,
            opp_pct=opp_t,
            risk_chg=round(risk_t - risk_p, 1),
            opp_chg=round(opp_t - opp_p, 1),
            close_rec=close_rec,
            pct_1d=pct_1d,
            pct_5d=pct_5d,
            pct_since=pct_since,
        ))
    items.sort(key=lambda x: x.score, reverse=True)
    return items


def _compute_stock_kdj_recommend(db, anchor: str, latest_str: str, name_resolver) -> tuple[str, str, list]:
    """A 股推荐核心（接口与每日快照脚本共用）：返回 (anchor_eff, latest_str, 全量 items)。

    推荐快照表 stock_kdj_recommend_daily 只冻结 A 股；港股推荐在接口读取时按
    hk_stock_daily 独立计算，再与 A 股结果合并。
    """
    import pandas as _pd

    from datetime import date as _dt_date
    from datetime import timedelta as _timedelta

    cutoff = (_dt_date.fromisoformat(anchor) - _timedelta(days=430)).isoformat()

    with db.get_session() as session:
        conn = session.connection()
        df = _pd.read_sql(
            text(f"""
                SELECT code, date, close, k, bias20, dist_high60, dist_low60, up_streak, down_streak
                FROM stock_kdj_daily
                WHERE {_a_share_code_filter()} AND date >= :ws ORDER BY code, date
            """),
            conn,
            params={"ws": cutoff},
        )
        ind_df = _pd.read_sql(
            text("SELECT stock_code, industry_name FROM ths_industry_map"),
            conn,
        )
        session.commit()
    if df.empty:
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "stock_kdj_daily 无数据"})

    ind_map: dict[str, str] = {}
    for r in ind_df.itertuples(index=False):
        ind_map.setdefault(str(r.stock_code), str(r.industry_name))

    df["date"] = df["date"].astype(str).str.slice(0, 10)
    # 基准日必须落在数据范围内：非交易日/未来日期回退到 <= anchor 的最近交易日
    all_dates = sorted(df["date"].unique())
    if all_dates[0] > anchor:
        raise HTTPException(status_code=400, detail={"error": "bad_request", "message": f"回看日期过早（数据最早 {all_dates[0]}）"})
    anchor_eff = anchor if anchor in set(all_dates) else max(d for d in all_dates if d <= anchor)
    score_inputs = _load_stock_score_inputs(db, anchor_eff)
    items = _recommend_items_from_kdj_frame(
        df, ind_map, score_inputs, name_resolver, anchor_eff, latest_str,
    )
    return anchor_eff, latest_str, items


def _compute_hk_stock_kdj_recommend(
    db, anchor: str, latest_str: str
) -> list[StockKdjRecommendItem]:
    """按 hk_stock_daily 计算当前港股通成份推荐；不写入 A 股推荐快照。"""
    from datetime import date as _dt_date
    from datetime import timedelta as _timedelta

    from src.technical_score import latest_technical_score_inputs_batch

    _comp_date, hk_names = _hk_component_universe(db)
    if not hk_names:
        return []
    raw_codes = [api_code[2:] for api_code in hk_names]
    start = (
        _dt_date.fromisoformat(anchor) - _timedelta(days=_HK_KDJ_LOOKBACK_DAYS)
    ).isoformat()
    bars = _load_hk_stock_bars(db, raw_codes, start, latest_str)
    if bars.empty:
        return []
    signals = _compute_hk_kdj_signals(bars)
    if signals is None or signals.empty:
        return []
    cutoff = (_dt_date.fromisoformat(anchor) - _timedelta(days=430)).isoformat()
    hk_df = signals[signals["date"] >= cutoff].copy()
    if hk_df.empty:
        return []
    all_dates = sorted(hk_df["date"].unique())
    if all_dates[0] > anchor:
        return []
    anchor_eff = anchor if anchor in set(all_dates) else max(d for d in all_dates if d <= anchor)
    bars_hist = bars[bars["date"] <= anchor_eff]
    if bars_hist.empty:
        return []
    score_inputs = latest_technical_score_inputs_batch(
        bars_hist[["code", "date", "close", "volume"]]
    )

    def _resolve_name(code: str) -> Optional[str]:
        return hk_names.get(str(code))

    return _recommend_items_from_kdj_frame(
        hk_df, {}, score_inputs, _resolve_name, anchor_eff, latest_str,
    )


def _recommend_resp_from_snapshot(db, anchor: str, rows: list[dict], limit: int) -> StockKdjRecommendResponse:
    """由快照行构建回看响应：推荐列表冻结自快照（名称/行业/评分取推荐当日值），
    效果统计（pct_1d / pct_5d / pct_since）仍按 stock_kdj_daily 最新数据实时计算。
    """
    from src.stock_kdj import rating_of

    with db.get_session() as session:
        conn = session.connection()
        latest_str = conn.execute(text(
            f"SELECT MAX(date) FROM stock_kdj_daily WHERE {_a_share_code_filter()}"
        )).scalar()
        fdf = _pd_read_closes(conn, anchor)
        session.commit()
    latest_str = str(latest_str) if latest_str else anchor

    fwd: dict[str, list[tuple[str, float]]] = {}
    if latest_str != anchor and not fdf.empty:
        for code, grp in fdf.groupby("code", sort=False):
            fwd[str(code)] = [(str(r.date), float(r.close)) for r in grp.itertuples(index=False)]

    items: list[StockKdjRecommendItem] = []
    for row in rows:
        code = str(row["code"])
        close_rec = row.get("close_rec")
        fw = fwd.get(code)
        if close_rec is None and fw and fw[0][0] == anchor:
            close_rec = fw[0][1]  # 当日快照未存 close（推荐时即最新日），按行情补
        pct_1d = pct_5d = pct_since = None
        if close_rec is not None and fw and fw[0][0] == anchor and len(fw) >= 2:
            pct_1d = round((fw[1][1] / close_rec - 1) * 100, 2)
            pct_5d = round((fw[min(5, len(fw) - 1)][1] / close_rec - 1) * 100, 2)
            pct_since = round((fw[-1][1] / close_rec - 1) * 100, 2)
        score = int(row["score"])
        name = row.get("name")
        if not name:
            # 历史快照可能因当时名称索引未收录而留空；展示属性按当前名称表补齐，
            # 不改变已冻结的推荐名单/评分/行业。
            try:
                from api.v1.endpoints.public_fund import _resolve_stock_name
                name = _resolve_stock_name(code)
            except Exception:
                name = None
        items.append(StockKdjRecommendItem(
            code=code,
            name=name,
            industry=row.get("industry"),
            score=score,
            trend_score=row.get("trend_score"),
            opportunity_score=row.get("opportunity_score"),
            overheat_score=row.get("overheat_score"),
            rating=row.get("rating") or rating_of(score),
            risk_pct=row["risk_pct"],
            opp_pct=row["opp_pct"],
            risk_chg=row["risk_chg"],
            opp_chg=row["opp_chg"],
            close_rec=close_rec,
            pct_1d=pct_1d,
            pct_5d=pct_5d,
            pct_since=pct_since,
        ))
    items.sort(key=lambda x: x.score, reverse=True)
    shown = items[:limit]
    return StockKdjRecommendResponse(
        anchor_date=anchor, latest_date=latest_str, total=len(shown), items=shown,
        from_snapshot=True, rule_version=int(rows[0].get("rule_version") or 1),
    )


def _pd_read_closes(conn, anchor: str):
    """读取 >= anchor 的收盘序列（快照路径效果统计用，比全窗口查询轻量得多）。"""
    import pandas as _pd

    fdf = _pd.read_sql(
        text(
            "SELECT code, date, close FROM stock_kdj_daily "
            f"WHERE {_a_share_code_filter()} AND date >= :a ORDER BY code, date"
        ),
        conn,
        params={"a": anchor},
    )
    if not fdf.empty:
        fdf["date"] = fdf["date"].astype(str).str.slice(0, 10)
    return fdf


def _fund_held_codes(db) -> set[str]:
    """最新报告期基金持仓股票集合（symbol 去交易所后缀）。"""
    with db.get_session() as session:
        rows = session.connection().execute(text("""
            SELECT DISTINCT substr(symbol, 1, instr(symbol || '.', '.') - 1) AS code
            FROM public_fund_portfolio
            WHERE report_date = (SELECT MAX(report_date) FROM public_fund_portfolio)
        """)).fetchall()
        session.commit()
    return {str(r[0]).strip() for r in rows if r[0]}


def _volume_ratio_map(db, anchor: str, codes: list[str], window: int = 5) -> dict[str, float]:
    """量比 = anchor 日成交量 / 此前 window 个交易日均量（A 股 / 港股各自日线现算）。

    说明：stock_daily 预计算的 volume_ratio 字段仅零星个股有值，不可用，故此处按代码批量现算。
    历史不足 3 日或当日停牌无量的个股不在返回 map 中（前端显示 --）。
    """
    import pandas as _pd

    from datetime import date as _dt_date
    from datetime import timedelta as _timedelta

    codes = [str(c) for c in dict.fromkeys(codes) if c]
    if not codes:
        return {}
    since = (_dt_date.fromisoformat(anchor) - _timedelta(days=window * 3 + 10)).isoformat()
    out: dict[str, float] = {}

    def _collect(df) -> None:
        if df.empty:
            return
        df = df.copy()
        df["date"] = df["date"].astype(str).str.slice(0, 10)
        for code, grp in df.groupby("code", sort=False):
            vols = grp.sort_values("date")["volume"].astype(float).tolist()
            if not vols or vols[-1] <= 0:
                continue
            hist = (
                [v for v in vols[-1 - window:-1] if v > 0]
                if len(vols) >= window + 1
                else [v for v in vols[:-1] if v > 0]
            )
            if len(hist) >= 3:
                out[str(code)] = round(vols[-1] / (sum(hist) / len(hist)), 2)

    a_codes = [c for c in codes if not c.upper().startswith("HK")]
    hk_codes = [c for c in codes if c.upper().startswith("HK")]
    if a_codes:
        ph = ",".join(f":c{i}" for i in range(len(a_codes)))
        params: dict = {"since": since, "anchor": anchor}
        params.update({f"c{i}": c for i, c in enumerate(a_codes)})
        with db.get_session() as session:
            df = _pd.read_sql(
                text(f"SELECT code, date, volume FROM stock_daily "
                     f"WHERE code IN ({ph}) AND date >= :since AND date <= :anchor AND volume IS NOT NULL "
                     f"ORDER BY code, date"),
                session.connection(),
                params=params,
            )
            session.commit()
        _collect(df)
    if hk_codes:
        pairs = []
        for code in hk_codes:
            raw = str(code).strip().upper()
            raw = raw[2:] if raw.startswith("HK") else raw
            if raw.isdigit() and len(raw) <= 5:
                pairs.append((f"HK{raw.zfill(5)}", raw.zfill(5)))
        if pairs:
            raw_codes = [raw for _api, raw in pairs]
            ph = ",".join(f":c{i}" for i in range(len(raw_codes)))
            params = {
                "since": since.replace("-", ""),
                "anchor": anchor.replace("-", ""),
            }
            params.update({f"c{i}": c for i, c in enumerate(raw_codes)})
            with db.get_session() as session:
                hk_df = _pd.read_sql(
                    text(f"SELECT hk_code, trade_date, volume FROM hk_stock_daily "
                         f"WHERE hk_code IN ({ph}) AND trade_date >= :since AND trade_date <= :anchor "
                         f"AND volume IS NOT NULL ORDER BY hk_code, trade_date"),
                    session.connection(),
                    params=params,
                )
                session.commit()
            if not hk_df.empty:
                hk_df["date"] = (
                    hk_df["trade_date"].astype(str).str.replace("-", "", regex=False).str.slice(0, 8)
                )
                hk_df["date"] = _pd.to_datetime(
                    hk_df["date"], format="%Y%m%d", errors="coerce"
                ).dt.strftime("%Y-%m-%d")
                hk_df["code"] = "HK" + hk_df["hk_code"].astype(str).str.zfill(5)
                hk_df = hk_df.dropna(subset=["date"]).copy()
                _collect(hk_df[["code", "date", "volume"]])
    return out


@router.get(
    "/stock-kdj-recommend",
    response_model=StockKdjRecommendResponse,
    responses={500: {"model": ErrorResponse}},
    summary="A股+港股通个股推荐：机会/趋势/过热三分项筛选 + 风险值环比上升 + 机会值环比下降；支持历史回看",
)
def get_stock_kdj_recommend(
    date: str | None = Query(None, description="回看基准日 YYYY-MM-DD（默认=最新交易日）"),
    limit: int = Query(50, ge=1, le=200),
) -> StockKdjRecommendResponse:
    """行业仓位「个股推荐」：范围=A 股全市场 + 当前港股通全部成份，
    技术评分≥60、趋势确认≥62、机会分≥50、过热<50，且风险值较上一交易日上升、
    机会值较上一交易日下降（超卖修复 + 右侧资金进场特征）。按评分降序，缓存 30 分钟。
    每只个股标记 in_holdings（是否属于最新报告期基金持仓）供前端区分展示。

    快照机制：A 股推荐首次生成后写入 stock_kdj_recommend_daily 冻结
    （INSERT OR IGNORE），之后回看该日直接读快照；港股不写 A 股快照，每次从
    hk_stock_daily 按同一基准日独立计算后合并。效果统计始终按最新行情实时计算。
    传 date 时以该日为基准回看历史推荐，并对每只个股计算推荐日后的效果
    （次日 / 第 5 交易日 / 至今累计涨跌幅，相对推荐日收盘）。
    """
    import time as _time

    from api.v1.endpoints.public_fund import _resolve_stock_name
    from datetime import date as _dt_date

    from src.stock_kdj import ensure_recommend_table, load_recommend_snapshot, save_recommend_snapshot
    from src.storage import DatabaseManager

    db = DatabaseManager()
    latest_str = _stock_kdj_incremental(db)
    anchor = date or latest_str
    try:
        _dt_date.fromisoformat(anchor)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail={"error": "bad_request", "message": f"日期格式应为 YYYY-MM-DD: {anchor}"}) from exc

    cached = _STOCK_KDJ_RECOMMEND_CACHE.get(anchor)
    if cached is not None and _time.time() - cached[0] < _STOCK_KDJ_CACHE_TTL:
        return cached[1]

    # 快照优先：已冻结的推荐直接读表（含懒冻结——历史日期首次查询时计算并落库）
    with db.get_session() as session:
        conn = session.connection()
        ensure_recommend_table(conn)
        snap_rows = load_recommend_snapshot(conn, anchor)
        session.commit()

    if snap_rows:
        resp = _recommend_resp_from_snapshot(db, anchor, snap_rows, limit)
    else:
        anchor_eff, latest_str_c, items_full = _compute_stock_kdj_recommend(db, anchor, latest_str, _resolve_stock_name)
        with db.get_session() as session:
            conn = session.connection()
            save_recommend_snapshot(
                conn, anchor_eff, [it.model_dump() for it in items_full],
                rule_version=_RECOMMEND_RULE_VERSION,
            )
            session.commit()
        items = items_full[:limit]
        resp = StockKdjRecommendResponse(
            anchor_date=anchor_eff, latest_date=latest_str_c, total=len(items), items=items,
            from_snapshot=False, rule_version=_RECOMMEND_RULE_VERSION,
        )

    # 港股推荐不混入 A 股推荐快照，按 hk_stock_daily 单独计算后合并排序。
    try:
        hk_items = _compute_hk_stock_kdj_recommend(db, resp.anchor_date, resp.latest_date)
        if hk_items:
            combined = sorted([*resp.items, *hk_items], key=lambda x: x.score, reverse=True)
            resp.items = combined[:limit]
            resp.total = len(resp.items)
    except Exception:  # noqa: BLE001 - HK data failure must not break A-share recommendations
        logger.warning("HK KDJ recommendations unavailable for %s", resp.anchor_date, exc_info=True)

    if len(_STOCK_KDJ_RECOMMEND_CACHE) > 30:
        _STOCK_KDJ_RECOMMEND_CACHE.clear()

    # 基金持仓标记（最新报告期；两条构建路径统一在此后处理，不过滤仅标记）
    try:
        held_codes = _fund_held_codes(db)
        for it in resp.items:
            it.in_holdings = it.code in held_codes
    except Exception as _e:  # 标记失败不影响主推荐响应（保持默认 True）
        import logging as _logging
        _logging.getLogger(__name__).warning("in_holdings 标记失败: %r", _e)

    # 量比实时补算（不进快照；两条构建路径统一在此后处理，历史回看同样准确）
    try:
        vmap = _volume_ratio_map(db, resp.anchor_date, [it.code for it in resp.items])
        for it in resp.items:
            it.volume_ratio = vmap.get(it.code)
    except Exception as _e:  # 量比失败不影响主推荐响应
        import logging as _logging
        _logging.getLogger(__name__).warning("volume_ratio 补算失败: %r", _e)

    _STOCK_KDJ_RECOMMEND_CACHE[anchor] = (_time.time(), resp)
    return resp


# ---------- 市场风控曲线（指数级风控值 + 20日跑赢上证个股占比；口径与 scripts/proto_risk_score.py 校准一致） ----------

_IRC_CACHE: dict = {}  # key: 指数最新交易日 + 个股/复权因子指纹 → (时间戳, IndexRiskCurveResponse)
_IRC_CACHE_TTL = 600  # 秒
_IRC_STOCK_M: dict = {}  # 黄线中间结果缓存：key = 个股数据指纹 → DataFrame(date, stock_r)，与指数无关
_IRC_MACD_KS: dict = {}  # 红线成分缓存：key = 个股数据指纹 → 全市场 MACD 金叉占比/DIF>0占比 DataFrame
# 红线参数 v6（2026-12-23：红线改为全市场 MACD 金叉占比原始值。
# 依据：参考看板 5 张截图验证——2026 窗口像素提取全曲线 corr 0.965 / MAE 4.5；
# 5 个 tooltip 零误差锚点（2025-05-09=81.7、2025-05-19=76.4、2026-12-16=90.58、
# 2026-12-18=83.9、2026-12-21=86.65）与金叉原始值差均 ≤3.2，零滞后最优。
# 旧 v5.3 五成分加权（NNLS 拟合）退役：百分位成分抹平极值（MAE 6.8 劣于原始 4.5），
# 且 2025-06 前金叉缺失填 50 导致 2025 上半年红线失真（锚点处 44.6 vs 参考 81.7）。
# 起点前推至 2023-06：ewm 预热约 100 交易日，保证 3 年展示窗口（2023-12 起）全程收敛。
_IRC_MACD_START = "2023-06-01"  # MACD 聚合计算起点（ewm 收敛预热，覆盖 3 年展示窗口）
_IRC_OUT_WIN = 20      # 黄线：跑赢指数的收益窗口（交易日）
_IRC_OUT_MIN_SAMPLE = 1000  # 黄线：有效样本股票数下限
_IRC_INDEX_START = "20190101"  # 指数历史加载起点（百分位窗口预热 → 2020 年中起红线完整）
_IRC_STOCK_START = "2023-01-01"  # 个股数据加载起点（2023 起全市场完整覆盖；2022-12 仅作 KDJ 预热，更早样本 <1000 无效）
_IRC_RISK_NOTE = (
    "风控值（市场级，0-100）= A股全市场 MACD 金叉占比原始值：当日 DIF>DEA（金叉状态）个股数 / A股个股数 × 100"
    "（沪深 A 股，不含北交所、港股；MACD 标准参数 12,26,9）。衡量短期情绪宽度：>80 亢奋区（普涨金叉、风险积累），"
    "<20 冰点区（集体死叉、常为底部区域）。经参考看板全曲线像素提取与 5 个 tooltip 锚点验证（corr 0.965、锚点差 ≤3.2）"
)
_IRC_OUT_NOTE = (
    f"跑赢市场家数占比（%）：过去{_IRC_OUT_WIN}个交易日累计收益跑赢上证指数的个股占A股全市场比例"
    f"（沪深 A 股，不含北交所、港股；有效样本≥{_IRC_OUT_MIN_SAMPLE} 只）。越高=普涨行情赚钱效应好；越低=只有少数权重股拉指数"
)


def _ensure_irc_index_history(db) -> None:
    """确保 index_daily 有 000001.SH 自 2019-01 起的历史（百分位窗口预热），缺则从 Tushare 回补。"""
    from data_provider.tushare_fetcher import TushareFetcher

    ts_code = "000001.SH"
    with db.get_session() as session:
        conn = session.connection()
        row = conn.execute(text(
            "SELECT COUNT(*), MIN(trade_date) FROM index_daily WHERE ts_code=:ts"
        ), {"ts": ts_code}).fetchone()
        session.commit()
    cnt, mind = int(row[0] or 0), str(row[1] or "")
    if cnt and mind <= _IRC_INDEX_START:
        return
    api = TushareFetcher.get_instance()._api
    if api is None:
        return  # 无 Tushare 时跳过回补（红线百分位窗口可能不足，前置为 None）
    raw = api.index_daily(ts_code=ts_code, start_date=_IRC_INDEX_START,
                          end_date="20261231")
    if raw is None or raw.empty:
        return
    stmt = text(
        "INSERT INTO index_daily (ts_code, trade_date, open, high, low, close, pre_close, pct_chg, vol, amount, created_at, updated_at) "
        "VALUES (:ts_code, :trade_date, :open, :high, :low, :close, :pre_close, :pct_chg, :vol, :amount, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) "
        "ON CONFLICT(ts_code, trade_date) DO UPDATE SET "
        "open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close, "
        "pre_close=excluded.pre_close, pct_chg=excluded.pct_chg, vol=excluded.vol, amount=excluded.amount, "
        "updated_at=CURRENT_TIMESTAMP"
    )
    with db.get_session() as session:
        conn = session.connection()
        for r in raw.itertuples():
            conn.execute(stmt, {
                "ts_code": ts_code, "trade_date": str(r.trade_date),
                "open": float(r.open) if r.open == r.open else None,
                "high": float(r.high) if r.high == r.high else None,
                "low": float(r.low) if r.low == r.low else None,
                "close": float(r.close) if r.close == r.close else None,
                "pre_close": float(r.pre_close) if r.pre_close == r.pre_close else None,
                "pct_chg": float(r.pct_chg) if r.pct_chg == r.pct_chg else None,
                "vol": float(r.vol) if r.vol == r.vol else None,
                "amount": float(r.amount) if r.amount == r.amount else None,
            })
        session.commit()


@router.get(
    "/index-risk-curve",
    response_model=IndexRiskCurveResponse,
    responses={500: {"model": ErrorResponse}},
    summary="市场风控曲线：市场级风控值（全市场MACD金叉占比原始值）+ 20日跑赢上证个股占比 + 上证指数",
)
def get_index_risk_curve() -> IndexRiskCurveResponse:
    """市场风控两条曲线（指数级，与机会风险面板的逐股口径互补）。

    红线=风控值：全市场 MACD 金叉占比原始值（DIF>DEA 个股占比，12,26,9），短期情绪宽度温度计；
    经参考看板全曲线像素提取（corr 0.965）与 5 个 tooltip 零误差锚点（差 ≤3.2）验证。
    黄线=跑赢市场家数占比：过去 20 个交易日累计收益跑赢上证的个股占比（贝塔与阿尔法口径）。
    结果缓存 10 分钟；个股部分首次计算约 30-60 秒（2023-06 起约 430 万行 stock_daily）。
    """
    import time as _time

    import pandas as _pd

    from src.market_kdj import complete_market_kdj_dates, hs_a_share_filter
    from src.storage import DatabaseManager

    ts_code = "000001.SH"
    db = DatabaseManager()
    _ensure_irc_index_history(db)
    stock_filter = hs_a_share_filter()

    with db.get_session() as session:
        conn = session.connection()
        idx_rows = conn.execute(text(
            "SELECT trade_date, high, low, close FROM index_daily "
            "WHERE ts_code=:ts ORDER BY trade_date"
        ), {"ts": ts_code}).fetchall()
        session.commit()
    if not idx_rows:
        raise HTTPException(status_code=404, detail={"error": "not_found", "message": f"index_daily 无 {ts_code} 数据"})

    idx = _pd.DataFrame(idx_rows, columns=["td", "high", "low", "close"])
    d_raw = idx["td"].astype(str)
    idx["date"] = d_raw.str.slice(0, 4) + "-" + d_raw.str.slice(4, 6) + "-" + d_raw.str.slice(6, 8)
    latest_str = idx["date"].iloc[-1]
    # 指数交易日历：用于剔除 stock_daily 中非交易日的回填残留（节假日仅个位数/几百只个股的假行），
    # 避免污染 MACD ewm 与 20 日收益递推；不改数据库
    cal = set(idx["date"])
    # 缓存 key 同时含指数最新日、个股最新日/数量/更新时间，以及当日复权因子的数量/更新时间：
    # 个股或复权因子晚同步、同日分批补齐或修订时 key 变化立即重建，避免旧中间结果继续产出错误的跑赢占比
    smax_str = ""
    adj_row = None
    with db.get_session() as session:
        conn = session.connection()
        smax_row = conn.execute(text(
            f"SELECT date, COUNT(*), MAX(updated_at) FROM stock_daily WHERE {stock_filter} "
            f"AND date = (SELECT MAX(date) FROM stock_daily WHERE {stock_filter})"
        )).fetchone()
        smax_str = str(smax_row[0]) if smax_row and smax_row[0] else ""
        if smax_str:
            adj_row = conn.execute(text(
                "SELECT COUNT(*), MAX(created_at) FROM stock_adj_factor "
                f"WHERE trade_date = :d AND {stock_filter}"
            ), {"d": smax_str}).fetchone()
        session.commit()
    smax_count = int(smax_row[1] or 0) if smax_row else 0
    smax_updated = str(smax_row[2] or "") if smax_row else ""
    adj_count = int(adj_row[0] or 0) if adj_row else 0
    adj_updated = str(adj_row[1] or "") if adj_row else ""
    smax_key = f"{smax_str}:{smax_count}:{smax_updated}:{adj_count}:{adj_updated}"
    cache_key = f"{latest_str}:{smax_key}"
    cached = _IRC_CACHE.get(cache_key)
    if cached is not None and _time.time() - cached[0] < _IRC_CACHE_TTL:
        return cached[1]

    close = idx["close"].astype(float)

    # ── 黄线与红线共用：个股数据中间结果（以个股/复权因子指纹为缓存 key） ──
    stock_n_latest = 0
    outperform_by_date: dict[str, float] = {}
    m = _IRC_STOCK_M.get(smax_key)
    if m is None:
        with db.get_session() as session:
            conn = session.connection()
            sdf = _pd.read_sql(
                text(f"SELECT code, date, close FROM stock_daily "
                     f"WHERE {stock_filter} AND date >= :d "
                     "ORDER BY code, date"),
                conn,
                params={"d": _IRC_STOCK_START},
            )
            try:
                adj = _pd.read_sql(
                    text("SELECT code, trade_date, adj_factor FROM stock_adj_factor WHERE trade_date >= :d"),
                    conn,
                    params={"d": _IRC_STOCK_START},
                )
            except Exception:
                adj = _pd.DataFrame(columns=["code", "trade_date", "adj_factor"])
            session.commit()
        if not sdf.empty:
            sdf["date"] = sdf["date"].astype(str).str.slice(0, 10)
            sdf = sdf[sdf["date"].isin(cal)]  # 剔除非交易日回填残留
            if not adj.empty:
                adj = adj.rename(columns={"trade_date": "date"})
                adj["date"] = adj["date"].astype(str).str.slice(0, 10)
                sdf = sdf.merge(adj, on=["code", "date"], how="left")
            else:
                sdf["adj_factor"] = None
            sdf["adj_factor"] = sdf["adj_factor"].fillna(1.0)
            sdf["close"] = sdf["close"].astype(float) * sdf["adj_factor"].astype(float)
            raw_counts = sdf["date"].value_counts().to_dict()
            complete_dates = complete_market_kdj_dates(raw_counts.keys(), raw_counts)
            g = sdf.groupby("code", sort=False)
            stock_r = g["close"].transform(lambda s: s.pct_change(_IRC_OUT_WIN)) * 100
            m = _pd.DataFrame({"date": sdf["date"], "stock_r": stock_r}).dropna(subset=["stock_r"])
            m = m[m["date"].isin(complete_dates)]
            _IRC_STOCK_M.clear()
            _IRC_STOCK_M[smax_key] = m
    if m is not None and not m.empty:
        idx_close_s = _pd.Series(close.values, index=idx["date"].values)
        idx_win = (idx_close_s / idx_close_s.shift(_IRC_OUT_WIN) - 1) * 100
        idx_r = m["date"].map(idx_win)
        cmp_ok = idx_r.notna()
        d_ok = m["date"][cmp_ok]
        n_cnt = d_ok.value_counts()
        # 剔除数据覆盖不全的脏日子（回填残留仅个位数股票）
        ratio = (m["stock_r"] > idx_r)[cmp_ok].groupby(d_ok).mean() * 100
        valid = n_cnt >= _IRC_OUT_MIN_SAMPLE
        ratio = ratio[valid]
        if valid.any() and len(ratio.index) > 0:
            stock_n_latest = int(n_cnt[ratio.index[-1]])
        outperform_by_date = {str(k): round(float(v), 2) for k, v in ratio.items()}

    # ── 红线 v6：全市场 MACD 金叉占比原始值（DIF>DEA 个股占比，标准参数 12,26,9） ──
    # 成分：全市场 MACD 金叉占比 / DIF>0 占比（后者保留供后续研究，红线不再使用）
    mks = _IRC_MACD_KS.get(smax_key)
    if mks is None:
        with db.get_session() as session:
            mcc = session.connection()
            mdf = _pd.read_sql(
                text(f"SELECT code, date, close FROM stock_daily "
                     f"WHERE {stock_filter} AND date >= :d "
                     "ORDER BY code, date"),
                mcc, params={"d": _IRC_MACD_START}, parse_dates=["date"],
            )
            session.commit()
        if mdf.empty:
            mks = _pd.DataFrame({"gold_pct": [], "difpos_pct": []})
        else:
            mg = mdf.groupby("code", sort=False)
            ema12 = mg["close"].transform(lambda x: x.ewm(span=12, adjust=False).mean())
            ema26 = mg["close"].transform(lambda x: x.ewm(span=26, adjust=False).mean())
            dif = ema12 - ema26
            dea = dif.groupby(mdf["code"], sort=False).transform(lambda x: x.ewm(span=9, adjust=False).mean())
            mdf["gold"] = (dif > dea).astype("int8")
            mdf["dpos"] = (dif > 0).astype("int8")
            mdf["date"] = mdf["date"].dt.strftime("%Y-%m-%d")
            mdf = mdf[mdf["date"].isin(cal)]  # 剔除非交易日回填残留
            raw_counts = mdf["date"].value_counts().to_dict()
            complete_dates = complete_market_kdj_dates(raw_counts.keys(), raw_counts)
            mdf = mdf[mdf["date"].isin(complete_dates)]  # 剔除盘中分批落库的残缺日
            mks = _pd.DataFrame({
                "gold_pct": mdf.groupby("date")["gold"].mean() * 100,
                "difpos_pct": mdf.groupby("date")["dpos"].mean() * 100,
            }).reindex(idx["date"].values).ffill().reset_index(drop=True)
        _IRC_MACD_KS.clear()
        _IRC_MACD_KS[smax_key] = mks

    # 红线 = 金叉占比原始值（0-100）：情绪宽度温度计，不做百分位/分段变换（变换会抹平极值）
    if len(mks):
        risk = mks["gold_pct"].fillna(50).clip(0, 100)
    else:
        risk = _pd.Series([50.0] * len(idx))

    # ── 组装（以指数交易日历为准） ──
    prev_close = close.shift(1)
    sh_pct = (close / prev_close - 1) * 100
    risk_by_date = {d: (round(float(v), 2) if v == v else None) for d, v in zip(idx["date"], risk)}
    points: list[IndexRiskCurvePoint] = []
    for i, d in enumerate(idx["date"]):
        points.append(IndexRiskCurvePoint(
            date=d,
            risk=risk_by_date.get(d),
            outperform=outperform_by_date.get(d),
            sh_close=round(float(close.iloc[i]), 2) if close.iloc[i] == close.iloc[i] else None,
            sh_pct=round(float(sh_pct.iloc[i]), 2) if i > 0 and sh_pct.iloc[i] == sh_pct.iloc[i] else None,
        ))

    resp = IndexRiskCurveResponse(
        latest_date=latest_str,
        stock_n=stock_n_latest,
        risk_note=_IRC_RISK_NOTE,
        out_note=_IRC_OUT_NOTE,
        points=points,
    )
    # 清理旧 key，避免长期运行后字典膨胀
    for k in [k for k in _IRC_CACHE if k != cache_key]:
        _IRC_CACHE.pop(k, None)
    _IRC_CACHE[cache_key] = (_time.time(), resp)
    return resp


# ---------- 申万行业位置象限（sw_daily 四指标滚动分位轨迹） ----------

_SW_QUADRANT_CACHE: dict = {}  # key: span → (时间戳, SwQuadrantResponse)
_SW_QUADRANT_SPANS = {"1m": 22, "3m": 66, "6m": 132, "1y": 250, "3y": 750, "5y": 1250}
_SW_QUADRANT_NOTE = (
    "申万二级行业（SW2021），指标均为申万官方口径：市盈率=pe、成交额=amount、"
    "换手率=成交额/流通市值、价格=收盘价。分位=当日值在过去 span 个交易日（含当日）"
    "窗口内的历史分位（0-100，样本不足窗口 1/4 时为空）。"
)


@router.get("/sw-quadrant", response_model=SwQuadrantResponse,
            summary="申万二级行业位置象限：市盈率/成交额/换手率/价格 滚动分位轨迹")
def get_sw_quadrant(
    span: str = Query("3y", description="轨迹时间间段：1m/3m/6m/1y/3y/5y/all"),
):
    """每个二级行业在所选跨度内逐日的四指标分位轨迹，供 2×2 散点象限图使用。"""
    import time as _time

    import pandas as _pd
    from datetime import date as _dt_date, timedelta as _dt_timedelta

    from src.storage import DatabaseManager, SwIndexBasic, SwIndexDaily

    span = span.lower().strip()
    span_days = _SW_QUADRANT_SPANS.get(span)
    if span_days is None and span != "all":
        raise HTTPException(status_code=400, detail={"error": "bad_request",
            "message": f"span 仅支持 {_SW_QUADRANT_SPANS} 或 all"})

    cached = _SW_QUADRANT_CACHE.get(span)
    if cached and _time.time() - cached[0] < 1800:
        return cached[1]

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        basic = _pd.read_sql(
            text("SELECT ts_code, name, parent_name FROM sw_index_basic WHERE level='L2'"), conn)
        # sw_index_daily 同时存有申万一级与二级（一级供行业阶段页使用），
        # 本接口只展示二级行业，必须按 L2 过滤，否则一级指数会因取不到名称
        # 而退化成裸代码（如 801180.SI）混进二级列表。
        l2_filter = "ts_code IN (SELECT ts_code FROM sw_index_basic WHERE level='L2')"
        if span == "all":
            df = _pd.read_sql(text(
                f"SELECT ts_code, trade_date, close, amount, pe, float_mv FROM sw_index_daily "
                f"WHERE {l2_filter} ORDER BY trade_date"), conn)
        else:
            # 多取一倍窗口做百分位预热，展示时截掉
            calendar_days = int(span_days * 2 * 1.5)
            cutoff = (_dt_date.today() - _dt_timedelta(days=calendar_days)).strftime("%Y%m%d")
            df = _pd.read_sql(text(
                f"SELECT ts_code, trade_date, close, amount, pe, float_mv FROM sw_index_daily "
                f"WHERE trade_date >= :c AND {l2_filter} ORDER BY trade_date"), conn, params={"c": cutoff})
        session.commit()

    if df.empty:
        raise HTTPException(status_code=503, detail={"error": "no_data",
            "message": "sw_index_daily 无数据，请先运行 scripts/backfill_sw_index_daily.py"})

    basic_map = {r.ts_code: (str(r.name).strip(), r.parent_name) for r in basic.itertuples()}

    df["date"] = df["trade_date"].astype(str)
    df["tr"] = _pd.NA
    ok_mv = df["float_mv"].fillna(0) > 0
    df.loc[ok_mv, "tr"] = df.loc[ok_mv, "amount"] / df.loc[ok_mv, "float_mv"] * 100.0

    wide = {}
    for metric, col in (("pe", "pe"), ("amt", "amount"), ("tr", "tr"), ("price", "close")):
        w = df.dropna(subset=[col]).pivot_table(index="date", columns="ts_code", values=col, aggfunc="last")
        wide[metric] = w

    # 统一日期轴（并集，各指标缺失处 NaN）
    all_dates = sorted(set().union(*[set(w.index) for w in wide.values()]))
    for k in wide:
        wide[k] = wide[k].reindex(all_dates)

    w = span_days if span_days else len(all_dates)
    min_p = max(10, w // 4)
    pct = {}
    for k, wdf in wide.items():
        pct[k] = wdf.rolling(w, min_periods=min_p).rank(pct=True) * 100.0

    # 仅展示最后 span_days 个交易日（all 展示全部）
    show_dates = all_dates[-span_days:] if span_days else all_dates
    idx_map = {d: i for i, d in enumerate(all_dates)}
    start_i = idx_map[show_dates[0]]

    industries: list[SwQuadrantIndustry] = []
    series: list[SwQuadrantSeries] = []

    # 最新交易日原始指标（列表展示用）：每列取各自最后一个非空值（单位：amount 千元、float_mv 万元）
    _last_valid_df = df.dropna(how="all", subset=["close", "pe", "amount", "tr"])
    latest_raw = _last_valid_df.groupby("ts_code", sort=False).last()  # 每列组内最后非空值

    # 各行业上月末（上一自然月最后一个交易日）PE/收盘点位，用于计算较上月末变化幅度
    import calendar as _calendar
    _latest_dt = str(all_dates[-1])
    _ly, _lm = int(_latest_dt[:4]), int(_latest_dt[4:6])
    if _lm == 1:
        _py, _pm = _ly - 1, 12
    else:
        _py, _pm = _ly, _lm - 1
    _month_end = f"{_py}{_pm:02d}{_calendar.monthrange(_py, _pm)[1]:02d}"

    def _month_end_chg_map(col: str) -> dict[str, float]:
        _sub = df.dropna(subset=[col])[["ts_code", "date", col]]
        _me = (_sub[_sub["date"] <= _month_end]
               .sort_values("date").groupby("ts_code").last()[col])
        _cur = _sub.sort_values("date").groupby("ts_code").last()[col]
        _out: dict[str, float] = {}
        for _c in _cur.index:
            try:
                _cur_v, _prev = float(_cur[_c]), float(_me.get(_c, float("nan")))
            except (TypeError, ValueError):
                continue
            if _prev == _prev and _prev > 0 and _cur_v == _cur_v:
                _out[_c] = round((_cur_v - _prev) / _prev * 100.0, 2)
        return _out

    _pe_chg_map = _month_end_chg_map("pe")
    _close_chg_map = _month_end_chg_map("close")

    codes_present = set(df["ts_code"].unique())
    for code in sorted(codes_present):
        nm, parent = basic_map.get(code, (code, None))

        def _col(metric):
            s = pct[metric][code] if code in pct[metric].columns else None
            return s

        pe_s, amt_s, tr_s, pr_s = _col("pe"), _col("amt"), _col("tr"), _col("price")

        def _last_pct(s):
            if s is None:
                return None
            v = s.dropna()
            return round(float(v.iloc[-1]), 1) if len(v) else None

        latest_obj = None
        if code in latest_raw.index:
            row = latest_raw.loc[code]

            def _num(v):
                return round(float(v), 2) if v is not None and v == v else None

            latest_obj = SwQuadrantLatest(
                date=str(row.get("trade_date", "")),
                close=_num(row.get("close")),
                pe=_num(row.get("pe")),
                amount_yi=round(float(row["amount"]) / 1e5, 1) if row.get("amount") is not None and row["amount"] == row["amount"] else None,
                turnover=round(float(row["amount"]) / float(row["float_mv"]) * 10, 2) if row.get("amount") is not None and row["amount"] == row["amount"] and row.get("float_mv") is not None and row["float_mv"] == row["float_mv"] and row["float_mv"] > 0 else None,
                pe_pct=_last_pct(pe_s),
                pe_chg=_pe_chg_map.get(code),
                close_chg=_close_chg_map.get(code),
                amt_pct=_last_pct(amt_s),
                tr_pct=_last_pct(tr_s),
                price_pct=_last_pct(pr_s),
            )

        industries.append(SwQuadrantIndustry(code=code, name=nm, parent_name=parent, latest=latest_obj))

        vals: list[list] = []
        for i, d in enumerate(show_dates):
            gi = start_i + i

            def _v(s):
                if s is None or gi >= len(s):
                    return None
                v = s.iloc[gi]
                return round(float(v), 1) if v == v else None

            vals.append([d, _v(pe_s), _v(amt_s), _v(tr_s), _v(pr_s)])
        series.append(SwQuadrantSeries(code=code, vals=vals))

    latest_str = show_dates[-1]
    resp = SwQuadrantResponse(
        span=span,
        span_days=len(show_dates),
        latest_date=f"{latest_str[:4]}-{latest_str[4:6]}-{latest_str[6:]}",
        metric_note=_SW_QUADRANT_NOTE,
        industries=industries,
        series=series,
    )
    for k in [k for k in _SW_QUADRANT_CACHE if k != span]:
        _SW_QUADRANT_CACHE.pop(k, None)
    _SW_QUADRANT_CACHE[span] = (_time.time(), resp)
    return resp


# ---------- 申万二级行业成分股（展开行） ----------

_SW_MEMBER_CACHE: dict = {}  # key: l2_code → (时间戳, SwMemberResponse)


@router.get("/sw-quadrant-members", response_model=SwMemberResponse,
            summary="申万二级行业现任成分股（含最新收盘与涨跌幅）")
def get_sw_quadrant_members(
    code: str = Query(..., description="二级行业指数代码，如 801081.SI"),
):
    """返回该二级行业的现任成分股列表，行情取 stock_daily 最新交易日。"""
    import time as _time

    import pandas as _pd

    from src.storage import DatabaseManager, SwIndexBasic, SwIndexMember

    code = code.strip()
    cached = _SW_MEMBER_CACHE.get(code)
    if cached and _time.time() - cached[0] < 1800:
        return cached[1]

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        basic = session.query(SwIndexBasic).filter(SwIndexBasic.ts_code == code).first()
        members = session.query(SwIndexMember).filter(SwIndexMember.l2_code == code).all()
        if not members:
            raise HTTPException(status_code=404, detail={"error": "no_data",
                "message": f"{code} 无成分股数据，请运行 scripts/backfill_sw_index_daily.py --members"})

        # stock_daily.code 为 6 位裸代码，成分 ts_code（600171.SH）需去后缀匹配
        bare = {m.ts_code: m.ts_code.split(".")[0] for m in members}
        member_df = _pd.DataFrame(
            [{"ts_code": m.ts_code, "bare": bare[m.ts_code], "name": m.name} for m in members])
        code_in = ",".join(chr(39) + b + chr(39) for b in set(bare.values()))
        latest = _pd.read_sql(text(
            "SELECT sd.code, sd.close, sd.pct_chg, sd.date FROM stock_daily sd "
            "JOIN (SELECT code, MAX(date) AS max_date FROM stock_daily GROUP BY code) t "
            "ON sd.code = t.code AND sd.date = t.max_date "
            f"WHERE sd.code IN ({code_in})"), conn)

        # 距上月末涨幅：以全市场最新数据日所在月份的上一自然月最后一天为截止日，
        # 取每只成分股在该日及之前最近一条收盘价。与展示的最新收盘价一致，使用不复权价。
        month_end = None
        latest_day_raw = conn.execute(text("SELECT MAX(date) FROM stock_daily")).scalar()
        if latest_day_raw:
            try:
                latest_date = date.fromisoformat(str(latest_day_raw)[:10])
                month_end = (latest_date.replace(day=1) - timedelta(days=1)).isoformat()
            except ValueError:
                month_end = None
        month_end_close: dict[str, float] = {}
        if month_end:
            month_end_rows = _pd.read_sql(text(
                "SELECT sd.code, sd.close FROM stock_daily sd "
                "JOIN (SELECT code, MAX(date) AS max_date FROM stock_daily "
                "      WHERE date <= :month_end "
                f"      AND code IN ({code_in}) GROUP BY code) t "
                "ON sd.code = t.code AND sd.date = t.max_date "
                f"WHERE sd.code IN ({code_in})"), conn, params={"month_end": month_end})
            month_end_close = {
                r.code: float(r.close) for r in month_end_rows.itertuples()
                if r.close is not None and float(r.close) > 0
            }
    session.commit()

    price_map = {r.code: (float(r.close), float(r.pct_chg), str(r.date))
                 for r in latest.itertuples() if r.close is not None}

    stocks: list[SwMemberStock] = []
    for r in member_df.itertuples():
        close = pct = date_s = None
        if r.bare in price_map:
            close, pct, date_s = price_map[r.bare]
            date_s = f"{date_s[:4]}-{date_s[4:6]}-{date_s[6:]}" if date_s and len(date_s) == 8 else date_s
        month_end_pct = None
        if close is not None and r.bare in month_end_close:
            month_end_close_val = month_end_close[r.bare]
            month_end_pct = round((close / month_end_close_val - 1) * 100, 2)
        stocks.append(SwMemberStock(
            code=r.ts_code, name=r.name, close=close, pct_chg=pct,
            month_end_pct=month_end_pct, date=date_s,
        ))

    resp = SwMemberResponse(
        l2_code=code,
        industry_name=str(basic.name).strip() if basic else code,
        parent_name=basic.parent_name if basic else None,
        total=len(stocks),
        stocks=stocks,
    )
    for k in [k for k in _SW_MEMBER_CACHE if k != code]:
        _SW_MEMBER_CACHE.pop(k, None)
    _SW_MEMBER_CACHE[code] = (_time.time(), resp)
    return resp


# ---------- 资金看板：宽基 ETF 分类聚合规模日差值 ----------

_ETF_FLOW_CACHE: dict = {}  # key: days → (时间戳, EtfFlowBoardResponse 基础数据，不含 indicators)
_ETF_FLOW_INDICATOR_CACHE: dict = {}  # key: 指标请求日期 or "__latest__" → (时间戳, EtfFlowIndicators)
_ETF_FLOW_TTL = 600  # 秒
_ETF_TOP20_CACHE: dict = {}  # trade_date → (时间戳, list[EtfFlowTopItem])


def _etf_top20_broad_items(api, trade_date: str, fund_name, fund_cat, fund_sz) -> list[EtfFlowTopItem]:
    """按 trade_date 成交额排名取前 20 只宽基 ETF（Tushare fund_daily，失败时回退按规模排序）。"""
    import time as _time

    cached = _ETF_TOP20_CACHE.get(trade_date)
    if cached and _time.time() - cached[0] < 3600:
        return cached[1]
    items: list[EtfFlowTopItem] = []
    if api is not None:
        try:
            df = api.fund_daily(trade_date=trade_date)
        except Exception:  # noqa: BLE001
            df = None
        if df is not None and not df.empty:
            cand: list[tuple[float, str, str]] = []
            for r in df.itertuples():
                code = str(getattr(r, "ts_code", ""))
                cat = fund_cat.get(code)
                if cat is None:
                    continue
                amt = getattr(r, "amount", None)
                if amt is None or amt != amt:
                    continue
                cand.append((float(amt), code, cat))
            cand.sort(reverse=True)
            for amt, code, cat in cand[:20]:
                items.append(EtfFlowTopItem(
                    code=code, name=fund_name.get(code), category=cat,
                    amount=round(amt / 1e5, 2),  # 千元 → 亿元
                ))
    if not items:
        cand2: list[tuple[float, str, str]] = []
        for code, cat in fund_cat.items():
            sz = fund_sz.get(code, {}).get(trade_date)
            if sz is not None:
                cand2.append((sz, code, cat))
        cand2.sort(reverse=True)
        for sz, code, cat in cand2[:20]:
            items.append(EtfFlowTopItem(code=code, name=fund_name.get(code), category=cat, amount=None))
    if items:
        _ETF_TOP20_CACHE[trade_date] = (_time.time(), items)
    return items


# 看板列（固定顺序）
_ETF_FLOW_COLS = [
    "沪深300", "中证A500", "科创板", "创业板", "科创50", "创业板50",
    "中证500", "中证1000", "中证2000", "红利", "上证50", "科创100",
    "深证100", "中证800", "上证180",
]

# 宽基分类 → 代表性宽基指数（用于买入成本计算：以指数点位计的 VWAP）
_ETF_FLOW_INDEX: dict[str, str] = {
    "沪深300": "000300.SH",
    "中证A500": "000510.SH",
    "科创板": "000688.SH",  # 科创板综合未有日线，用科创50 代表
    "创业板": "399006.SZ",
    "科创50": "000688.SH",
    "创业板50": "399673.SZ",
    "中证500": "000905.SH",
    "中证1000": "000852.SH",
    "中证2000": "932000.CSI",
    "红利": "000922.CSI",  # 中证红利
    "上证50": "000016.SH",
    "科创100": "000698.SH",
    "深证100": "399330.SZ",
    "中证800": "000906.SH",
    "上证180": "000010.SH",
}

# 宽基技术指标所用代表指数：科创板优先用科创综指（已有日线），缺失时回退 `_ETF_FLOW_INDEX`
_ETF_FLOW_INDICATOR_INDEX: dict[str, str] = {
    **_ETF_FLOW_INDEX,
    "科创板": "000680.SH",
}
_ETF_FLOW_INDICATOR_BARS = 180  # 指标计算读取的日线根数（含 EMA/MA/RSI 预热）
_ETF_FLOW_INDICATOR_MIN_BARS = 60  # 少于该根数时尝试从 Tushare 补拉历史
_ETF_FLOW_INDICATOR_DATE_LIMIT = 1500  # 日期选择器最多提供的交易日数（约 6 年）


def _etf_flow_indicator_index_code(cat: str) -> str | None:
    return _ETF_FLOW_INDICATOR_INDEX.get(cat)


def _fmt_trade_date(d: Optional[str]) -> str:
    s = str(d or "").strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:]}"
    return s


def _normalize_indicator_date(raw: Optional[str]) -> Optional[str]:
    """校验并归一化指标日期查询参数为 YYYYMMDD；空值表示最新交易日。"""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    s2 = s.replace("-", "")
    if len(s2) != 8 or not s2.isdigit():
        raise HTTPException(status_code=400, detail={
            "error": "invalid_indicator_date",
            "message": "indicator_date 需为 YYYY-MM-DD 或 YYYYMMDD",
        })
    from datetime import datetime as _dt
    try:
        _dt.strptime(s2, "%Y%m%d")
    except ValueError:
        raise HTTPException(status_code=400, detail={
            "error": "invalid_indicator_date",
            "message": "indicator_date 不是有效日期",
        })
    return s2


def _load_index_daily_frame(
    db,
    api,
    idx_code: str,
    latest_d: Optional[str] = None,
    end_d: Optional[str] = None,
):
    """读取指数截至 end_d（默认 latest_d）的近 N 根日线（不足时懒补 Tushare 并落库），返回升序 DataFrame。"""
    import pandas as _pd
    from datetime import datetime as _dt, timedelta as _td

    cutoff = str(end_d or latest_d or "").strip()

    def _query():
        sql = (
            "SELECT trade_date, open, high, low, close, vol FROM index_daily "
            "WHERE ts_code = :c AND close IS NOT NULL"
        )
        params: dict[str, object] = {"c": idx_code, "n": _ETF_FLOW_INDICATOR_BARS}
        if cutoff:
            sql += " AND trade_date <= :e"
            params["e"] = cutoff
        sql += " ORDER BY trade_date DESC LIMIT :n"
        with db.get_session() as session:
            rows = session.connection().execute(text(sql), params).fetchall()
            session.commit()
        return rows

    rows = _query()
    if len(rows) < _ETF_FLOW_INDICATOR_MIN_BARS and api is not None:
        try:
            end_dt = _dt.strptime(cutoff, "%Y%m%d") if cutoff else _dt.now()
        except ValueError:
            end_dt = _dt.now()
        end_str = cutoff if cutoff.isdigit() and len(cutoff) == 8 else end_dt.strftime("%Y%m%d")
        start_d = (end_dt - _td(days=600)).strftime("%Y%m%d")
        try:
            df = api.index_daily(ts_code=idx_code, start_date=start_d, end_date=end_str)
        except Exception:  # noqa: BLE001
            df = None
        if df is not None and not df.empty:
            def _num(v):
                if v is None or v != v:
                    return None
                try:
                    return float(v)
                except (TypeError, ValueError):
                    return None

            irows = []
            for r in df.itertuples():
                d = str(getattr(r, "trade_date", "") or "")
                cl = _num(getattr(r, "close", None))
                if not d or cl is None:
                    continue
                irows.append({
                    "ts_code": idx_code, "trade_date": d,
                    "open": _num(getattr(r, "open", None)),
                    "high": _num(getattr(r, "high", None)),
                    "low": _num(getattr(r, "low", None)),
                    "close": cl,
                    "pre_close": _num(getattr(r, "pre_close", None)),
                    "pct_chg": _num(getattr(r, "pct_chg", None)),
                    "vol": _num(getattr(r, "vol", None)),
                    "amount": _num(getattr(r, "amount", None)),
                })
            if irows:
                with db.get_session() as session:
                    conn = session.connection()
                    conn.execute(text("""
                        INSERT INTO index_daily (ts_code, trade_date, open, high, low, close,
                            pre_close, pct_chg, vol, amount)
                        VALUES (:ts_code, :trade_date, :open, :high, :low, :close,
                            :pre_close, :pct_chg, :vol, :amount)
                        ON CONFLICT(ts_code, trade_date) DO UPDATE SET
                            close=excluded.close, open=excluded.open, high=excluded.high,
                            low=excluded.low, pre_close=excluded.pre_close, pct_chg=excluded.pct_chg,
                            vol=excluded.vol, amount=excluded.amount, updated_at=CURRENT_TIMESTAMP
                    """), irows)
                    session.commit()
                rows = _query()

    if not rows:
        return None
    recs = [
        {
            "date": str(r.trade_date),
            "open": r.open,
            "high": r.high,
            "low": r.low,
            "close": r.close,
            "volume": r.vol,
        }
        for r in reversed(rows)
    ]
    return _pd.DataFrame(recs, columns=["date", "open", "high", "low", "close", "volume"])


def _etf_flow_trade_dates(db, latest_d: Optional[str] = None) -> list[str]:
    """读取可用于指标日期切换的交易日（升序；基准沪深300，缺数据时回退上证指数）。"""
    def _load(ts_code: str) -> list[str]:
        sql = (
            "SELECT trade_date AS d FROM index_daily "
            "WHERE ts_code = :c AND close IS NOT NULL"
        )
        params: dict[str, object] = {"c": ts_code, "n": _ETF_FLOW_INDICATOR_DATE_LIMIT}
        if latest_d:
            sql += " AND trade_date <= :e"
            params["e"] = latest_d
        sql += " ORDER BY trade_date DESC LIMIT :n"
        with db.get_session() as session:
            rows = session.connection().execute(text(sql), params).fetchall()
            session.commit()
        return [str(r.d) for r in rows]

    dates = sorted(set(_load("000300.SH")))
    if not dates:
        dates = sorted(set(_load("000001.SH")))
    return dates


def _build_etf_flow_indicators(
    db,
    api,
    cols: list[str],
    latest_d: Optional[str] = None,
    target_date: Optional[str] = None,
) -> Optional[EtfFlowIndicators]:
    """按各宽基代表指数计算指定交易日（默认最新）的 5 个技术指标信号。

    只使用目标日及之前的日线，避免未来数据；历史日期不回源 Tushare，避免一次请求触发多只指数补拉。
    """
    from src.etf_flow_indicators import build_etf_flow_indicator_rows, resolve_indicator_target_date

    all_dates = _etf_flow_trade_dates(db, latest_d)
    effective, available = resolve_indicator_target_date(all_dates, target_date)
    latest_available = available[-1] if available else None

    # 仅默认/最新交易日允许懒补 Tushare；历史日期只读库内数据
    fetch_api = api if (
        api is not None and effective is not None and effective == latest_available
    ) else None

    cutoff = effective or latest_d
    frames: dict[str, object] = {}
    for cat in cols:
        code = _etf_flow_indicator_index_code(cat)
        if not code:
            continue
        df = _load_index_daily_frame(db, fetch_api, code, cutoff, end_d=cutoff)
        if (df is None or len(df) < 20) and cat == "科创板":
            fallback = _ETF_FLOW_INDEX.get(cat)
            if fallback and fallback != code:
                df = _load_index_daily_frame(db, fetch_api, fallback, cutoff, end_d=cutoff)
        if df is not None and not df.empty:
            frames[cat] = df

    if not all_dates and frames:
        # 基准指数缺失时用各代表指数日期并集兜底（正常库内 000300.SH 均有数据）
        derived = sorted({str(x) for df in frames.values() for x in df["date"].tolist()})
        effective, available = resolve_indicator_target_date(derived, target_date)
        latest_available = available[-1] if available else None

    if not frames and not all_dates:
        return None

    rows = build_etf_flow_indicator_rows(frames, cols)
    return EtfFlowIndicators(
        date=_fmt_trade_date(effective),
        latest_date=_fmt_trade_date(latest_available),
        available_dates=[_fmt_trade_date(d) for d in available],
        rows=rows,
    )


def _get_etf_flow_indicators(
    db,
    api,
    cols: list[str],
    latest_d: Optional[str] = None,
    target_date: Optional[str] = None,
) -> Optional[EtfFlowIndicators]:
    """按请求日期缓存并返回宽基技术指标（"__latest__" 与具体日期分开缓存）。"""
    import time as _time

    key = target_date or "__latest__"
    cached = _ETF_FLOW_INDICATOR_CACHE.get(key)
    if cached and _time.time() - cached[0] < _ETF_FLOW_TTL:
        return cached[1]
    indicators = _build_etf_flow_indicators(db, api, cols, latest_d, target_date)
    if indicators is not None:
        _ETF_FLOW_INDICATOR_CACHE[key] = (_time.time(), indicators)
    return indicators


# 行业/主题/债券/货币关键词：命中则不算宽基
_ETF_FLOW_EXCLUDE = [
    "半导体", "芯片", "集成电路", "存储", "人工智能", "AI", "机器人", "算力", "大数据", "云计算",
    "数据中心", "卫星", "低空", "无人机", "信创", "网络安全", "物联网", "5G", "通信", "游戏",
    "动漫", "影视", "传媒", "元宇宙", "数字经济", "数据要素",
    "医药", "医疗", "卫生", "创新药", "生物", "疫苗", "中药", "健康",
    "食品", "饮料", "白酒", "消费", "饮食", "旅游", "酒店", "免税", "养殖", "畜牧", "农业", "饲料",
    "军工", "国防", "证券", "券商", "银行", "保险", "金融",
    "房地产", "地产", "基建", "建材", "一带一路", "工程",
    "光伏", "新能源", "新能车", "电池", "锂电", "充电", "汽车", "智能汽车",
    "有色", "稀土", "小金属", "铜", "铝", "黄金", "白银", "煤炭", "钢铁", "化工", "化纤",
    "石化", "石油", "油气", "能源", "原油", "豆粕", "商品",
    "电子", "科技", "信息技术", "计算机", "软件", "机械", "工业", "电力", "公用", "绿色电力",
    "环保", "交通", "运输", "物流", "港股", "恒生", "中概", "纳斯达克", "纳指", "标普",
    "美国", "日经", "日本", "德国", "法国", "亚太", "海外", "全球", "东南亚", "沙特", " QDII",
    "央企", "国企", "龙头", "价值", "质量", "治理", "低波", "基本面", "自由现金流", "责任",
    "可持续", "共赢", "Z世代", "云", "市值管理",
    "债", "货币", "现金", "增利", "同业存单",
]


def _etf_flow_classify(name: str | None) -> str | None:
    """按基金名称归入宽基列，非宽基返回 None。"""
    if not name:
        return None
    if "A500" in name:
        return "中证A500"
    if "红利" in name:
        return "红利"
    for k in _ETF_FLOW_EXCLUDE:
        if k in name:
            return None
    if "沪深300" in name or "300ETF" in name:
        return "沪深300"
    if "上证50" in name:
        return "上证50"
    if "上证180" in name:
        return "上证180"
    if "中证500" in name:
        return "中证500"
    if "中证800" in name:
        return "中证800"
    if "中证1000" in name:
        return "中证1000"
    if "中证2000" in name:
        return "中证2000"
    if "创业板50" in name:
        return "创业板50"
    if "创业板" in name:
        return "创业板"
    if "科创50" in name or "科创板50" in name:
        return "科创50"
    if "科创100" in name or "科创板100" in name:
        return "科创100"
    if "科创板" in name or "科创综" in name:
        return "科创板"
    if "北证50" in name:
        return "北证50"
    if "深证100" in name:
        return "深证100"
    if "双创" in name:
        return "双创"
    return None


@router.get(
    "/etf-flow-board",
    response_model=EtfFlowBoardResponse,
    responses={500: {"model": ErrorResponse}},
    summary="资金看板：宽基 ETF 按类型聚合的日规模差值热力表（红正绿负）",
)
def get_etf_flow_board(
    days: int = Query(20, ge=5, le=800, description="展示最近 N 个交易日（含差值需多取一天），最大近三年"),
    indicator_date: Optional[str] = Query(
        None,
        description="宽基技术指标信号日期 YYYY-MM-DD（默认最新交易日；晚于最新或非交易日落至最近可用交易日）",
    ),
) -> EtfFlowBoardResponse:
    """从本地 etf_share_size_daily 读最近 N 交易日，宽基按名称分类聚合规模（万元→亿元），
    当日与前一交易日合计规模差值为单元格值；缺失交易日自动从 Tushare 增量补拉。"""
    import time as _time

    from data_provider.tushare_fetcher import TushareFetcher

    from src.storage import DatabaseManager

    target_indicator_date = _normalize_indicator_date(indicator_date)
    db = DatabaseManager()
    api = TushareFetcher.get_instance()._api

    cached = _ETF_FLOW_CACHE.get(days)
    if cached and _time.time() - cached[0] < _ETF_FLOW_TTL:
        base = cached[1]
        indicators = _get_etf_flow_indicators(
            db, api, _ETF_FLOW_COLS, None, target_indicator_date,
        )
        return base.model_copy(update={"indicators": indicators})

    with db.get_session() as session:
        conn = session.connection()
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS etf_share_size_daily(
                ts_code TEXT NOT NULL, trade_date TEXT NOT NULL,
                etf_name TEXT, total_share REAL, total_size REAL, exchange TEXT,
                PRIMARY KEY (ts_code, trade_date)
            )
        """))
        have = {str(r.date) for r in conn.execute(
            text("SELECT DISTINCT trade_date AS date FROM etf_share_size_daily")).fetchall()}
        # 交易日历（上证），取近 3 倍窗口供补拉
        cal = [str(r.d) for r in conn.execute(text(
            "SELECT DISTINCT trade_date AS d FROM index_daily WHERE ts_code='000001.SH' "
            "ORDER BY trade_date DESC LIMIT :n"), {"n": days * 3 + 30}).fetchall()]
        session.commit()
    cal_desc = cal  # 新→旧
    cal_asc = sorted(cal_desc, reverse=False)
    if len(cal_asc) < 2:
        raise HTTPException(status_code=503, detail={"error": "no_data", "message": "交易日历不足"})
    show_dates = cal_asc[-days:]
    win_start = cal_asc[-days - 1] if len(cal_asc) > days else cal_asc[0]

    # 懒补缺失交易日（只补最早展示日起的交易日；单次最多 8 个，避免大范围补拉拖慢请求）
    need = [d for d in cal_desc if d >= win_start and d not in have]
    if need and api is not None:
        import pandas as _pd0
        for d in need[:8]:
            try:
                df = api.etf_share_size(trade_date=d)
            except Exception:  # noqa: BLE001
                df = None
            if df is None or df.empty:
                continue
            rows = []
            for r in df.itertuples():
                nm = getattr(r, "etf_name", None)
                sz = getattr(r, "total_size", None)
                rows.append({
                    "ts_code": str(r.ts_code), "trade_date": str(r.trade_date),
                    "etf_name": str(nm) if nm else None,
                    "total_size": float(sz) if sz is not None and sz == sz else None,
                    "exchange": str(getattr(r, "exchange", "") or ""),
                })
            with db.get_session() as session:
                conn = session.connection()
                conn.execute(text("""
                    INSERT INTO etf_share_size_daily (ts_code, trade_date, etf_name, total_size, exchange)
                    VALUES (:ts_code, :trade_date, :etf_name, :total_size, :exchange)
                    ON CONFLICT(ts_code, trade_date) DO UPDATE SET
                        etf_name=excluded.etf_name, total_size=excluded.total_size, exchange=excluded.exchange
                """), rows)
                session.commit()

    # 读最近 N+1 个交易日（差值需前一日）
    with db.get_session() as session:
        conn = session.connection()
        rows = conn.execute(text(
            "SELECT ts_code, trade_date, etf_name, total_size FROM etf_share_size_daily "
            "WHERE trade_date >= :d"), {"d": win_start}).fetchall()
        session.commit()
    if not rows:
        raise HTTPException(status_code=503, detail={"error": "no_data",
            "message": "etf_share_size_daily 无数据，请先运行 scripts/backfill_etf_share_size.py"})

    # 未完整日（etf_share_size 分批入库）按本看板纳入的 ETF 分类判定并重拉，待 Tushare 更新后恢复完整显示
    _inc = _etf_incomplete_dates(rows, classifier=_etf_flow_classify)
    _refetch = [d for d in cal_desc if d in _inc][:3]  # 最近优先，单次最多 3 个
    for d in _refetch:
        _etf_fetch_day(db, api, d)
    if _refetch:
        with db.get_session() as session:
            conn = session.connection()
            rows = conn.execute(text(
                "SELECT ts_code, trade_date, etf_name, total_size FROM etf_share_size_daily "
                "WHERE trade_date >= :d"), {"d": win_start}).fetchall()
            session.commit()
        _inc = _etf_incomplete_dates(rows, classifier=_etf_flow_classify)

    size_yi: dict[str, dict[str, float]] = {d: {} for d in cal_asc if d >= win_start}  # date → cat → 亿
    fund_cat: dict[str, str] = {}               # ts_code → 分类
    fund_name: dict[str, str] = {}              # ts_code → 名称
    fund_sz: dict[str, dict[str, float]] = {}   # ts_code → date → 亿
    for r in rows:
        cat = _etf_flow_classify(r.etf_name)
        if cat is None or r.total_size is None:
            continue
        d = str(r.trade_date)
        sz_yi = float(r.total_size) / 1e4
        code = str(r.ts_code)
        fund_cat[code] = cat
        if r.etf_name:
            fund_name[code] = str(r.etf_name)
        fund_sz.setdefault(code, {})[d] = sz_yi
        size_yi.setdefault(d, {})
        size_yi[d][cat] = size_yi[d].get(cat, 0.0) + sz_yi

    # 差值矩阵：当日 - 前一交易日（时间倒序展示，最新在最上）
    # 仅保留有规模数据且数据完整的交易日；未完整日（如仅部分交易所入库）整行不展示
    date_list = [d for d in show_dates if size_yi.get(d) and d not in _inc]

    # 列序固定（用户指定顺序），不再按成交额动态排序
    cols_sorted = _ETF_FLOW_COLS

    # 逐日分类差值（基金级配对，与展示行同口径）；未完整日不计入
    day_cat_diff: dict[str, dict[str, float]] = {}
    for d in date_list:
        prev_d = cal_asc[cal_asc.index(d) - 1] if cal_asc.index(d) > 0 else None
        if d in _inc or prev_d is None or prev_d in _inc:
            continue
        diffs: dict[str, float] = {}
        for code, cat in fund_cat.items():
            a = fund_sz.get(code, {}).get(prev_d)
            b = fund_sz.get(code, {}).get(d)
            if a is not None and b is not None:
                diffs[cat] = diffs.get(cat, 0.0) + (b - a)
        day_cat_diff[d] = diffs

    out_rows: list[EtfFlowBoardRow] = []
    for d in reversed(date_list):
        prev_d = cal_asc[cal_asc.index(d) - 1] if cal_asc.index(d) > 0 else None
        cur = size_yi.get(d, {})
        if d in _inc or prev_d is None or prev_d in _inc:
            # 当日或前一日数据未完整：差值留空避免误导，规模合计仍展示
            vals: list[float | None] = [None] * len(cols_sorted)
        else:
            diffs = day_cat_diff.get(d, {})
            vals = [round(diffs.get(c, 0.0), 1) for c in cols_sorted]
        # 汇总列：该日已展示分类差值之和（缺失日不计）
        valid = [v for v in vals if v is not None]
        vals.append(round(sum(valid), 1) if valid else None)
        out_rows.append(EtfFlowBoardRow(
            date=f"{d[:4]}-{d[4:6]}-{d[6:]}",
            total=round(sum(cur.get(c, 0.0) for c in cols_sorted), 0),
            vals=vals,
        ))

    # 买入成本：以「净买入额 ÷ 当日指数收盘价」为每日买入的指数份额，
    # 区间成本 = 累计净流入 ÷ 累计份额（VWAP 口径，单位为指数点位）
    idx_codes = sorted({c for c in _ETF_FLOW_INDEX.values()})
    idx_close: dict[str, dict[str, float]] = {c: {} for c in idx_codes}
    sh_close: dict[str, float] = {}
    sh_pct_chg: dict[str, float] = {}
    with db.get_session() as session:
        conn = session.connection()
        for c in idx_codes:
            for r in conn.execute(text(
                "SELECT trade_date, close FROM index_daily "
                "WHERE ts_code = :c AND trade_date >= :d AND close IS NOT NULL"),
                {"c": c, "d": win_start}).fetchall():
                idx_close[c][str(r.trade_date)] = float(r.close)
        for r in conn.execute(text(
            "SELECT trade_date, close, pct_chg FROM index_daily "
            "WHERE ts_code = '000001.SH' AND trade_date >= :d AND close IS NOT NULL"),
            {"d": win_start}).fetchall():
            dd = str(r.trade_date)
            d_fmt = f"{dd[:4]}-{dd[4:6]}-{dd[6:]}"
            sh_close[d_fmt] = round(float(r.close), 2)
            if r.pct_chg is not None:
                sh_pct_chg[d_fmt] = round(float(r.pct_chg), 2)
        session.commit()
    # 缺数据的指数（如中证红利）从 Tushare 懒补并落库
    latest_d = date_list[-1] if date_list else win_start
    api_ = api
    for c in idx_codes:
        if api_ is None:
            continue
        closes = idx_close[c]
        # 窗口内覆盖明显不足（或最新日缺失）时补拉，避免大窗口成本只按局部区间计算
        cal_win = [d for d in cal_asc if d >= win_start]
        covered = sum(1 for d in cal_win if d in closes)
        if closes and covered >= len(cal_win) * 0.9 and latest_d in closes:
            continue
        try:
            df = api_.index_daily(ts_code=c, start_date=win_start, end_date=latest_d)
        except Exception:  # noqa: BLE001
            continue
        if df is None or df.empty:
            continue
        irows = []
        for r in df.itertuples():
            d = str(getattr(r, "trade_date", ""))
            cl = getattr(r, "close", None)
            if not d or cl is None:
                continue
            idx_close[c][d] = float(cl)
            irows.append({"ts_code": c, "trade_date": d, "close": float(cl),
                          "open": getattr(r, "open", None), "high": getattr(r, "high", None),
                          "low": getattr(r, "low", None), "pre_close": getattr(r, "pre_close", None),
                          "pct_chg": getattr(r, "pct_chg", None),
                          "vol": getattr(r, "vol", None), "amount": getattr(r, "amount", None)})
        if irows:
            with db.get_session() as session:
                conn = session.connection()
                conn.execute(text("""
                    INSERT INTO index_daily (ts_code, trade_date, open, high, low, close,
                        pre_close, pct_chg, vol, amount)
                    VALUES (:ts_code, :trade_date, :open, :high, :low, :close,
                        :pre_close, :pct_chg, :vol, :amount)
                    ON CONFLICT(ts_code, trade_date) DO UPDATE SET
                        close=excluded.close, open=excluded.open, high=excluded.high,
                        low=excluded.low, pre_close=excluded.pre_close, pct_chg=excluded.pct_chg,
                        vol=excluded.vol, amount=excluded.amount, updated_at=CURRENT_TIMESTAMP
                """), irows)
                session.commit()

    cost_map: dict[str, EtfFlowCostItem] = {}
    for cat, ic in _ETF_FLOW_INDEX.items():
        if cat not in cols_sorted:
            continue
        closes = idx_close.get(ic, {})
        if not closes:
            continue
        inflow = 0.0  # 区间累计净流入（含赎回）
        buy_amt = 0.0  # 净流入日的累计净买入额
        buy_units = 0.0  # 净流入日累计买入份额（亿元 ÷ 指数点位）
        days_n = 0
        for d, diffs in day_cat_diff.items():
            v = diffs.get(cat)
            cl = closes.get(d)
            if v is None or cl is None or cl <= 0:
                continue
            inflow += v
            # 仅净流入日参与买入成本：赎回日不定价，避免买卖相抵后成本失真
            if v > 0:
                buy_amt += v
                buy_units += v / cl
                days_n += 1
        cost = buy_amt / buy_units if days_n > 0 and buy_units > 1e-9 else None
        cur = closes.get(max(closes))  # 窗口内最新收盘价
        pl = None
        if cost is not None and cur is not None and cost > 0:
            pl = round((cur / cost - 1) * 100, 2)
        cost_map[cat] = EtfFlowCostItem(
            cost=round(cost, 1) if cost is not None else None,
            current=round(cur, 2) if cur is not None else None,
            pl_pct=pl,
            inflow=round(inflow, 1) if days_n > 0 else None,
            days=days_n,
        )

    # 成交额前 20 宽基 ETF 的每日净买入序列（最新交易日成交额排名固定名单）
    top20 = None
    if date_list:
        sel_date = date_list[-1]
        top_items = _etf_top20_broad_items(api, sel_date, fund_name, fund_cat, fund_sz)
        if top_items:
            top_codes = [it.code for it in top_items]
            cal_pos = {d: i for i, d in enumerate(cal_asc)}
            top_rows: list[EtfFlowTopRow] = []
            for d in reversed(date_list):
                i = cal_pos[d]
                prev_d_t = cal_asc[i - 1] if i > 0 else None
                d_fmt = f"{d[:4]}-{d[4:6]}-{d[6:]}"
                if d in _inc or prev_d_t is None or prev_d_t in _inc:
                    top_rows.append(EtfFlowTopRow(date=d_fmt, net_buy=None))
                    continue
                diff = 0.0
                matched = 0
                for code in top_codes:
                    fd = fund_sz.get(code, {})
                    a = fd.get(prev_d_t)
                    b = fd.get(d)
                    if a is not None and b is not None:
                        diff += b - a
                        matched += 1
                top_rows.append(EtfFlowTopRow(date=d_fmt, net_buy=round(diff, 1) if matched else None))
            top20 = EtfFlowTop20(
                selection_date=f"{sel_date[:4]}-{sel_date[4:6]}-{sel_date[6:]}",
                items=top_items,
                rows=top_rows,
            )

    base_resp = EtfFlowBoardResponse(
        cols=cols_sorted + ["汇总"],
        rows=out_rows,
        note="宽基 ETF 按名称聚合，单元格=当日总规模−前一交易日总规模（亿元）；列按最新交易日成交额降序；红=净流入，绿=净流出"
        + ("；数据未完整交易日已隐藏" if any(d in _inc for d in show_dates) else ""),
        cost=cost_map or None,
        sh_close=sh_close or None,
        sh_pct_chg=sh_pct_chg or None,
        top20=top20,
        indicators=None,
    )
    _ETF_FLOW_CACHE[days] = (_time.time(), base_resp)
    indicators = _get_etf_flow_indicators(
        db, api, cols_sorted, latest_d, target_indicator_date,
    )
    return base_resp.model_copy(update={"indicators": indicators})


_ETF_FLOW_RANK_CACHE: dict = {}  # period → (时间戳, EtfFlowRankResponse)
_ETF_FLOW_RANK_TTL = 600  # 秒


@router.get(
    "/etf-flow-rank",
    response_model=EtfFlowRankResponse,
    responses={500: {"model": ErrorResponse}},
    summary="资金看板排行：宽基 ETF 各分类区间累计净流入（亿元），降序",
)
def get_etf_flow_rank(
    period: str = Query("21d", pattern="^(5d|21d|ytd)$", description="5d=近5日 / 21d=近21日 / ytd=今年以来"),
) -> EtfFlowRankResponse:
    """区间累计净流入 = 期末分类合计规模 − 期初分类合计规模（等价于逐日差值求和）。"""
    import time as _time

    from src.storage import DatabaseManager
    from data_provider.tushare_fetcher import TushareFetcher

    cached = _ETF_FLOW_RANK_CACHE.get(period)
    if cached and _time.time() - cached[0] < _ETF_FLOW_RANK_TTL:
        return cached[1]

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        cal = [str(r.d) for r in conn.execute(text(
            "SELECT DISTINCT trade_date AS d FROM index_daily WHERE ts_code='000001.SH' "
            "ORDER BY trade_date DESC LIMIT 300")).fetchall()]
        session.commit()
    if len(cal) < 6:
        raise HTTPException(status_code=503, detail={"error": "no_data", "message": "交易日历不足"})

    api = TushareFetcher.get_instance()._api

    def _fetch_day(d: str) -> None:
        if api is None:
            return
        try:
            df = api.etf_share_size(trade_date=d)
        except Exception:  # noqa: BLE001
            return
        if df is None or df.empty:
            return
        vals = []
        for r in df.itertuples():
            nm = getattr(r, "etf_name", None)
            sz = getattr(r, "total_size", None)
            vals.append({
                "ts_code": str(r.ts_code), "trade_date": str(r.trade_date),
                "etf_name": str(nm) if nm else None,
                "total_size": float(sz) if sz is not None and sz == sz else None,
                "exchange": str(getattr(r, "exchange", "") or ""),
            })
        with db.get_session() as session:
            conn = session.connection()
            conn.execute(text("""
                INSERT INTO etf_share_size_daily (ts_code, trade_date, etf_name, total_size, exchange)
                VALUES (:ts_code, :trade_date, :etf_name, :total_size, :exchange)
                ON CONFLICT(ts_code, trade_date) DO UPDATE SET
                    etf_name=excluded.etf_name, total_size=excluded.total_size, exchange=excluded.exchange
            """), vals)
            session.commit()

    # 期末日选择 + 数据完整性防护：最新交易日数据未完整时回退到最近完整交易日
    latest_d = cal[0]
    with db.get_session() as session:
        conn = session.connection()
        latest_has = conn.execute(text(
            "SELECT COUNT(total_size) FROM etf_share_size_daily WHERE trade_date = :d"
        ), {"d": latest_d}).scalar() or 0
        session.commit()
    if not latest_has:
        _fetch_day(latest_d)

    end_d, _inc_recent = _etf_latest_complete_date(
        db, cal, refetch=lambda d: _etf_fetch_day(db, api, d),
        classifier=_etf_flow_classify,
    )
    if end_d is None:
        # 最近窗口全部未完整时，退回库内最新有规模数据的交易日
        with db.get_session() as session:
            conn = session.connection()
            row = conn.execute(text(
                "SELECT MAX(trade_date) FROM etf_share_size_daily WHERE total_size IS NOT NULL"
            )).fetchone()
            session.commit()
        end_d = str(row[0]) if row and row[0] and str(row[0]) in cal else None
    if end_d is None:
        raise HTTPException(status_code=503, detail={"error": "no_data", "message": "无数据日"})
    end_idx = cal.index(end_d)

    if period == "5d":
        n_seg = 5
    elif period == "21d":
        n_seg = 21
    else:
        last_year_idx = next((i for i, d in enumerate(cal) if d < f"{end_d[:4]}0101"), len(cal) - 1)
        n_seg = max(last_year_idx - end_idx, 1)
    n_seg = min(n_seg, len(cal) - end_idx - 1)

    target_d = cal[end_idx + n_seg]
    with db.get_session() as session:
        conn = session.connection()
        target_has = conn.execute(text(
            "SELECT 1 FROM etf_share_size_daily WHERE trade_date = :d AND total_size IS NOT NULL LIMIT 1"
        ), {"d": target_d}).scalar()
        session.commit()
    if not target_has:
        _fetch_day(target_d)

    # 区间累计净流入 = 逐日基金级配对差值之和（与资金看板热力表逐行口径一致）
    # 缺数基金自动跳过：某日缺值不产生该日差值，待 Tushare 补数后自动修正
    with db.get_session() as session:
        conn = session.connection()
        rows = conn.execute(text(
            "SELECT ts_code, etf_name, trade_date, total_size FROM etf_share_size_daily "
            "WHERE trade_date >= :d"), {"d": target_d}).fetchall()
        session.commit()

    fund_cat: dict[str, str] = {}               # ts_code → 分类
    fund_sz: dict[str, dict[str, float]] = {}   # ts_code → date → 亿
    for r in rows:
        cat = _etf_flow_classify(r.etf_name)
        if cat is None or r.total_size is None:
            continue
        code = str(r.ts_code)
        fund_cat[code] = cat
        fund_sz.setdefault(code, {})[str(r.trade_date)] = float(r.total_size) / 1e4

    # 逐日配对差值累加（每段对应热力表一行）
    diff_sum: dict[str, float] = {}
    seg_dates = cal[end_idx:end_idx + n_seg + 1]
    for i in range(len(seg_dates) - 1):
        d, pd = seg_dates[i], seg_dates[i + 1]
        if d in _inc_recent or pd in _inc_recent:
            continue
        for code, c in fund_cat.items():
            a = fund_sz.get(code, {}).get(pd)
            b = fund_sz.get(code, {}).get(d)
            if a is not None and b is not None:
                diff_sum[c] = diff_sum.get(c, 0.0) + b - a

    items = [EtfFlowRankItem(name=c, value=round(diff_sum[c], 1))
             for c in _ETF_FLOW_COLS if c in diff_sum]
    items.sort(key=lambda it: it.value, reverse=True)

    resp = EtfFlowRankResponse(
        period=period,
        end_date=f"{end_d[:4]}-{end_d[4:6]}-{end_d[6:]}",
        items=items,
    )
    _ETF_FLOW_RANK_CACHE.clear()
    _ETF_FLOW_RANK_CACHE[period] = (_time.time(), resp)
    return resp


# ---------- 资金看板：行业主题 ETF 分类聚合 ----------

_ETF_THEME_KW: dict[str, list[str]] = {
    "港股": ["港股", "恒生", "中概", "纳斯达克", "纳指", "标普", "日经", "海外", "全球", "东南亚", "沙特", "亚太", "美国", "德国", "法国"],
    "半导体": ["半导体", "芯片", "集成电路", "存储"],
    "人工智能": ["人工智能", "AI", "机器人", "算力", "大数据", "云计算", "数据中心", "数字经济", "数据要素"],
    "软件": ["软件", "计算机", "信息技术", "信创", "网络安全", "国产化"],
    "通信": ["通信", "5G", "物联网", "卫星", "低空"],
    "医药医疗": ["医药", "医疗", "卫生", "创新药", "生物", "疫苗", "中药", "健康"],
    "有色": ["有色", "黄金", "稀土", "小金属", "铜", "铝", "白银", "锂矿", "钴"],
    "银行": ["银行"],
    "证券": ["证券", "券商"],
    "游戏传媒": ["游戏", "传媒", "动漫", "影视", "文化"],
    "白酒消费": ["白酒", "酒ETF", "食品", "饮料", "消费", "饮食", "旅游", "酒店", "免税"],
    "煤炭钢铁化工": ["煤炭", "钢铁", "化工", "化纤", "石化", "石油", "油气", "能源", "原油"],
    "汽车": ["新能车", "新能源车", "智能汽车", "汽车", "电池", "锂电", "充电"],
    "军工": ["军工", "国防", "航天", "航空"],
    "光伏": ["光伏", "新能源", "风电"],
    "农业": ["农业", "养殖", "畜牧", "饲料", "渔业", "种业"],
    "电力": ["电力", "公用", "绿色电力", "环保", "水务", "燃气"],
    "机械": ["机械", "工业", "智能制造", "机床", "重工"],
    "电子": ["电子", "消费电子", "面板", "光学", "元器件", "智能穿戴", "VR", "苹果"],
    "地产": ["房地产", "地产", "基建", "建材", "一带一路", "工程"],
    "家电": ["家电", "家用电器", "小家电"],
    "交通物流": ["交通", "运输", "物流", "交运", "航空机场", "港口"],
    "保险": ["保险"],
}

_ETF_THEME_EXCLUDE = [
    "债", "国债", "政金", "信用", "可转债", "城投", "地方债", "同业存单",
    "货币", "现金", "增利",
    "红利", "股息", "央企", "国企", "龙头", "价值", "质量", "治理", "低波",
    "基本面", "自由现金流", "责任", "可持续", "共赢", "市值管理",
]


def _etf_theme_classify(name: str | None) -> str | None:
    """按基金名称归入行业主题分类，非行业主题（宽基/债/货币/策略）返回 None。"""
    if not name:
        return None
    if any(k in name for k in _ETF_THEME_EXCLUDE):
        return None
    for cat, kws in _ETF_THEME_KW.items():
        if any(k in name for k in kws):
            return cat
    return None


def _etf_incomplete_counts(cnts: dict[str, int]) -> set[str]:
    """按相邻交易日判定不完整日：当日有效条数较前一日骤降视为不完整。

    ETF 数量随年份缓增（2025 年末 ~1380 只 → 2026 年末 ~1750 只），
    不能与全局最大值比较，否则旧日期全被误判；相邻对比只抓分批入库造成的突降。
    """
    dates = sorted(cnts)
    inc: set[str] = set()
    for i, d in enumerate(dates):
        if i > 0:
            ref = cnts[dates[i - 1]]
        elif len(dates) > 1:
            ref = cnts[dates[1]]
        else:
            continue
        if ref and cnts[d] < ref * 0.95:
            inc.add(d)
    return inc


_ETF_INCOMPLETE_RECENT_DAYS = 20
_ETF_MISSING_SIZE_RATIO = 0.01


def _etf_incomplete_dates(
    rows,
    *,
    recent_days: int = _ETF_INCOMPLETE_RECENT_DAYS,
    classifier=None,
) -> set:
    """判定 etf_share_size 未完整日（可按看板纳入的 ETF 分类分别判定）。

    除沿用「有效条数较前一日骤降 5%」外，再检查最近交易日中前一日有规模、
    当日却缺失的基金：缺失规模合计占前一日总规模 1% 以上才视为未完整。
    少量小规模基金（如零规模货币 ETF）缺失不会触发隐藏。
    classifier 为 None 时统计全部基金；传入分类函数后仅统计该看板纳入的基金。
    """
    all_dates = sorted({str(r.trade_date) for r in rows})
    if not all_dates:
        return set()
    recent = set(all_dates[-(recent_days + 1):])
    cnt: dict[str, int] = {}
    sizes: dict[str, dict[str, float]] = {}
    for r in rows:
        if r.total_size is None:
            continue
        if classifier is not None and classifier(getattr(r, "etf_name", None)) is None:
            continue
        d = str(r.trade_date)
        cnt[d] = cnt.get(d, 0) + 1
        if d in recent:
            sizes.setdefault(d, {})[str(r.ts_code)] = float(r.total_size)
    if not cnt:
        return set()
    inc = _etf_incomplete_counts(cnt)

    dates = sorted(cnt)
    if len(dates) < 2:
        return inc
    for i, d in enumerate(dates):
        if i == 0 or d not in recent:
            continue
        prev = dates[i - 1]
        prev_funds = sizes.get(prev, {})
        if not prev_funds:
            continue
        missing = prev_funds.keys() - sizes.get(d, {}).keys()
        if not missing:
            continue
        prev_total = sum(prev_funds.values())
        size_ratio = sum(prev_funds[code] for code in missing) / prev_total if prev_total > 0 else 0.0
        if size_ratio >= _ETF_MISSING_SIZE_RATIO:
            inc.add(d)
    return inc


def _etf_fetch_day(db, api, d: str) -> None:
    """从 Tushare 拉取单日 etf_share_size 并 upsert 到本地表（用于懒补与偏少日重拉）。"""
    if api is None:
        return
    try:
        df = api.etf_share_size(trade_date=d)
    except Exception:  # noqa: BLE001
        return
    if df is None or df.empty:
        return
    vals = []
    for r in df.itertuples():
        nm = getattr(r, "etf_name", None)
        sz = getattr(r, "total_size", None)
        vals.append({
            "ts_code": str(r.ts_code), "trade_date": str(r.trade_date),
            "etf_name": str(nm) if nm else None,
            "total_size": float(sz) if sz is not None and sz == sz else None,
            "exchange": str(getattr(r, "exchange", "") or ""),
        })
    with db.get_session() as session:
        conn = session.connection()
        conn.execute(text("""
            INSERT INTO etf_share_size_daily (ts_code, trade_date, etf_name, total_size, exchange)
            VALUES (:ts_code, :trade_date, :etf_name, :total_size, :exchange)
            ON CONFLICT(ts_code, trade_date) DO UPDATE SET
                etf_name=excluded.etf_name, total_size=excluded.total_size, exchange=excluded.exchange
        """), vals)
        session.commit()


def _etf_latest_complete_date(
    db, cal_desc: list[str], refetch=None, classifier=None
) -> tuple[Optional[str], set]:
    """返回最近一个规模数据完整的交易日，并回补最近未完整日（最多 3 个，按分类判定）。"""
    probe = cal_desc[:_ETF_INCOMPLETE_RECENT_DAYS]
    if not probe:
        return None, set()

    def _load():
        with db.get_session() as session:
            conn = session.connection()
            got = conn.execute(text(
                "SELECT ts_code, etf_name, trade_date, total_size FROM etf_share_size_daily "
                "WHERE trade_date >= :d"
            ), {"d": probe[-1]}).fetchall()
            session.commit()
        return got

    rows = _load()
    inc = _etf_incomplete_dates(rows, classifier=classifier)
    if refetch is not None:
        retry = [d for d in probe if d in inc][:3]
        if retry:
            for d in retry:
                refetch(d)
            rows = _load()
            inc = _etf_incomplete_dates(rows, classifier=classifier)
    present = {
        str(r.trade_date)
        for r in rows
        if r.total_size is not None
        and (classifier is None or classifier(getattr(r, "etf_name", None)) is not None)
    }
    end_d = next((d for d in probe if d in present and d not in inc), None)
    return end_d, inc


def _etf_theme_cols_by_turnover(rows, latest_d: str) -> list[str]:
    """主题列序固定（用户指定顺序），与成交额无关。"""
    return [c for c in _ETF_THEME_KW]


_ETF_THEME_BOARD_CACHE: dict = {}  # days → (时间戳, EtfFlowBoardResponse)


@router.get(
    "/etf-theme-board",
    response_model=EtfFlowBoardResponse,
    responses={500: {"model": ErrorResponse}},
    summary="资金看板：行业主题 ETF 按分类聚合的日规模差值热力表（红正绿负）",
)
def get_etf_theme_board(
    days: int = Query(20, ge=5, le=800, description="展示最近 N 个交易日（最大近三年）"),
) -> EtfFlowBoardResponse:
    import time as _time

    from src.storage import DatabaseManager
    from data_provider.tushare_fetcher import TushareFetcher

    cached = _ETF_THEME_BOARD_CACHE.get(days)
    if cached and _time.time() - cached[0] < _ETF_FLOW_TTL:
        return cached[1]

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        have = {str(r.date) for r in conn.execute(
            text("SELECT DISTINCT trade_date AS date FROM etf_share_size_daily")).fetchall()}
        cal = [str(r.d) for r in conn.execute(text(
            "SELECT DISTINCT trade_date AS d FROM index_daily WHERE ts_code='000001.SH' "
            "ORDER BY trade_date DESC LIMIT :n"), {"n": days * 3 + 30}).fetchall()]
        session.commit()
    cal_desc = cal
    cal_asc = sorted(cal_desc, reverse=False)
    if len(cal_asc) < 2:
        raise HTTPException(status_code=503, detail={"error": "no_data", "message": "交易日历不足"})
    show_dates = cal_asc[-days:]
    win_start = cal_asc[-days - 1] if len(cal_asc) > days else cal_asc[0]

    api = TushareFetcher.get_instance()._api
    need = [d for d in cal_desc if d >= win_start and d not in have]
    if need and api is not None:
        for d in need[:8]:
            try:
                df = api.etf_share_size(trade_date=d)
            except Exception:  # noqa: BLE001
                df = None
            if df is None or df.empty:
                continue
            vals = []
            for r in df.itertuples():
                nm = getattr(r, "etf_name", None)
                sz = getattr(r, "total_size", None)
                vals.append({
                    "ts_code": str(r.ts_code), "trade_date": str(r.trade_date),
                    "etf_name": str(nm) if nm else None,
                    "total_size": float(sz) if sz is not None and sz == sz else None,
                    "exchange": str(getattr(r, "exchange", "") or ""),
                })
            with db.get_session() as session:
                conn = session.connection()
                conn.execute(text("""
                    INSERT INTO etf_share_size_daily (ts_code, trade_date, etf_name, total_size, exchange)
                    VALUES (:ts_code, :trade_date, :etf_name, :total_size, :exchange)
                    ON CONFLICT(ts_code, trade_date) DO UPDATE SET
                        etf_name=excluded.etf_name, total_size=excluded.total_size, exchange=excluded.exchange
                """), vals)
                session.commit()

    with db.get_session() as session:
        conn = session.connection()
        rows = conn.execute(text(
            "SELECT ts_code, trade_date, etf_name, total_size FROM etf_share_size_daily "
            "WHERE trade_date >= :d"), {"d": win_start}).fetchall()
        session.commit()
    if not rows:
        raise HTTPException(status_code=503, detail={"error": "no_data",
            "message": "etf_share_size_daily 无数据，请先运行 scripts/backfill_etf_share_size.py"})

    # 未完整日（etf_share_size 分批入库）按本看板纳入的 ETF 分类判定并重拉，待 Tushare 更新后恢复完整显示
    _inc = _etf_incomplete_dates(rows, classifier=_etf_theme_classify)
    _refetch = [d for d in cal_desc if d in _inc][:3]  # 最近优先，单次最多 3 个
    for d in _refetch:
        _etf_fetch_day(db, api, d)
    if _refetch:
        with db.get_session() as session:
            conn = session.connection()
            rows = conn.execute(text(
                "SELECT ts_code, trade_date, etf_name, total_size FROM etf_share_size_daily "
                "WHERE trade_date >= :d"), {"d": win_start}).fetchall()
            session.commit()
        _inc = _etf_incomplete_dates(rows, classifier=_etf_theme_classify)

    size_yi: dict[str, dict[str, float]] = {d: {} for d in cal_asc if d >= win_start}
    fund_cat: dict[str, str] = {}               # ts_code → 分类
    fund_sz: dict[str, dict[str, float]] = {}   # ts_code → date → 亿
    for r in rows:
        cat = _etf_theme_classify(r.etf_name)
        if cat is None or r.total_size is None:
            continue
        d = str(r.trade_date)
        sz_yi = float(r.total_size) / 1e4
        code = str(r.ts_code)
        fund_cat[code] = cat
        fund_sz.setdefault(code, {})[d] = sz_yi
        size_yi.setdefault(d, {})
        size_yi[d][cat] = size_yi[d].get(cat, 0.0) + sz_yi
    funds_by_cat: dict[str, list[str]] = {}
    for code, cat in fund_cat.items():
        funds_by_cat.setdefault(cat, []).append(code)
    cal_pos = {d: i for i, d in enumerate(cal_asc)}

    # 仅保留有规模数据且数据完整的交易日；未完整日（如仅部分交易所入库）整行不展示
    date_list = [d for d in show_dates if size_yi.get(d) and d not in _inc]
    if not date_list:
        raise HTTPException(status_code=503, detail={"error": "no_data", "message": "窗口内无数据"})

    # 列：仅保留窗口内有数据的分类，按最新交易日成交额降序
    latest_d = date_list[-1]
    cols_sorted = _etf_theme_cols_by_turnover(rows, latest_d)
    cols_sorted = [c for c in cols_sorted if any(c in size_yi[d] for d in date_list)]

    out_rows: list[EtfFlowBoardRow] = []
    for d in reversed(date_list):
        i = cal_pos[d]
        prev_d = cal_asc[i - 1] if i > 0 else None
        cur = size_yi.get(d, {})
        prev = size_yi.get(prev_d, {}) if prev_d else {}
        if d in _inc or prev_d is None or prev_d in _inc:
            # 当日或前一日数据未完整：差值留空避免误导，规模合计仍展示
            vals: list[float | None] = [None] * len(cols_sorted)
        else:
            vals = []
            for c in cols_sorted:
                # 基金级配对差值：仅统计前后两日都有值的基金，避免缺数日产生假流出
                diff = 0.0
                for code in funds_by_cat.get(c, ()):
                    fd = fund_sz.get(code, {})
                    a = fd.get(prev_d)
                    b = fd.get(d)
                    if a is not None and b is not None:
                        diff += b - a
                vals.append(round(diff, 1))
        valid = [v for v in vals if v is not None]
        vals.append(round(sum(valid), 1) if valid else None)
        out_rows.append(EtfFlowBoardRow(
            date=f"{d[:4]}-{d[4:6]}-{d[6:]}",
            total=round(sum(cur.get(c, 0.0) for c in cols_sorted), 0),
            vals=vals,
        ))

    resp = EtfFlowBoardResponse(
        cols=cols_sorted + ["汇总"],
        rows=out_rows,
        note="行业主题 ETF 按名称聚合，单元格=当日总规模−前一交易日总规模（亿元）；列按最新交易日成交额降序；红=净流入，绿=净流出"
        + ("；数据未完整交易日已隐藏" if any(d in _inc for d in show_dates) else ""),
    )
    _ETF_THEME_BOARD_CACHE[days] = (_time.time(), resp)
    return resp


_ETF_THEME_RANK_CACHE: dict = {}  # period → (时间戳, EtfFlowRankResponse)


@router.get(
    "/etf-theme-rank",
    response_model=EtfFlowRankResponse,
    responses={500: {"model": ErrorResponse}},
    summary="资金看板排行：行业主题 ETF 各分类区间累计净流入（亿元），降序",
)
def get_etf_theme_rank(
    period: str = Query("21d", pattern="^(5d|21d|ytd)$"),
) -> EtfFlowRankResponse:
    import time as _time

    from src.storage import DatabaseManager
    from data_provider.tushare_fetcher import TushareFetcher

    cached = _ETF_THEME_RANK_CACHE.get(period)
    if cached and _time.time() - cached[0] < _ETF_FLOW_RANK_TTL:
        return cached[1]

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        cal = [str(r.d) for r in conn.execute(text(
            "SELECT DISTINCT trade_date AS d FROM index_daily WHERE ts_code='000001.SH' "
            "ORDER BY trade_date DESC LIMIT 300")).fetchall()]
        session.commit()
    if len(cal) < 6:
        raise HTTPException(status_code=503, detail={"error": "no_data", "message": "交易日历不足"})

    api = TushareFetcher.get_instance()._api

    def _fetch_day(d: str) -> None:
        if api is None:
            return
        try:
            df = api.etf_share_size(trade_date=d)
        except Exception:  # noqa: BLE001
            return
        if df is None or df.empty:
            return
        vals = []
        for r in df.itertuples():
            nm = getattr(r, "etf_name", None)
            sz = getattr(r, "total_size", None)
            vals.append({
                "ts_code": str(r.ts_code), "trade_date": str(r.trade_date),
                "etf_name": str(nm) if nm else None,
                "total_size": float(sz) if sz is not None and sz == sz else None,
                "exchange": str(getattr(r, "exchange", "") or ""),
            })
        with db.get_session() as session:
            conn = session.connection()
            conn.execute(text("""
                INSERT INTO etf_share_size_daily (ts_code, trade_date, etf_name, total_size, exchange)
                VALUES (:ts_code, :trade_date, :etf_name, :total_size, :exchange)
                ON CONFLICT(ts_code, trade_date) DO UPDATE SET
                    etf_name=excluded.etf_name, total_size=excluded.total_size, exchange=excluded.exchange
            """), vals)
            session.commit()

    # 期末日选择 + 数据完整性防护：最新交易日数据未完整时回退到最近完整交易日
    latest_d = cal[0]
    with db.get_session() as session:
        conn = session.connection()
        latest_has = conn.execute(text(
            "SELECT COUNT(total_size) FROM etf_share_size_daily WHERE trade_date = :d"
        ), {"d": latest_d}).scalar() or 0
        session.commit()
    if not latest_has:
        _fetch_day(latest_d)

    end_d, _inc_recent = _etf_latest_complete_date(
        db, cal, refetch=lambda d: _etf_fetch_day(db, api, d),
        classifier=_etf_theme_classify,
    )
    if end_d is None:
        # 最近窗口全部未完整时，退回库内最新有规模数据的交易日
        with db.get_session() as session:
            conn = session.connection()
            row = conn.execute(text(
                "SELECT MAX(trade_date) FROM etf_share_size_daily WHERE total_size IS NOT NULL"
            )).fetchone()
            session.commit()
        end_d = str(row[0]) if row and row[0] and str(row[0]) in cal else None
    if end_d is None:
        raise HTTPException(status_code=503, detail={"error": "no_data", "message": "无数据日"})
    end_idx = cal.index(end_d)

    if period == "5d":
        n_seg = 5
    elif period == "21d":
        n_seg = 21
    else:
        last_year_idx = next((i for i, d in enumerate(cal) if d < f"{end_d[:4]}0101"), len(cal) - 1)
        n_seg = max(last_year_idx - end_idx, 1)
    n_seg = min(n_seg, len(cal) - end_idx - 1)

    target_d = cal[end_idx + n_seg]
    with db.get_session() as session:
        conn = session.connection()
        target_has = conn.execute(text(
            "SELECT 1 FROM etf_share_size_daily WHERE trade_date = :d AND total_size IS NOT NULL LIMIT 1"
        ), {"d": target_d}).scalar()
        session.commit()
    if not target_has:
        _fetch_day(target_d)

    # 区间累计净流入 = 逐日基金级配对差值之和（与资金看板热力表逐行口径一致）
    # 缺数基金自动跳过：某日缺值不产生该日差值，待 Tushare 补数后自动修正
    with db.get_session() as session:
        conn = session.connection()
        rows = conn.execute(text(
            "SELECT ts_code, etf_name, trade_date, total_size FROM etf_share_size_daily "
            "WHERE trade_date >= :d"), {"d": target_d}).fetchall()
        session.commit()

    fund_cat: dict[str, str] = {}               # ts_code → 分类
    fund_sz: dict[str, dict[str, float]] = {}   # ts_code → date → 亿
    for r in rows:
        cat = _etf_theme_classify(r.etf_name)
        if cat is None or r.total_size is None:
            continue
        code = str(r.ts_code)
        fund_cat[code] = cat
        fund_sz.setdefault(code, {})[str(r.trade_date)] = float(r.total_size) / 1e4

    # 逐日配对差值累加（每段对应热力表一行）
    diff_sum: dict[str, float] = {}
    seg_dates = cal[end_idx:end_idx + n_seg + 1]
    for i in range(len(seg_dates) - 1):
        d, pd = seg_dates[i], seg_dates[i + 1]
        if d in _inc_recent or pd in _inc_recent:
            continue
        for code, c in fund_cat.items():
            a = fund_sz.get(code, {}).get(pd)
            b = fund_sz.get(code, {}).get(d)
            if a is not None and b is not None:
                diff_sum[c] = diff_sum.get(c, 0.0) + b - a

    items = [EtfFlowRankItem(name=c, value=round(diff_sum[c], 1))
             for c in _ETF_THEME_KW if c in diff_sum]
    items.sort(key=lambda it: it.value, reverse=True)

    resp = EtfFlowRankResponse(
        period=period,
        end_date=f"{end_d[:4]}-{end_d[4:6]}-{end_d[6:]}",
        items=items,
    )
    _ETF_THEME_RANK_CACHE.clear()
    _ETF_THEME_RANK_CACHE[period] = (_time.time(), resp)
    return resp


_OVERLAY_SYMBOL_CACHE: tuple[float, list[tuple[str, str, str, str, str]]] = (0.0, [])
_OVERLAY_SYMBOL_TTL = 600


def _name_pinyin(name: str) -> tuple[str, str]:
    """返回 (全拼, 首字母缩写)，均小写；pypinyin 缺失时返回空串。"""
    try:
        from pypinyin import lazy_pinyin
    except Exception:
        return "", ""
    parts = lazy_pinyin(name or "")
    full = "".join(parts).lower()
    abbr = "".join(p[0] for p in parts if p).lower()
    return full, abbr


def _overlay_symbol_catalog() -> list[tuple[str, str, str, str, str]]:
    """A 股 + 港股通代码/名称目录（10 分钟缓存，含拼音），供叠加搜索与名称解析共用。"""
    import time as _time
    global _OVERLAY_SYMBOL_CACHE
    ts, cached = _OVERLAY_SYMBOL_CACHE
    if cached and _time.time() - ts < _OVERLAY_SYMBOL_TTL:
        return cached
    from src.storage import DatabaseManager
    by_key: dict[tuple[str, str], str] = {}
    with DatabaseManager().get_session() as session:
        conn = session.connection()
        for r in conn.execute(text(
            "SELECT code, name FROM realtime_spot WHERE name IS NOT NULL AND name != ''"
        )).fetchall():
            c = str(r[0]).strip().split(".")[0]
            if len(c) == 6 and c.isdigit():
                by_key[("A", c)] = str(r[1]).strip()
        for r in conn.execute(text(
            "SELECT code, name FROM popularity_rank WHERE name IS NOT NULL AND name != '' "
            "AND name NOT LIKE 'N%' AND name NOT LIKE 'C%' AND name NOT LIKE 'XD%' "
            "ORDER BY trade_date DESC"
        )).fetchall():
            c = str(r[0]).strip().split(".")[0]
            if len(c) == 6 and c.isdigit():
                by_key.setdefault(("A", c), str(r[1]).strip())
        for r in conn.execute(text(
            "SELECT hk_code, name FROM ("
            "SELECT hk_code, name, ROW_NUMBER() OVER (PARTITION BY hk_code ORDER BY trade_date DESC) rn "
            "FROM hk_ggt_component WHERE name IS NOT NULL AND name != '') WHERE rn = 1"
        )).fetchall():
            c = str(r[0]).strip().zfill(5)
            by_key[("HK", c)] = str(r[1]).strip()
        session.commit()
    catalog = [(m, c, n, *_name_pinyin(n)) for (m, c), n in by_key.items()]
    _OVERLAY_SYMBOL_CACHE = (_time.time(), catalog)
    return catalog


def _resolve_overlay_symbol(raw: str, market: Optional[str] = None) -> tuple[str, str, Optional[str]]:
    """把用户输入的代码、名称或拼音解析为 (market, code, name)。"""
    q = (raw or "").strip().upper()
    pool = _overlay_symbol_catalog()
    if market in ("A", "HK"):
        pool = [x for x in pool if x[0] == market]
    for m, c, n, *_ in pool:
        if q == c or q in (f"{c}.HK", f"HK{c}", f"HK.{c}", f"{c}.SH", f"{c}.SZ", f"{c}.BJ"):
            return m, c, n
    bare = q.replace(".HK", "").replace("HK", "").strip()
    if bare.isdigit():
        if market == "HK" or (market is None and len(bare) <= 5):
            c = bare.zfill(5)
            return "HK", c, next((n for m, cc, n, *_ in pool if m == "HK" and cc == c), None)
        if len(bare) == 6:
            return "A", bare, next((n for m, cc, n, *_ in pool if m == "A" and cc == bare), None)
    is_ascii = q.isascii()
    exact = [(m, c, n) for m, c, n, pf, pa in pool if q == n.upper() or (is_ascii and q in (pf.upper(), pa.upper()))]
    if len(exact) == 1:
        return exact[0]
    if len(exact) > 1:
        cands = "、".join(f"{'A股' if m == 'A' else '港股'} {c} {n}" for m, c, n in exact[:6])
        raise HTTPException(status_code=400, detail=f"「{raw}」匹配到多个标的（{cands}），请在下拉中选择")
    hits = [(m, c, n) for m, c, n, pf, pa in pool
            if (q in n.upper()) or (is_ascii and (q in pf.upper() or (len(q) >= 2 and q in pa.upper())))]
    if len(hits) == 1:
        return hits[0]
    if hits:
        cands = "、".join(f"{'A股' if m == 'A' else '港股'} {c} {n}" for m, c, n in hits[:6])
        more = f" 等 {len(hits)} 个" if len(hits) > 6 else ""
        raise HTTPException(status_code=400, detail=f"「{raw}」匹配到多个标的（{cands}{more}），请在下拉中选择")
    raise HTTPException(status_code=400, detail="未找到匹配的 A 股 / 港股代码、名称或拼音")


@router.get("/overlay-symbols", response_model=OverlaySymbolSearchResponse)
def search_overlay_symbols(q: str = Query("", description="A 股 / 港股代码、名称或拼音关键字")):
    """按代码、名称或拼音搜索可叠加标的（A 股 + 港股通），精确匹配优先。"""
    query = (q or "").strip().upper()
    if not query:
        return OverlaySymbolSearchResponse(items=[])
    is_ascii = query.isascii()
    exact_code: list[tuple[str, str, str]] = []
    exact_name: list[tuple[str, str, str]] = []
    prefix: list[tuple[str, str, str]] = []
    contains: list[tuple[str, str, str]] = []
    for m, c, n, pf, pa in _overlay_symbol_catalog():
        nu = n.upper()
        pfu, pau = pf.upper(), pa.upper()
        if query == c or query in (f"{c}.HK", f"HK{c}", f"{c}.SH", f"{c}.SZ", f"{c}.BJ"):
            exact_code.append((m, c, n))
        elif query == nu or (is_ascii and query in (pfu, pau)):
            exact_name.append((m, c, n))
        elif c.startswith(query) or nu.startswith(query) or (is_ascii and (pfu.startswith(query) or pau.startswith(query))):
            prefix.append((m, c, n))
        elif query in c or query in nu or (is_ascii and (query in pfu or (len(query) >= 2 and query in pau))):
            contains.append((m, c, n))
    seen: set[tuple[str, str]] = set()
    items: list[OverlaySymbolItem] = []
    for m, c, n in exact_code + exact_name + prefix + contains:
        if (m, c) in seen:
            continue
        seen.add((m, c))
        items.append(OverlaySymbolItem(market=m, code=c, name=n))
        if len(items) >= 20:
            break
    return OverlaySymbolSearchResponse(items=items)


@router.get("/stock-period-series", response_model=StockPeriodSeriesResponse)
def get_stock_period_series(
    code: str = Query(..., description="A 股 / 港股代码或股票名称"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
    market: Optional[str] = Query(None, description="A / HK，不传自动识别"),
    include_score: bool = Query(False, description="是否附带逐日 v2 技术评分"),
):
    """返回 A 股（后复权）/ 港股（不复权）在 [start, end] 的收盘序列（按上证交易日历对齐）。

    ``include_score=true`` 时附带当日 v2 技术评分，供机会风险主图悬浮 tooltip 使用；
    默认不计算，避免收藏/排行批量预取时产生额外开销。
    """
    try:
        date.fromisoformat(start)
        date.fromisoformat(end)
    except ValueError:
        raise HTTPException(status_code=400, detail="日期格式需为 YYYY-MM-DD")
    if start > end:
        raise HTTPException(status_code=400, detail="开始日期不能晚于结束日期")
    mkt, norm, name = _resolve_overlay_symbol(code, market)

    from src.storage import DatabaseManager
    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        cal = [str(r[0]) for r in conn.execute(text(
            "SELECT trade_date FROM index_daily WHERE ts_code = '000001.SH' "
            "AND trade_date >= :a AND trade_date <= :b ORDER BY trade_date"),
            {"a": start.replace("-", ""), "b": end.replace("-", "")}).fetchall()]
        if mkt == "A":
            srows = conn.execute(text(
                "SELECT date, close FROM stock_daily WHERE code = :c AND date >= :a AND date <= :b "
                "AND close IS NOT NULL ORDER BY date"),
                {"c": norm, "a": start, "b": end}).fetchall()
            arows = conn.execute(text(
                "SELECT trade_date, adj_factor FROM stock_adj_factor WHERE code = :c "
                "AND trade_date >= :a AND trade_date <= :b"),
                {"c": norm, "a": start, "b": end}).fetchall()
            if not name:
                name_row = conn.execute(text(
                    "SELECT name FROM realtime_spot WHERE code = :c AND name IS NOT NULL AND name != '' "
                    "ORDER BY updated_at DESC LIMIT 1"), {"c": norm}).fetchone()
                if not name_row:
                    name_row = conn.execute(text(
                        "SELECT name FROM stock_announcement WHERE code = :c AND name IS NOT NULL AND name != '' "
                        "ORDER BY ann_date DESC LIMIT 1"), {"c": norm}).fetchone()
                name = str(name_row[0]) if name_row else None
        else:
            srows = conn.execute(text(
                "SELECT trade_date, close FROM hk_stock_daily WHERE hk_code = :c "
                "AND trade_date >= :a AND trade_date <= :b AND close IS NOT NULL ORDER BY trade_date"),
                {"c": norm, "a": start.replace("-", ""), "b": end.replace("-", "")}).fetchall()
            arows = []
            if not name:
                name_row = conn.execute(text(
                    "SELECT name FROM hk_ggt_component WHERE hk_code = :c AND name IS NOT NULL AND name != '' "
                    "ORDER BY trade_date DESC LIMIT 1"), {"c": norm}).fetchone()
                name = str(name_row[0]) if name_row else None
        session.commit()

    def _iso(v: object) -> str:
        s = "".join(ch for ch in str(v) if ch.isdigit())[:8]
        return f"{s[:4]}-{s[4:6]}-{s[6:]}"

    cal_fmt = {f"{d[:4]}-{d[4:6]}-{d[6:]}" for d in cal}
    adj = {_iso(r[0]): float(r[1]) for r in arows if r[1] is not None}
    pts = []
    for r in srows:
        d = _iso(r[0])
        if cal_fmt and d not in cal_fmt:
            continue
        close = float(r[1]) * (adj.get(d, 1.0) if mkt == "A" else 1.0)
        pts.append(StockPeriodPoint(date=d, close=round(close, 4)))
    if include_score and pts:
        try:
            score_by_date = _stock_score_periods(mkt, norm, pts[-1].date)
            for point in pts:
                point.score = score_by_date.get(point.date)
        except Exception:  # noqa: BLE001 - 评分失败不应影响叠加行情曲线
            logger.warning("stock period scores failed for %s %s", mkt, norm, exc_info=True)
    return StockPeriodSeriesResponse(code=norm, name=name, market=mkt, points=pts)


@router.get("/top-movers", response_model=TopMoversResponse)
def get_top_movers(
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
    market: str = Query("A", description="目前仅支持 A（A股全市场）"),
    board: str = Query("all", pattern="^(all|cyb|star)$", description="分段用 KDJ 曲线：all=全市场 cyb=创业板 star=科创板"),
    limit: int = Query(20, ge=1, le=50, description="A股返回条数"),
    hk_limit: int = Query(10, ge=0, le=50, description="港股通返回条数"),
    min_seg_ratio: float = Query(0.8, ge=0.0, le=1.0, description="最少覆盖上升段比例（过滤新股/长期停牌）"),
    segment_mode: str = Query(
        "history",
        pattern="^(history|causal)$",
        description="上升段口径：history=历史回测之字分段，causal=因果判断分段",
    ),
):
    """返回 [start, end] 区间内 A 股/港股通「上升段累计涨幅」（指定板块风险曲线上升段，段内首末收盘复利）从高到低前 limit 名。

    history：board 对应的超买占比曲线（all=market_kdj_daily，cyb/star=板块成分股实时计算
    带 30 分钟缓存）→ 3 日居中平滑 → 之字转折分段（≥2pct）；
    causal：起点为每个交易日向前滚动截取1年历史启动点（仅用截至当日已确认的数据），
    风险值低于启动点风险中位数且机会值高于启动点机会值中位数；候选起点再按「下一交易日
    评分下降且风险值上升」逐日后移；结束沿用旧版综合评分分档连降分段的结束日；
    两者均裁剪到窗口 → 段内首末有值收盘复利。A 股与港股通使用同一组分段。
    """
    try:
        date.fromisoformat(start)
        date.fromisoformat(end)
    except ValueError:
        raise HTTPException(status_code=400, detail="日期格式需为 YYYY-MM-DD")
    if start > end:
        raise HTTPException(status_code=400, detail="开始日期不能晚于结束日期")
    mode = segment_mode if isinstance(segment_mode, str) else "history"

    # 标准窗口（1月/3月/1年/3年/5年/全量）直接复用每日盘后落库的排行榜快照，避免抽屉每次重新计算
    if (
        market == "A"
        and mode == "history"
        and abs(min_seg_ratio - _OPRISK_RANK_MIN_SEG_RATIO) < 1e-9
        and limit <= _OPRISK_RANK_LIMIT_A
        and hk_limit <= _OPRISK_RANK_LIMIT_HK
    ):
        snapshot = _load_latest_oprisk_rise_rank_snapshot()
        if snapshot is not None:
            board_snapshot = next((b for b in snapshot.boards if b.board == board), None)
            window = next(
                (w for w in (board_snapshot.windows if board_snapshot else [])
                 if w.start == start and w.end == end),
                None,
            )
            if window is not None:
                items = [
                    TopMoverItem(
                        code=it.code, name=it.name, pct=it.pct,
                        days=it.days, segs_total=it.segs_total,
                    )
                    for it in window.items if it.market == "A"
                ][:limit]
                hk_items = [
                    TopMoverItem(
                        code=it.code, name=it.name, pct=it.pct,
                        days=it.days, segs_total=it.segs_total,
                    )
                    for it in window.items if it.market == "HK"
                ][:hk_limit]
                return TopMoversResponse(start=start, end=end, items=items, hk_items=hk_items)

    # 分段用 KDJ 曲线：all 读落库表；cyb/star 复用板块 breadth（30 分钟缓存）
    from src.market_kdj import hs_a_share_filter
    from src.storage import DatabaseManager
    db = DatabaseManager()
    if mode == "causal":
        if board != "all":
            board_resp = _board_kdj_breadth(board)
            dates, rise = _oprisk_causal_points_series(board_resp.points)
        else:
            with db.get_session() as session:
                conn = session.connection()
                causal_rows = conn.execute(text(
                    "SELECT date, over_pct, under_pct FROM market_kdj_daily ORDER BY date"
                )).fetchall()
                session.commit()
            dates, rise = _oprisk_causal_all_series(causal_rows)
        if not dates:
            raise HTTPException(status_code=404, detail={"error": "not_found",
                "message": "KDJ 曲线为空"})
    else:
        if board != "all":
            board_resp = _board_kdj_breadth(board)
            kdj_rows = [(p.date, p.over_pct) for p in board_resp.points if p.over_pct is not None]
            if not kdj_rows:
                raise HTTPException(status_code=404, detail={"error": "not_found",
                    "message": f"板块 {board} KDJ 曲线为空"})
        else:
            with db.get_session() as session:
                conn = session.connection()
                kdj_rows = conn.execute(text(
                    "SELECT date, over_pct FROM market_kdj_daily WHERE over_pct IS NOT NULL ORDER BY date")).fetchall()
                session.commit()
            if not kdj_rows:
                raise HTTPException(status_code=404, detail={"error": "not_found",
                    "message": "market_kdj_daily 无数据，请先运行 scripts/backfill_kdj_breadth.py"})
        dates = [str(r[0]) for r in kdj_rows]
        rise = _oprisk_rank_rise_segments([float(r[1]) for r in kdj_rows])

    # 上升段裁剪到 [start, end] 窗口
    i_start = next((i for i, d in enumerate(dates) if d >= start), -1)
    i_end = max((i for i, d in enumerate(dates) if d <= end), default=-1)
    segs: list[tuple[str, str]] = []
    for a, b in rise:
        ca, cb = max(a, i_start), min(b, i_end)
        if i_start < 0 or i_end < i_start or cb < ca:
            continue
        segs.append((dates[ca], dates[cb]))

    with db.get_session() as session:
        conn = session.connection()

        # 逐股按段内首末后复权收盘复利（pandas 向量化，避免百万行逐行 Python 循环被 GIL 拖死）
        rows = conn.execute(text(
            "SELECT s.code AS code, s.date AS date, s.close AS close, a.adj_factor AS adj_factor"
            " FROM stock_daily s"
            " LEFT JOIN stock_adj_factor a ON a.code = s.code AND a.trade_date = s.date"
            " WHERE s.date >= :a AND s.date <= :b AND s.close IS NOT NULL"
            f" AND {hs_a_share_filter('s')}"),
            {"a": start, "b": end}).fetchall()

        # 港股通：最新快照成份集 + 港股日线窗口数据（trade_date 为 YYYYMMDD，无复权因子）
        hk_start8, hk_end8 = start.replace("-", ""), end.replace("-", "")
        latest_comp = conn.execute(text("SELECT MAX(trade_date) FROM hk_ggt_component")).scalar()
        hk_comp: dict[str, str] = {}
        hk_names: dict[str, str] = {}
        if latest_comp:
            for r in conn.execute(text(
                "SELECT hk_code, name FROM hk_ggt_component WHERE trade_date = :d"),
                {"d": latest_comp}).fetchall():
                code = str(r[0])
                hk_comp[code] = str(r[1] or "")
                if r[1]:
                    hk_names[code] = str(r[1])
        hk_rows = conn.execute(text(
            "SELECT hk_code, trade_date, close FROM hk_stock_daily"
            " WHERE trade_date >= :a AND trade_date <= :b AND close IS NOT NULL"),
            {"a": hk_start8, "b": hk_end8}).fetchall()
        session.commit()

    import pandas as _pd
    df = _pd.DataFrame(rows, columns=["code", "date", "close", "adj_factor"])
    df["adj_factor"] = _pd.to_numeric(df["adj_factor"], errors="coerce").fillna(1.0)
    df["ac"] = df["close"].astype(float) * df["adj_factor"]
    df = df.sort_values(["code", "date"], kind="stable")

    def _compound_top(frame: "_pd.DataFrame", seg_list, min_valid: int, top_limit: int):
        """段内首末 ac 复利 → (pct, valid) 两个 Series，截取前 top_limit 名。"""
        prod = _pd.Series(1.0, index=frame["code"].unique())
        valid = _pd.Series(0, index=prod.index)
        # 先按日期排序，用 searchsorted 取每段切片；避免每段都对全表做布尔过滤
        # （全量 2020 起约 4M 行 × 70+ 段，逐段全表过滤会超过前端 300s 超时）。
        by_date = frame.sort_values("date", kind="stable")
        date_values = by_date["date"].to_numpy()
        for seg_a, seg_b in seg_list:
            left = date_values.searchsorted(seg_a, side="left")
            right = date_values.searchsorted(seg_b, side="right")
            if left >= right:
                continue
            sub = by_date.iloc[left:right]
            g = sub.groupby("code", sort=False)["ac"]
            f, l, n = g.first(), g.last(), g.count()
            ok = (f > 0) & (l > 0) & (n > 0)
            ratio = (l[ok] / f[ok])
            prod = prod.mul(ratio, fill_value=1.0)
            valid = valid.add(ok.astype(int), fill_value=0)
        pct = ((prod - 1.0) * 100.0).round(2)
        pick = (valid[valid >= min_valid]).index
        top = pct.loc[pick].sort_values(ascending=False).head(top_limit)
        return top, valid.loc[top.index]

    total_segs = len(segs)
    items: list[TopMoverItem] = []
    hk_items: list[TopMoverItem] = []
    import math as _math
    if total_segs:
        min_valid = max(1, _math.ceil(min_seg_ratio * total_segs) if min_seg_ratio > 0 else 1)

        # A 股 Top
        top, valid = _compound_top(df, segs, min_valid, limit)
        names: dict = {}
        codes = [str(c) for c in top.index]
        with db.get_session() as session:
            conn = session.connection()
            for i in range(0, len(codes), 500):
                chunk = codes[i:i + 500]
                ph = ",".join(f":c{j}" for j in range(len(chunk)))
                nrs = conn.execute(text(
                    f"SELECT code, name FROM realtime_spot WHERE code IN ({ph}) "
                    "AND name IS NOT NULL AND name != ''"),
                    {f"c{j}": c for j, c in enumerate(chunk)}).fetchall()
                for nr in nrs:
                    names.setdefault(str(nr[0]), str(nr[1]))
            session.commit()
        for c in codes:
            items.append(TopMoverItem(
                code=str(c),
                name=names.get(str(c)),
                pct=float(top.loc[c]),
                days=int(valid.loc[c]),
                segs_total=total_segs,
            ))

        # 港股通 Top（同一套上升段，段内首末原始收盘复利；无复权因子）
        if hk_limit > 0 and hk_comp and hk_rows:
            hk_df = _pd.DataFrame(hk_rows, columns=["code", "date", "close"])
            hk_df = hk_df[hk_df["code"].isin(hk_comp.keys())]
            if not hk_df.empty:
                hk_df["ac"] = hk_df["close"].astype(float)
                hk_df = hk_df.sort_values(["code", "date"], kind="stable")
                hk_segs = [(a.replace("-", ""), b.replace("-", "")) for a, b in segs]
                hk_top, hk_valid = _compound_top(hk_df, hk_segs, min_valid, hk_limit)
                for c in [str(x) for x in hk_top.index]:
                    hk_items.append(TopMoverItem(
                        code=str(c),
                        name=hk_names.get(str(c)),
                        pct=float(hk_top.loc[c]),
                        days=int(hk_valid.loc[c]),
                        segs_total=total_segs,
                    ))
    return TopMoversResponse(start=start, end=end, items=items, hk_items=hk_items)


# ---------- 机会风险·上升段累计收益排行（全市场/创业板/科创板 × 1月~全量） ----------

_OPRISK_RANK_BOARDS: tuple[tuple[str, str], ...] = (
    ("all", "全市场"),
    ("cyb", "创业板"),
    ("star", "科创板"),
)
_OPRISK_RANK_WINDOWS: tuple[tuple[str, str, Optional[int]], ...] = (
    ("1m", "1月", 31),
    ("3m", "3月", 92),
    ("1y", "1年", 366),
    ("3y", "3年", 1096),
    ("5y", "5年", 1826),
    ("all", "全量", None),
)
_OPRISK_RANK_LIMIT_A = 10
_OPRISK_RANK_LIMIT_HK = 5
_OPRISK_SCORE_RANK_LIMIT_A = 5
_OPRISK_SCORE_RANK_LIMIT_HK = 3
_OPRISK_RANK_MIN_SEG_RATIO = 0.8
_OPRISK_RANK_CACHE: dict = {}
_OPRISK_RANK_CACHE_TTL = 1800
_OPRISK_RANK_LOCK = threading.Lock()
_OPRISK_RANK_SNAPSHOT_TABLE = "market_oprisk_rise_rank"
_OPRISK_RANK_SNAPSHOT_VERSION = 14
_OPRISK_BOARD_SNAPSHOT_TABLE = "market_oprisk_board_snapshot"
_OPRISK_SCORE_HISTORY_TABLE = "market_oprisk_score_history"
_OPRISK_SCORE_HISTORY_LOCK = threading.Lock()
_OPRISK_STRATEGY_SNAPSHOT_TABLE = "market_oprisk_strategy_summary"
_OPRISK_STRATEGY_SNAPSHOT_TABLE_CAUSAL = "market_oprisk_strategy_summary_causal"
_OPRISK_STRATEGY_SNAPSHOT_VERSION = 7
_OPRISK_STRATEGY_LOCK = threading.Lock()
_OPRISK_CAUSAL_WINDOW_DAYS = 366
_OPRISK_STRATEGIES: tuple[tuple[str, str, str, str, str], ...] = (
    ("cyb-return", "cyb", "创业板", "return", "收益榜"),
    ("cyb-win", "cyb", "创业板", "win_rate", "胜率榜"),
    ("star-return", "star", "科创板", "return", "收益榜"),
    ("star-win", "star", "科创板", "win_rate", "胜率榜"),
)


def _normalize_oprisk_segment_mode(segment_mode: Optional[str]) -> str:
    """校验机会风险时段口径：history 历史回测 / causal 因果判断。"""
    mode = str(segment_mode or "history").strip().lower()
    if mode not in ("history", "causal"):
        raise HTTPException(status_code=400, detail={
            "error": "bad_request",
            "message": "segment_mode 仅支持 history / causal",
        })
    return mode


def _oprisk_smooth3_values(vals: list[float]) -> list[float]:
    """3 日居中平滑；末尾两点没有完整居中窗口，保留真实值。"""
    sm: list[float] = []
    for i, v in enumerate(vals):
        if i >= len(vals) - 2:
            sm.append(v)
            continue
        win = [x for x in (vals[i - 1] if i > 0 else None, v, vals[i + 1]) if x is not None]
        sm.append(sum(win) / len(win) if win else v)
    return sm


def _oprisk_rank_rise_state(vals: list[float]) -> tuple[list[tuple[int, int]], int]:
    """3 日居中平滑 + 之字转折分段；返回 (上升段索引, 当前趋势 1/0/-1)。"""
    sm = _oprisk_smooth3_values(vals)

    zig: list[tuple[int, str]] = []
    trend = 0
    ext, min_idx = 0, 0
    for i in range(1, len(sm)):
        v = sm[i]
        ev = sm[ext]
        if trend == 0:
            if v < sm[min_idx]:
                min_idx = i
            if v - sm[min_idx] >= 2:
                zig.append((min_idx, "L"))
                trend, ext = 1, i
        elif trend == 1:
            if v >= ev:
                ext = i
            elif ev - v >= 2:
                zig.append((ext, "H"))
                trend, ext = -1, i
        else:
            if v <= ev:
                ext = i
            elif v - ev >= 2:
                zig.append((ext, "L"))
                trend, ext = 1, i

    rise: list[tuple[int, int]] = []
    for k in range(len(zig) - 1):
        if zig[k][1] == "L" and zig[k + 1][1] == "H":
            rise.append((zig[k][0], zig[k + 1][0]))
    if trend == 1 and zig and zig[-1][1] == "L":
        rise.append((zig[-1][0], ext))
    return rise, trend


def _oprisk_rank_rise_segments(vals: list[float]) -> list[tuple[int, int]]:
    """3 日居中平滑 + 之字转折分段（≥2pct）→ 上升段索引（与 top-movers 同口径）。"""
    return _oprisk_rank_rise_state(vals)[0]


def _oprisk_causal_score(
    over_pctile: Optional[float], under_pctile: Optional[float],
) -> Optional[int]:
    """机会风险综合评分（与前端 scoreOf 一致；Math.round 按四舍五入）。"""
    if over_pctile is None or under_pctile is None:
        return None
    raw = 50.0 + (float(under_pctile) - float(over_pctile)) / 2.0
    return max(0, min(100, int(math.floor(raw + 0.5))))


def _oprisk_causal_rank_rise_segments(
    scores: list[Optional[int]],
) -> list[tuple[int, int]]:
    """旧版综合评分分档连降分段；新规则只沿用其结束日作为因果上升段终点。

    - 当日评分 < 50：连续 1 个未上升日即可确认；< 80：连续 3 日；
      80 及以上不触发。
    - 每个下降日只要求评分未上升（含持平），不再要求风险值高于前一日；
      综合评分继续下降时，即使风险值回落也仍属于上升段。
    - 缺失评分视为不满足。
    """
    if not scores:
        return []
    n = len(scores)
    state = [False] * n
    for i, score in enumerate(scores):
        if score is None:
            continue
        required = 1 if score < 50 else 3 if score < 80 else 0
        if not required:
            continue
        ok = True
        for k in range(required):
            j = i - k
            if j - 1 < 0:
                ok = False
                break
            cur_score, prev_score = scores[j], scores[j - 1]
            if (
                cur_score is None or prev_score is None
                or not (cur_score <= prev_score)
            ):
                ok = False
                break
        state[i] = ok

    segments: list[tuple[int, int]] = []
    start = -1
    for i, active in enumerate(state):
        if active and start < 0:
            start = i
        if not active and start >= 0:
            segments.append((start, i - 1))
            start = -1
    if start >= 0:
        segments.append((start, n - 1))
    return segments


def _oprisk_rolling_pctile_1y(values: list[Optional[float]]) -> list[Optional[float]]:
    """近 250 个交易日滚动分位（含当日），用于旧版综合评分计算。"""
    import bisect as _bisect

    out: list[Optional[float]] = [None] * len(values)
    for i, value in enumerate(values):
        if value is None:
            continue
        window = sorted(
            float(x) for x in values[max(0, i - 249):i + 1] if x is not None
        )
        if len(window) < 30:
            continue
        v = float(value)
        lo = _bisect.bisect_left(window, v)
        hi = _bisect.bisect_right(window, v)
        out[i] = round(((lo + hi) / 2) / len(window) * 100, 1)
    return out


def _oprisk_median(values: list[float]) -> Optional[float]:
    """中位数：偶数个取中间两数均值，空列表返回 None。"""
    if not values:
        return None
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2 == 1:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid]) / 2.0


def _oprisk_causal_median_states(
    dates: list[str],
    risks: list[Optional[float]],
    opportunities: list[Optional[float]],
    start_samples: list[tuple[str, str, Optional[float], Optional[float]]],
    *,
    window_days: int = _OPRISK_CAUSAL_WINDOW_DAYS,
) -> list[bool]:
    """逐日计算滚动一年启动点中位数门槛下的因果上升状态。

    start_samples 为 (启动日, 确认日, 启动日风险值, 启动日机会值)；仅确认日不晚于
    当日的起点可用。起点落在 [当日 - window_days, 当日] 内；风险值低于风险中位数
    且机会值高于机会值中位数时状态为 True，缺失值或窗口内无起点视为 False。
    """
    n = len(dates)
    if (
        not n
        or len(risks) != n
        or len(opportunities) != n
        or window_days <= 0
    ):
        return []
    states = [False] * n
    for i, day in enumerate(dates):
        cutoff = (date.fromisoformat(day) - timedelta(days=window_days)).isoformat()
        risk_starts: list[float] = []
        opportunity_starts: list[float] = []
        for start_date, confirm_date, start_risk, start_opportunity in start_samples:
            if confirm_date > day or start_date < cutoff:
                continue
            if start_risk is not None:
                risk_starts.append(float(start_risk))
            if start_opportunity is not None:
                opportunity_starts.append(float(start_opportunity))
        risk_median = _oprisk_median(risk_starts)
        opportunity_median = _oprisk_median(opportunity_starts)
        risk = risks[i]
        opportunity = opportunities[i]
        states[i] = (
            risk_median is not None
            and opportunity_median is not None
            and risk is not None
            and opportunity is not None
            and float(risk) < risk_median
            and float(opportunity) > opportunity_median
        )
    return states


def _oprisk_causal_median_entry_segments(
    dates: list[str],
    over: list[float],
    under: list[float],
    *,
    history_dates: Optional[list[str]] = None,
    history_over: Optional[list[float]] = None,
    history_under: Optional[list[Optional[float]]] = None,
    window_days: int = _OPRISK_CAUSAL_WINDOW_DAYS,
) -> list[tuple[int, int]]:
    """新起点条件连续满足的区段（只用于提取上升段起点）。

    历史启动点仍按 3 日居中平滑后的之字上升段低点识别；起点只有在平滑值较
    起点上涨 ≥2pct 的确认日之后才进入滚动中位数，避免使用尚未确认的起点。
    可传入单独的 history_* 完整历史序列识别启动点（与卡片口径一致），再用
    dates/over/under 序列判断当日状态；未传入时两组序列相同。
    """
    if not dates or len(over) != len(dates) or len(under) != len(dates):
        return []
    history_dates = history_dates if history_dates is not None else dates
    history_over = history_over if history_over is not None else over
    history_under = history_under if history_under is not None else under
    if (
        len(history_dates) != len(history_over)
        or len(history_dates) != len(history_under)
    ):
        return []
    smoothed = _oprisk_smooth3_values(history_over)
    start_samples: list[tuple[str, str, Optional[float], Optional[float]]] = []
    for a, _b in _oprisk_rank_rise_segments(history_over):
        confirm = len(history_over)
        base = smoothed[a]
        for j in range(a + 1, len(smoothed)):
            if smoothed[j] - base >= 2:
                confirm = j
                break
        start_samples.append((
            history_dates[a],
            history_dates[confirm] if confirm < len(history_dates) else "9999-12-31",
            history_over[a],
            history_under[a],
        ))
    states = _oprisk_causal_median_states(
        dates, over, under, start_samples, window_days=window_days,
    )

    segments: list[tuple[int, int]] = []
    start = -1
    for i, active in enumerate(states):
        if active and start < 0:
            start = i
        if not active and start >= 0:
            segments.append((start, i - 1))
            start = -1
    if start >= 0:
        segments.append((start, len(states) - 1))
    return segments


def _oprisk_merge_causal_rise_segments(
    start_indices: list[int],
    exit_indices: list[int],
    n: int,
) -> list[tuple[int, int]]:
    """新起点 + 旧版结束事件合并：起点后遇到旧版分段结束日即在当日结束。"""
    if n <= 0:
        return []
    starts = {i for i in start_indices if 0 <= i < n}
    exits = {i for i in exit_indices if 0 <= i < n}
    segments: list[tuple[int, int]] = []
    active = False
    start = -1
    for i in range(n):
        if not active and i in starts:
            active = True
            start = i
        if active and i in exits:
            segments.append((start, i))
            active = False
    if active:
        segments.append((start, n - 1))
    return segments


def _oprisk_refine_causal_entry_start(
    start: int,
    end: int,
    over: list[float],
    scores: list[Optional[int]],
) -> int:
    """在已满足中位数门槛的候选启动点基础上，逐日后移启动点。

    若下一个交易日「综合评分不是下降（上升或不变）」或「风险值不是上升（下降或不变）」，
    则启动点往后移一交易日并重新检查；直到下一交易日评分严格下降且风险值严格上升，
    或候选启动点已到中位数条件区间的最后一日为止。只使用当日与次日数据，不含未来函数。
    """
    k = start
    while k < end and k + 1 < len(over):
        cur_score = scores[k] if k < len(scores) else None
        next_score = scores[k + 1] if k + 1 < len(scores) else None
        if (
            cur_score is not None and next_score is not None
            and next_score < cur_score
            and float(over[k + 1]) > float(over[k])
        ):
            break
        k += 1
    return k


def _oprisk_causal_rise_segments(
    dates: list[str],
    over: list[float],
    under: list[float],
    scores: list[Optional[int]],
    *,
    history_dates: Optional[list[str]] = None,
    history_over: Optional[list[float]] = None,
    history_under: Optional[list[Optional[float]]] = None,
    window_days: int = _OPRISK_CAUSAL_WINDOW_DAYS,
) -> list[tuple[int, int]]:
    """因果上升段：新中位数条件给出候选起点并按次日评分/风险值后移，旧版评分分档分段给出结束事件。"""
    n = len(dates)
    if not n or len(over) != n or len(under) != n:
        return []
    entry = _oprisk_causal_median_entry_segments(
        dates,
        over,
        under,
        history_dates=history_dates,
        history_over=history_over,
        history_under=history_under,
        window_days=window_days,
    )
    starts = [
        _oprisk_refine_causal_entry_start(a, b, over, scores)
        for a, b in entry
    ]
    old_runs = _oprisk_causal_rank_rise_segments(scores) if len(scores) == n else []
    # 仍延续到数据末尾的旧段没有确认结束事件。
    exits = [b for _a, b in old_runs if b < n - 1]
    return _oprisk_merge_causal_rise_segments(
        starts,
        exits,
        n,
    )


def _oprisk_causal_all_series(
    rows: list[Any],
) -> tuple[list[str], list[tuple[int, int]]]:
    """全市场 KDJ breadth 行 → 滚动一年启动点中位数门槛的因果上升段。"""
    valid = [
        (str(r[0]), round(float(r[1]), 2), round(float(r[2]), 2))
        for r in rows if r[1] is not None and r[2] is not None
    ]
    dates = [r[0] for r in valid]
    over = [r[1] for r in valid]
    under = [r[2] for r in valid]
    over_pctile = _oprisk_rolling_pctile_1y(over)
    under_pctile = _oprisk_rolling_pctile_1y(under)
    scores = [
        _oprisk_causal_score(over_pctile[i], under_pctile[i])
        for i in range(len(valid))
    ]
    return dates, _oprisk_causal_rise_segments(dates, over, under, scores)


def _oprisk_causal_points_series(
    points: list[KdjBreadthPoint],
) -> tuple[list[str], list[tuple[int, int]]]:
    """板块 breadth 点 → 因果上升段。

    历史启动点使用完整点位序列（与卡片统计一致）；当日状态只在有指数收盘的
    交易日判断，休市残留点和缺失值不参与当日状态。
    """
    history_points = [p for p in points if p.over_pct is not None]
    trade_points = [
        p for p in points
        if p.sh_close is not None and p.over_pct is not None and p.under_pct is not None
    ]
    dates = [p.date for p in trade_points]
    over = [round(float(p.over_pct), 2) for p in trade_points]
    under = [round(float(p.under_pct), 2) for p in trade_points]
    scores = [
        _oprisk_causal_score(p.over_pctile_1y, p.under_pctile_1y)
        for p in trade_points
    ]
    return dates, _oprisk_causal_rise_segments(
        dates,
        over,
        under,
        scores,
        history_dates=[p.date for p in history_points],
        history_over=[round(float(p.over_pct), 2) for p in history_points],
        history_under=[
            round(float(p.under_pct), 2) if p.under_pct is not None else None
            for p in history_points
        ],
    )


def _oprisk_causal_rising_from_points(points) -> bool:
    """最新交易日是否处于滚动一年启动点中位数门槛的因果上升段。"""
    dates, segments = _oprisk_causal_points_series(points)
    return bool(dates and segments and segments[-1][1] == len(dates) - 1)


def _oprisk_rising_boards_from_points(
    board_points: dict[str, list],
) -> list[str]:
    """当前处于因果上升段的板块列表（滚动一年启动点中位数门槛）。"""
    rising: list[str] = []
    for board in ("cyb", "star"):
        pts = board_points.get(board) or []
        if _oprisk_causal_rising_from_points(pts):
            rising.append(board)
    return rising


def _oprisk_rank_window_segments(
    dates: list[str], rise: list[tuple[int, int]], i_start: int
) -> list[tuple[str, str]]:
    i_end = len(dates) - 1
    segs: list[tuple[str, str]] = []
    for a, b in rise:
        ca, cb = max(a, i_start), min(b, i_end)
        if cb >= ca:
            segs.append((dates[ca], dates[cb]))
    return segs


def _oprisk_rank_stats(matrix, segs: list[tuple[str, str]]):
    """计算每个个股的段内复利收益、上升段胜率与有效覆盖段数（仅保留覆盖率达标者）。"""
    import math as _math
    import pandas as _pd

    if not segs or matrix.empty:
        return None
    prod = _pd.Series(1.0, index=matrix.columns)
    valid = _pd.Series(0, index=matrix.columns, dtype="int64")
    wins = _pd.Series(0, index=matrix.columns, dtype="int64")
    for a, b in segs:
        sub = matrix.loc[a:b]
        if sub.empty:
            continue
        first = sub.bfill().iloc[0]
        last = sub.ffill().iloc[-1]
        ok = first.notna() & last.notna() & (first > 0) & (last > 0)
        ratio = (last / first).where(ok, 1.0)
        prod = prod.mul(ratio)
        valid = valid.add(ok.astype(int), fill_value=0)
        wins = wins.add((ok & (last >= first)).astype(int), fill_value=0)

    min_valid = max(1, _math.ceil(_OPRISK_RANK_MIN_SEG_RATIO * len(segs)))
    eligible = valid[valid >= min_valid].index
    if len(eligible) == 0:
        return None
    pct = ((prod - 1.0) * 100.0).round(2)
    win_rate = ((wins.loc[eligible] / valid.loc[eligible]) * 100.0).round(2)
    return pct.loc[eligible], win_rate, valid.loc[eligible]


def _oprisk_rank_top(
    matrix, segs: list[tuple[str, str]], limit: int
) -> list[tuple[str, float, int, float]]:
    """按段内首末收盘复利，返回 (code, pct, valid_segments, win_rate) 降序前 limit 名。"""
    if limit <= 0:
        return []
    stats = _oprisk_rank_stats(matrix, segs)
    if stats is None:
        return []
    pct, win_rate, valid = stats
    top = pct.sort_values(ascending=False).head(limit)
    return [
        (str(code), float(top.loc[code]), int(valid.loc[code]), float(win_rate.loc[code]))
        for code in top.index
    ]


def _oprisk_rank_win_top(
    matrix, segs: list[tuple[str, str]], limit: int
) -> list[tuple[str, float, float, int]]:
    """按上升段胜率，返回 (code, win_rate, pct, valid_segments) 降序前 limit 名。"""
    import pandas as _pd

    if limit <= 0:
        return []
    stats = _oprisk_rank_stats(matrix, segs)
    if stats is None:
        return []
    pct, win_rate, valid = stats
    frame = _pd.DataFrame({"win_rate": win_rate, "pct": pct, "valid": valid})
    top = frame.sort_values(
        ["win_rate", "pct", "valid"], ascending=[False, False, False], kind="mergesort"
    ).head(limit)
    return [
        (str(code), float(top.at[code, "win_rate"]), float(top.at[code, "pct"]), int(top.at[code, "valid"]))
        for code in top.index
    ]


def _oprisk_rank_segments_detail(matrix, segs: list[tuple[str, str]], code: str):
    out: list[OpriskRankSegment] = []
    for a, b in segs:
        col = matrix.loc[a:b, code].dropna()
        if col.empty:
            continue
        out.append(OpriskRankSegment(
            start=a,
            end=b,
            pct=round(float((col.iloc[-1] / col.iloc[0] - 1) * 100), 2),
        ))
    return out


def _oprisk_score_date_iso(value: Optional[str]) -> Optional[str]:
    """把 YYYYMMDD / YYYY-MM-DD 统一为 YYYY-MM-DD。"""
    if not value:
        return None
    digits = "".join(ch for ch in str(value) if ch.isdigit())[:8]
    if len(digits) == 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:]}"
    return str(value)[:10]


def _oprisk_score_candidates(boards: list[OpriskRankBoard]) -> dict[str, dict]:
    """收益榜 + 胜率榜候选池（按市场/代码去重，同时记录两类榜单入选标记）。"""
    candidates: dict[str, dict] = {}
    for board in boards:
        for window in board.windows:
            for items, is_return in ((window.items, True), (window.win_rate_items, False)):
                for it in items:
                    key = f"{it.market}:{it.code}"
                    cur = candidates.get(key)
                    if cur is None:
                        candidates[key] = {
                            "code": it.code,
                            "name": it.name,
                            "market": it.market,
                            "return_rank": is_return,
                            "win_rate_rank": not is_return,
                        }
                    elif is_return:
                        cur["return_rank"] = True
                    else:
                        cur["win_rate_rank"] = True
    return candidates


def _oprisk_previous_scores(
    market: str,
    candidates: dict[str, dict],
    current_scores: dict[str, float],
    end_date: Optional[str],
    histories_out: Optional[dict[str, dict[str, int]]] = None,
) -> dict[str, int]:
    """计算候选股上一交易日 v2 技术评分（用于评分抽屉的日变动分组）。"""
    end_iso = _oprisk_score_date_iso(end_date)
    if not end_iso:
        return {}
    out: dict[str, int] = {}
    for cur in candidates.values():
        if cur.get("market") != market:
            continue
        code = str(cur.get("code") or "")
        if not code or current_scores.get(code) is None:
            continue
        history = (histories_out or {}).get(code)
        if history is None:
            try:
                history = _stock_score_periods(market, code, end_iso)
            except Exception:  # noqa: BLE001 - 个别股票取历史失败不应阻断排行
                logger.warning("oprisk previous score failed for %s %s", market, code, exc_info=True)
                continue
            if histories_out is not None:
                histories_out[code] = history
        days = sorted(history)
        if len(days) >= 2:
            out[code] = int(history[days[-2]])
    return out


def _oprisk_score_ranking_items(
    candidates: dict[str, dict],
    a_scores: dict[str, float],
    hk_scores: dict[str, float],
    a_components: Optional[dict[str, dict]] = None,
    hk_components: Optional[dict[str, dict]] = None,
    a_previous_scores: Optional[dict[str, int]] = None,
    hk_previous_scores: Optional[dict[str, int]] = None,
) -> list[OpriskScoreRankItem]:
    """按当前技术评分降序构造全部有评分候选（含上一交易日评分与变动）。"""
    scored: list[OpriskScoreRankItem] = []
    for cur in candidates.values():
        code = cur["code"]
        score = a_scores.get(code) if cur["market"] == "A" else hk_scores.get(code)
        if score is None:
            continue
        component = (
            (a_components or {}).get(code)
            if cur["market"] == "A"
            else (hk_components or {}).get(code)
        ) or {}
        previous = (a_previous_scores or {}).get(code) if cur["market"] == "A" else (hk_previous_scores or {}).get(code)
        previous_int = int(previous) if previous is not None else None
        scored.append(OpriskScoreRankItem(
            score=score,
            trend_score=component.get("trend_score"),
            opportunity_score=component.get("opportunity_score"),
            overheat_score=component.get("overheat_score"),
            previous_score=previous_int,
            score_change=(int(round(score)) - previous_int) if previous_int is not None else None,
            **cur,
        ))

    scored.sort(key=lambda item: (-item.score, item.code, item.market))
    return scored


def _oprisk_top_score_ranking(scored: list[OpriskScoreRankItem]) -> list[OpriskScoreRankItem]:
    """评分榜入选：A 前 5 / 港股前 3，按当前评分整体降序。"""
    top_a = [x for x in scored if x.market == "A"][:_OPRISK_SCORE_RANK_LIMIT_A]
    top_hk = [x for x in scored if x.market == "HK"][:_OPRISK_SCORE_RANK_LIMIT_HK]
    return sorted(top_a + top_hk, key=lambda item: (-item.score, item.code, item.market))


def _oprisk_build_score_rankings(
    boards: list[OpriskRankBoard],
    a_scores: dict[str, float],
    hk_scores: dict[str, float],
    a_components: dict[str, dict],
    hk_components: dict[str, dict],
    score_date_a: Optional[str],
    score_date_hk: Optional[str],
    histories: Optional[dict] = None,
) -> tuple[list[OpriskScoreRankItem], list[OpriskScoreRankItem]]:
    """按给定口径的收益/胜率榜构造评分排行，并复用/补齐候选历史评分侧表。"""
    candidates = _oprisk_score_candidates(boards)
    a_histories = histories.setdefault("A", {}) if histories is not None else None
    hk_histories = histories.setdefault("HK", {}) if histories is not None else None
    a_previous = _oprisk_previous_scores(
        "A", candidates, a_scores, score_date_a, histories_out=a_histories,
    )
    hk_previous = _oprisk_previous_scores(
        "HK", candidates, hk_scores, score_date_hk, histories_out=hk_histories,
    )
    score_ranking_all = _oprisk_score_ranking_items(
        candidates,
        a_scores,
        hk_scores,
        a_components,
        hk_components,
        a_previous,
        hk_previous,
    )
    return _oprisk_top_score_ranking(score_ranking_all), score_ranking_all


def _oprisk_pick_score_ranking(
    boards: list[OpriskRankBoard],
    a_scores: dict[str, float],
    hk_scores: dict[str, float],
    a_components: Optional[dict[str, dict]] = None,
    hk_components: Optional[dict[str, dict]] = None,
) -> list[OpriskScoreRankItem]:
    """在收益榜 + 胜率榜候选池内，按个股技术评分取 A 前 5 / 港股前 3。"""
    scored = _oprisk_score_ranking_items(
        _oprisk_score_candidates(boards), a_scores, hk_scores, a_components, hk_components,
    )
    return _oprisk_top_score_ranking(scored)


def _attach_oprisk_rank_scores(
    boards: list[OpriskRankBoard],
    a_scores: dict[str, float],
    hk_scores: dict[str, float],
    a_components: Optional[dict[str, dict]] = None,
    hk_components: Optional[dict[str, dict]] = None,
) -> None:
    """给排行快照中的每个个股项写入当前技术评分与三个分项。"""
    for board in boards:
        for window in board.windows:
            for item in (*window.items, *window.win_rate_items):
                score = a_scores.get(item.code) if item.market == "A" else hk_scores.get(item.code)
                component = (
                    (a_components or {}).get(item.code)
                    if item.market == "A"
                    else (hk_components or {}).get(item.code)
                ) or {}
                if score is not None:
                    item.score = float(score)
                if component:
                    item.trend_score = component.get("trend_score")
                    item.opportunity_score = component.get("opportunity_score")
                    item.overheat_score = component.get("overheat_score")


def _oprisk_build_rank_boards(
    series_by_board: dict[str, tuple[list[str], list[tuple[int, int]]]],
    matrices: tuple,
) -> list[OpriskRankBoard]:
    """按板块日期序列与上升段索引，计算 3 板块 × 6 时段的累计收益/胜率排行。"""
    from datetime import timedelta as _timedelta

    amat, hmat, a_names, hk_names = matrices
    boards_out: list[OpriskRankBoard] = []
    for board, board_label in _OPRISK_RANK_BOARDS:
        dates, rise = series_by_board[board]
        if not dates:
            boards_out.append(OpriskRankBoard(board=board, label=board_label, windows=[]))
            continue
        last_dt = date.fromisoformat(dates[-1])
        windows_out: list[OpriskRankWindow] = []
        for wkey, wlabel, wdays in _OPRISK_RANK_WINDOWS:
            if wdays is None:
                i_start = 0
            else:
                start_iso = (last_dt - _timedelta(days=wdays)).isoformat()
                i_start = next((i for i, d in enumerate(dates) if d >= start_iso), 0)
            segs = _oprisk_rank_window_segments(dates, rise, i_start)
            items: list[OpriskRankItem] = []
            win_rate_items: list[OpriskRankItem] = []
            for market, matrix, limit, name_map in (
                ("A", amat, _OPRISK_RANK_LIMIT_A, a_names),
                ("HK", hmat, _OPRISK_RANK_LIMIT_HK, hk_names),
            ):
                for code, pct, valid_count, win_rate in _oprisk_rank_top(matrix, segs, limit):
                    items.append(OpriskRankItem(
                        code=code,
                        name=name_map.get(code),
                        market=market,
                        pct=pct,
                        days=valid_count,
                        segs_total=len(segs),
                        win_rate=win_rate,
                        segments=_oprisk_rank_segments_detail(matrix, segs, code),
                    ))
                for code, win_rate, pct, valid_count in _oprisk_rank_win_top(matrix, segs, limit):
                    win_rate_items.append(OpriskRankItem(
                        code=code,
                        name=name_map.get(code),
                        market=market,
                        pct=pct,
                        days=valid_count,
                        segs_total=len(segs),
                        win_rate=win_rate,
                        segments=_oprisk_rank_segments_detail(matrix, segs, code),
                    ))
            items.sort(key=lambda it: it.pct, reverse=True)
            win_rate_items.sort(key=lambda it: (it.win_rate, it.pct), reverse=True)
            windows_out.append(OpriskRankWindow(
                key=wkey,
                label=wlabel,
                start=dates[i_start],
                end=dates[-1],
                items=items,
                win_rate_items=win_rate_items,
            ))
        boards_out.append(OpriskRankBoard(board=board, label=board_label, windows=windows_out))
    return boards_out


def _build_oprisk_rise_rankings(
    latest: str,
    *,
    histories_out: Optional[dict] = None,
    matrices_out: Optional[dict] = None,
) -> OpriskRiseRankingsResponse:
    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        kdj_rows = conn.execute(text(
            "SELECT date, over_pct, under_pct FROM market_kdj_daily ORDER BY date"
        )).fetchall()
        session.commit()

    board_resps: dict[str, KdjBreadthResponse] = {}
    for b in ("cyb", "star"):
        board_resps[b] = _board_kdj_breadth(b)

    history_series: dict[str, tuple[list[str], list[tuple[int, int]]]] = {}
    causal_series: dict[str, tuple[list[str], list[tuple[int, int]]]] = {}
    all_hist = [(str(r[0]), float(r[1])) for r in kdj_rows if r[1] is not None]
    history_series["all"] = (
        [p[0] for p in all_hist],
        _oprisk_rank_rise_segments([p[1] for p in all_hist]),
    )
    causal_series["all"] = _oprisk_causal_all_series(kdj_rows)
    for b in ("cyb", "star"):
        board_resp = board_resps[b]
        hist_pts = [
            (p.date, float(p.over_pct))
            for p in board_resp.points
            if p.over_pct is not None
        ]
        history_series[b] = (
            [p[0] for p in hist_pts],
            _oprisk_rank_rise_segments([p[1] for p in hist_pts]),
        )
        causal_series[b] = _oprisk_causal_points_series(board_resp.points)
    start_dates = [
        dates[0]
        for series in (history_series, causal_series)
        for dates, _rise in series.values()
        if dates
    ]
    start_date = min(start_dates)
    end_date = latest

    matrix_bundle = _load_oprisk_rank_matrices(start_date, end_date)
    amat, hmat, a_names, hk_names = matrix_bundle
    if matrices_out is not None:
        matrices_out["matrices"] = matrix_bundle

    boards_out = _oprisk_build_rank_boards(history_series, matrix_bundle)
    causal_boards_out = _oprisk_build_rank_boards(causal_series, matrix_bundle)

    a_scores: dict[str, float] = {}
    hk_scores: dict[str, float] = {}
    a_components: dict[str, dict] = {}
    hk_components: dict[str, dict] = {}
    score_date_a: Optional[str] = None
    score_date_hk: Optional[str] = None
    try:
        a_resp = get_stock_kdj_scores_latest()
        for it in a_resp.items:
            if it.score is None or str(it.code).upper().startswith("HK"):
                continue
            a_scores[str(it.code)] = float(it.score)
            a_components[str(it.code)] = {
                "trend_score": it.trend_score,
                "opportunity_score": it.opportunity_score,
                "overheat_score": it.overheat_score,
            }
        score_date_a = a_resp.latest_date
    except Exception:
        logger.warning("oprisk score ranking: A scores unavailable", exc_info=True)
    try:
        from src.services.hk_stock_service import HkStockService

        hk_resp = HkStockService().list_components()
        for it in hk_resp.get("items") or []:
            if it.get("kdj_score") is None or not it.get("hk_code"):
                continue
            hk_scores[str(it.get("hk_code"))] = float(it["kdj_score"])
            hk_components[str(it.get("hk_code"))] = {
                "trend_score": it.get("trend_score"),
                "opportunity_score": it.get("opportunity_score"),
                "overheat_score": it.get("overheat_score"),
            }
        score_date_hk = str(hk_resp.get("trade_date") or "") or None
    except Exception:
        logger.warning("oprisk score ranking: HK scores unavailable", exc_info=True)
    _attach_oprisk_rank_scores(boards_out, a_scores, hk_scores, a_components, hk_components)
    _attach_oprisk_rank_scores(
        causal_boards_out, a_scores, hk_scores, a_components, hk_components,
    )
    histories: Optional[dict] = None
    if histories_out is not None:
        histories_out.clear()
        histories_out.update({"A": {}, "HK": {}})
        histories = histories_out
    score_ranking, score_ranking_all = _oprisk_build_score_rankings(
        boards_out,
        a_scores,
        hk_scores,
        a_components,
        hk_components,
        score_date_a,
        score_date_hk,
        histories=histories,
    )
    causal_score_ranking, causal_score_ranking_all = _oprisk_build_score_rankings(
        causal_boards_out,
        a_scores,
        hk_scores,
        a_components,
        hk_components,
        score_date_a,
        score_date_hk,
        histories=histories,
    )

    return OpriskRiseRankingsResponse(
        latest_date=latest,
        limit_a=_OPRISK_RANK_LIMIT_A,
        limit_hk=_OPRISK_RANK_LIMIT_HK,
        boards=boards_out,
        causal_boards=causal_boards_out,
        snapshot_version=_OPRISK_RANK_SNAPSHOT_VERSION,
        score_ranking=score_ranking,
        score_ranking_all=score_ranking_all,
        causal_score_ranking=causal_score_ranking,
        causal_score_ranking_all=causal_score_ranking_all,
        score_date_a=score_date_a,
        score_date_hk=score_date_hk,
    )


def _load_oprisk_rank_matrices(start_date: str, end_date: str):
    """载入机会风险排行使用的 A 股后复权 / 港股通收盘矩阵与名称映射。"""
    import pandas as _pd

    from src.market_kdj import hs_a_share_filter
    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        # A 股（不含北交所）：后复权收盘价矩阵（date × code），整段只取一次
        arows = conn.execute(text(
            "SELECT s.date AS date, s.code AS code, s.close * COALESCE(a.adj_factor, 1.0) AS ac"
            " FROM stock_daily s"
            " LEFT JOIN stock_adj_factor a ON a.code = s.code AND a.trade_date = s.date"
            " WHERE s.date >= :start AND s.date <= :end AND s.close IS NOT NULL"
            f" AND {hs_a_share_filter('s')}"
        ), {"start": start_date, "end": end_date}).fetchall()
        comp_date = conn.execute(text("SELECT MAX(trade_date) FROM hk_ggt_component")).scalar()
        comp_rows = conn.execute(text(
            "SELECT hk_code, name FROM hk_ggt_component WHERE trade_date = :d"
        ), {"d": comp_date}).fetchall() if comp_date else []
        hk_names = {str(r[0]).zfill(5): (str(r[1]) if r[1] else None) for r in comp_rows}
        hrows = conn.execute(text(
            "SELECT trade_date, hk_code, close FROM hk_stock_daily"
            " WHERE trade_date >= :start AND trade_date <= :end AND close IS NOT NULL"
        ), {"start": start_date.replace("-", ""), "end": end_date.replace("-", "")}).fetchall()
        name_rows = conn.execute(text(
            "SELECT code, name FROM realtime_spot WHERE name IS NOT NULL AND name != ''"
        )).fetchall()
        a_names = {str(r[0]): str(r[1]) for r in name_rows}
        session.commit()

    adf = _pd.DataFrame([tuple(r) for r in arows], columns=["date", "code", "ac"])
    amat = adf.pivot(index="date", columns="code", values="ac").sort_index()
    del adf, arows

    hk_df = _pd.DataFrame([tuple(r) for r in hrows], columns=["trade_date", "hk_code", "close"])
    if not hk_df.empty:
        hk_df["date"] = (
            hk_df["trade_date"].astype(str).str[:4] + "-"
            + hk_df["trade_date"].astype(str).str[4:6] + "-"
            + hk_df["trade_date"].astype(str).str[6:8]
        )
        hk_df = hk_df[hk_df["hk_code"].isin(set(hk_names))]
        hmat = hk_df.pivot(index="date", columns="hk_code", values="close").sort_index()
    else:
        hmat = _pd.DataFrame()
    del hk_df, hrows
    return amat, hmat, a_names, hk_names


def _oprisk_strategy_top5(
    board_points: list[tuple[str, float]],
    matrices: dict,
    names: dict,
    limits: dict,
    as_of: str,
    rank_mode: str,
    *,
    segment_mode: str = "history",
    causal_points=None,
) -> list[dict]:
    """按 as_of 当日可见数据重算该板块 3年/5年/全量榜单（按 segment_mode 取上升段），返回平均盈利时段占比 TOP5。"""
    from datetime import timedelta as _timedelta

    if segment_mode == "causal":
        dates_all, rise_all = _oprisk_causal_points_series(causal_points or [])
        end = len(dates_all)
        for i, day in enumerate(dates_all):
            if day > as_of:
                end = i
                break
        dates = dates_all[:end]
        if not dates:
            return []
        rise = [
            (a, min(b, end - 1))
            for a, b in rise_all
            if a < end
        ]
        last_dt = date.fromisoformat(dates[-1])
    else:
        pts = [(d, v) for d, v in board_points if d <= as_of]
        if not pts:
            return []
        dates = [p[0] for p in pts]
        rise = _oprisk_rank_rise_segments([p[1] for p in pts])
        last_dt = date.fromisoformat(dates[-1])
    stats: dict[tuple[str, str], dict] = {}
    for wkey, _wlabel, wdays in _OPRISK_RANK_WINDOWS:
        if wkey in ("1m", "3m", "1y"):
            continue
        if wdays is None:
            i_start = 0
        else:
            start_iso = (last_dt - _timedelta(days=wdays)).isoformat()
            i_start = next((i for i, d in enumerate(dates) if d >= start_iso), 0)
        segs = _oprisk_rank_window_segments(dates, rise, i_start)
        for market, matrix in matrices.items():
            if matrix.empty:
                continue
            limit = limits[market]
            if rank_mode == "win_rate":
                top_rows = _oprisk_rank_win_top(matrix, segs, limit)
                row_iter = (
                    (str(code), float(win_rate), float(pct), int(valid))
                    for code, win_rate, pct, valid in top_rows
                )
            else:
                top_rows = _oprisk_rank_top(matrix, segs, limit)
                row_iter = (
                    (str(code), float(win_rate), float(pct), int(valid))
                    for code, pct, valid, win_rate in top_rows
                )
            for code, _win_rate, pct, _valid in row_iter:
                key = (market, code)
                cur = stats.get(key)
                if cur is None:
                    cur = {
                        "code": code,
                        "market": market,
                        "name": (names.get(market) or {}).get(code),
                        "count": 0,
                        "valid_count": 0,
                        "sum_pct": 0.0,
                        "sum_profit_pct": 0.0,
                    }
                    stats[key] = cur
                cur["count"] += 1
                cur["sum_pct"] += pct
                detail = _oprisk_rank_segments_detail(matrix, segs, code)
                seg_pcts = [seg.pct for seg in detail]
                if seg_pcts:
                    cur["sum_profit_pct"] += (
                        sum(1 for p in seg_pcts if p >= 0) / len(seg_pcts) * 100.0
                    )
                    cur["valid_count"] += 1

    rows = [v for v in stats.values() if v["valid_count"] > 0]
    rows.sort(key=lambda v: (
        -(v["sum_profit_pct"] / v["valid_count"]),
        -(v["sum_pct"] / v["count"]),
        -v["count"],
        v["code"],
        v["market"],
    ))
    return [
        {
            "code": v["code"],
            "market": v["market"],
            "name": v["name"],
            "top5_rank": i + 1,
            "avg_profit_ratio": v["sum_profit_pct"] / v["valid_count"],
        }
        for i, v in enumerate(rows[:5])
    ]


def _oprisk_strategy_score(
    market: str,
    code: str,
    day: str,
    histories: dict,
    score_cache: dict,
    end_date: str,
) -> Optional[float]:
    """取指定交易日的技术评分；优先复用排行榜历史侧表，缺失时按日线补算。"""
    hist = (histories.get(market) or {}).get(code) if histories else None
    if hist and hist.get(day) is not None:
        return float(hist[day])
    cache_key = (market, code)
    cached = score_cache.get(cache_key)
    if cached is None:
        try:
            cached = _stock_score_periods(market, code, end_date)
        except Exception:  # noqa: BLE001 - one candidate's history must not fail the strategy
            logger.warning(
                "oprisk strategy historical score failed for %s %s", market, code, exc_info=True
            )
            cached = {}
        score_cache[cache_key] = cached
    value = cached.get(day)
    return float(value) if value is not None else None


def _oprisk_stage_return_pct(matrix, code: str, start: str, end: str) -> Optional[float]:
    """个股在上升段 [start, end] 内的首末收盘涨跌 %（未四舍五入）。"""
    if matrix.empty or code not in matrix.columns:
        return None
    col = matrix.loc[start:end, code].dropna()
    if col.empty:
        return None
    first = float(col.iloc[0])
    last = float(col.iloc[-1])
    if not math.isfinite(first) or not math.isfinite(last) or first <= 0 or last <= 0:
        return None
    return (last / first - 1.0) * 100.0


def _apply_oprisk_strategy_weights(
    summaries: list[OpriskStrategySummary],
    raw_products: dict[str, Optional[float]],
    raw_return_pcts: dict[str, Optional[float]],
) -> None:
    """计算收益×胜率比重：负收益策略不参与分母，且自身比重记为 0。"""
    eligible = [
        summary for summary in summaries
        if raw_products.get(summary.key) is not None
        and raw_return_pcts.get(summary.key) is not None
        and float(raw_return_pcts[summary.key]) >= 0.0
    ]
    total = sum(float(raw_products[summary.key]) for summary in eligible)
    for summary in summaries:
        product = raw_products.get(summary.key)
        return_pct = raw_return_pcts.get(summary.key)
        if (
            product is None
            or return_pct is None
            or float(return_pct) < 0.0
            or total <= 0.0
        ):
            summary.year.weight_pct = 0.0
        else:
            summary.year.weight_pct = round(float(product) / total * 100.0, 1)


def _build_oprisk_strategy_summaries(
    latest: str,
    *,
    preloaded_matrices: Optional[tuple] = None,
    segment_mode: str = "history",
) -> OpriskStrategySummariesResponse:
    """重放近一年上升段，计算四套固定筛选策略的选股与策略级业绩。

    近一年窗口与页面「1年」一致：以最新交易日往前 366 个自然日为首日，跨越窗口
    起点的首个上升段按窗口首日裁剪（与 1 年排行同口径）。每个上升段开始日均使用
    当日可见数据重算该板块 3年/5年/全量榜单，再取平均盈利时段占比 TOP5 中当日
    评分最高的个股；段内首末收盘复利得到策略收益，盈利段占比得到策略胜率。
    segment_mode=history 使用历史之字上升段，causal 使用因果判断口径上升段。
    """
    from datetime import timedelta as _timedelta

    segment_mode = _normalize_oprisk_segment_mode(segment_mode)
    board_points: dict[str, list[tuple[str, float]]] = {}
    causal_points: dict[str, list] = {}
    causal_series: dict[str, tuple[list[str], list[tuple[int, int]]]] = {}
    for b in ("cyb", "star"):
        board_resp = _board_kdj_breadth(b)
        board_points[b] = [
            (p.date, float(p.over_pct)) for p in board_resp.points if p.over_pct is not None
        ]
        causal_points[b] = board_resp.points
        if segment_mode == "causal":
            causal_series[b] = _oprisk_causal_points_series(board_resp.points)
    if any(not pts for pts in board_points.values()):
        raise ValueError("创业板/科创板风险曲线无可用数据")
    if segment_mode == "causal" and any(not causal_series[b][0] for b in ("cyb", "star")):
        raise ValueError("创业板/科创板因果判断口径无可用交易数据")
    rising_boards = _oprisk_rising_boards_from_points(causal_points)
    start_date = min(pts[0][0] for pts in board_points.values())
    if preloaded_matrices is not None:
        amat, hmat, a_names, hk_names = preloaded_matrices
    else:
        amat, hmat, a_names, hk_names = _load_oprisk_rank_matrices(start_date, latest)
    matrices = {"A": amat, "HK": hmat}
    names = {"A": a_names, "HK": hk_names}
    limits = {"A": _OPRISK_RANK_LIMIT_A, "HK": _OPRISK_RANK_LIMIT_HK}
    histories = _load_oprisk_score_histories(latest) or {}
    score_cache: dict[tuple[str, str], dict] = {}
    raw_products: dict[str, Optional[float]] = {}
    raw_return_pcts: dict[str, Optional[float]] = {}
    window_starts: list[str] = []
    summaries: list[OpriskStrategySummary] = []
    strategy_order = {item[0]: i for i, item in enumerate(_OPRISK_STRATEGIES)}

    for strategy_key, board, board_label, mode, mode_label in _OPRISK_STRATEGIES:
        points = board_points[board]
        if segment_mode == "causal":
            dates, rise = causal_series[board]
            board_causal_points = causal_points[board]
        else:
            dates = [p[0] for p in points]
            rise = _oprisk_rank_rise_segments([p[1] for p in points])
            board_causal_points = None
        last_dt = date.fromisoformat(dates[-1])
        start_iso = (last_dt - _timedelta(days=366)).isoformat()
        i_start = next((i for i, d in enumerate(dates) if d >= start_iso), 0)
        segs = _oprisk_rank_window_segments(dates, rise, i_start)
        window_starts.append(dates[i_start])

        segments: list[OpriskStrategySegment] = []
        raw_returns: list[Optional[float]] = []
        for a, b in segs:
            top5 = _oprisk_strategy_top5(
                points, matrices, names, limits, a, mode,
                segment_mode=segment_mode, causal_points=board_causal_points,
            )
            selected: Optional[dict] = None
            for row in top5:
                score = _oprisk_strategy_score(
                    row["market"], row["code"], a, histories, score_cache, latest,
                )
                if score is None:
                    continue
                if (
                    selected is None
                    or score > selected["score"]
                    or (
                        score == selected["score"]
                        and (row["code"], row["market"]) < (selected["code"], selected["market"])
                    )
                ):
                    selected = {**row, "score": score}
            stage_return = (
                _oprisk_stage_return_pct(matrices[selected["market"]], selected["code"], a, b)
                if selected else None
            )
            raw_returns.append(stage_return)
            segments.append(OpriskStrategySegment(
                start=a,
                end=b,
                code=selected["code"] if selected else None,
                name=selected["name"] if selected else None,
                market=selected["market"] if selected else None,
                score=selected["score"] if selected else None,
                top5_rank=selected["top5_rank"] if selected else None,
                avg_profit_ratio=(
                    round(selected["avg_profit_ratio"], 2) if selected else None
                ),
                stage_return_pct=round(stage_return, 2) if stage_return is not None else None,
            ))

        valid_returns = [r for r in raw_returns if r is not None]
        if valid_returns:
            wealth = 1.0
            for r in valid_returns:
                wealth *= 1.0 + r / 100.0
            return_pct = (wealth - 1.0) * 100.0
            win_rate = sum(1 for r in valid_returns if r >= 0) / len(valid_returns) * 100.0
            product = return_pct * win_rate / 100.0
            raw_products[strategy_key] = product
            raw_return_pcts[strategy_key] = return_pct
        else:
            return_pct = None
            win_rate = None
            product = None
            raw_products[strategy_key] = None
            raw_return_pcts[strategy_key] = None

        summaries.append(OpriskStrategySummary(
            key=strategy_key,
            board=board,
            board_label=board_label,
            mode=mode,
            mode_label=mode_label,
            segments=segments,
            year=OpriskStrategyYearMetric(
                return_pct=round(return_pct, 2) if return_pct is not None else None,
                win_rate=round(win_rate, 2) if win_rate is not None else None,
                product=round(product, 2) if product is not None else None,
                segments_count=len(segs),
                valid_segments_count=len(valid_returns),
            ),
        ))

    ranked = [s for s in summaries if raw_products.get(s.key) is not None]
    ranked.sort(key=lambda s: (-float(raw_products[s.key]), strategy_order[s.key]))
    for i, summary in enumerate(ranked, 1):
        summary.year.rank = i
    _apply_oprisk_strategy_weights(summaries, raw_products, raw_return_pcts)

    return OpriskStrategySummariesResponse(
        latest_date=latest,
        window_start=min(window_starts) if window_starts else None,
        segment_mode=segment_mode,
        any_board_rising=bool(rising_boards),
        rising_boards=rising_boards,
        snapshot_version=_OPRISK_STRATEGY_SNAPSHOT_VERSION,
        strategies=summaries,
    )


def _oprisk_score_histories_from_snapshot(resp: OpriskRiseRankingsResponse) -> dict:
    """为缺少历史侧表的旧快照补算候选股逐日评分（仅升级后的首次请求触发）。"""
    histories: dict[str, dict[str, dict[str, int]]] = {"A": {}, "HK": {}}
    items = [
        *list(resp.score_ranking_all or resp.score_ranking),
        *list(resp.causal_score_ranking_all or resp.causal_score_ranking),
    ]
    for market, end_date in (("A", resp.score_date_a), ("HK", resp.score_date_hk)):
        seen: set[str] = set()
        market_items = []
        for it in items:
            if it.market != market or it.code in seen:
                continue
            seen.add(it.code)
            market_items.append(it)
        if not market_items:
            continue
        current_scores = {it.code: float(it.score) for it in market_items}
        candidates = {
            f"{market}:{it.code}": {"code": it.code, "market": market}
            for it in market_items
        }
        _oprisk_previous_scores(
            market,
            candidates,
            current_scores,
            end_date,
            histories_out=histories[market],
        )
    return histories


def _ensure_oprisk_score_history_table(conn) -> None:
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS {_OPRISK_SCORE_HISTORY_TABLE}("
        "latest_date TEXT PRIMARY KEY, payload_json TEXT NOT NULL, updated_at TEXT NOT NULL)"
    ))


def _upsert_oprisk_score_histories(
    conn, latest_date: str, histories: dict, updated_at: str,
) -> None:
    import json as _json

    if not any(isinstance(v, dict) and v for v in histories.values()):
        # 构建全部失败时不要把空历史写入缓存，避免覆盖可用的旧数据
        return
    _ensure_oprisk_score_history_table(conn)
    payload = _json.dumps(histories, ensure_ascii=False, separators=(",", ":"))
    conn.execute(text(
        f"INSERT OR REPLACE INTO {_OPRISK_SCORE_HISTORY_TABLE}"
        "(latest_date, payload_json, updated_at) VALUES (:d, :p, :u)"
    ), {"d": latest_date, "p": payload, "u": updated_at})
    conn.execute(text(
        f"DELETE FROM {_OPRISK_SCORE_HISTORY_TABLE} WHERE latest_date <> :d"
    ), {"d": latest_date})


def _save_oprisk_score_histories(latest_date: str, histories: dict) -> None:
    from datetime import datetime as _datetime

    from src.storage import DatabaseManager

    now = _datetime.now().isoformat(timespec="seconds")
    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _upsert_oprisk_score_histories(conn, latest_date, histories, now)
        session.commit()


def _load_oprisk_score_histories(latest_date: str) -> Optional[dict]:
    import json as _json

    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _ensure_oprisk_score_history_table(conn)
        row = conn.execute(text(
            f"SELECT payload_json FROM {_OPRISK_SCORE_HISTORY_TABLE} WHERE latest_date = :d"
        ), {"d": latest_date}).fetchone()
        session.commit()
    if not row:
        return None
    try:
        payload = _json.loads(str(row[0]))
    except Exception as exc:  # noqa: BLE001 - corrupt sidecar is rebuilt on demand
        logger.warning("oprisk score histories invalid for %s: %s", latest_date, exc)
        return None
    if not isinstance(payload, dict):
        return None
    # 空映射等同缺失，让接口在下次请求时重新补算
    return payload if any(isinstance(v, dict) and v for v in payload.values()) else None


def _oprisk_midrank_percentile(values, current: float) -> Optional[float]:
    """当前值在样本中的 mid-rank 百分位，1 位小数，口径与前端 tooltip 一致。"""
    try:
        value = float(current)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value):
        return None
    samples = []
    for raw in values:
        try:
            score = float(raw)
        except (TypeError, ValueError):
            continue
        if math.isfinite(score):
            samples.append(score)
    if not samples:
        return None
    below = sum(1 for score in samples if score < value)
    not_above = sum(1 for score in samples if score <= value)
    percentile = (below + not_above) / (2 * len(samples)) * 100
    return math.floor(percentile * 10 + 0.5) / 10


def _ensure_oprisk_rank_snapshot_table(conn) -> None:
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS {_OPRISK_RANK_SNAPSHOT_TABLE}("
        "latest_date TEXT PRIMARY KEY, payload_json TEXT NOT NULL, updated_at TEXT NOT NULL)"
    ))


def _load_oprisk_rise_rank_snapshot(latest_date: str) -> Optional[OpriskRiseRankingsResponse]:
    """读取每日盘后落库的排行榜快照（按 latest_date 精确匹配，O(1)）。"""
    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _ensure_oprisk_rank_snapshot_table(conn)
        row = conn.execute(text(
            f"SELECT payload_json FROM {_OPRISK_RANK_SNAPSHOT_TABLE} WHERE latest_date = :d"
        ), {"d": latest_date}).fetchone()
        session.commit()
    if not row:
        return None
    try:
        parsed = OpriskRiseRankingsResponse.model_validate_json(str(row[0]))
    except Exception as exc:  # noqa: BLE001 - corrupt snapshot falls back to on-demand compute
        logger.warning("oprisk-rise-rankings snapshot invalid for %s: %s", latest_date, exc)
        return None
    if parsed.snapshot_version < _OPRISK_RANK_SNAPSHOT_VERSION:
        # 旧版快照没有胜率排行，回退到现算并在 endpoint 里重建新版快照
        return None
    return parsed


def _load_latest_oprisk_rise_rank_snapshot() -> Optional[OpriskRiseRankingsResponse]:
    """读取与当前 market_kdj_daily 最新日期一致的最新排行榜快照（标准窗口 top-movers 复用）。"""
    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _ensure_oprisk_rank_snapshot_table(conn)
        latest = conn.execute(text(
            "SELECT MAX(date) FROM market_kdj_daily WHERE over_pct IS NOT NULL"
        )).scalar()
        session.commit()
    if not latest:
        return None
    return _load_oprisk_rise_rank_snapshot(str(latest))


def _save_oprisk_rise_rank_snapshot(
    resp: OpriskRiseRankingsResponse,
    histories: Optional[dict] = None,
) -> None:
    """保存最新排行榜快照（只保留最新一条，避免每日 400KB+ JSON 无限堆积）。

    histories 为候选股逐日技术评分侧表，供评分排行的外部区间分位额外读取。
    """
    from datetime import datetime as _datetime

    from src.storage import DatabaseManager

    now = _datetime.now().isoformat(timespec="seconds")
    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _ensure_oprisk_rank_snapshot_table(conn)
        conn.execute(text(
            f"INSERT OR REPLACE INTO {_OPRISK_RANK_SNAPSHOT_TABLE}"
            "(latest_date, payload_json, updated_at) VALUES (:d, :p, :u)"
        ), {"d": resp.latest_date, "p": resp.model_dump_json(), "u": now})
        conn.execute(text(
            f"DELETE FROM {_OPRISK_RANK_SNAPSHOT_TABLE} WHERE latest_date <> :d"
        ), {"d": resp.latest_date})
        if histories is not None:
            _upsert_oprisk_score_histories(conn, resp.latest_date, histories, now)
        session.commit()


def _oprisk_strategy_snapshot_table(segment_mode: str) -> str:
    return (
        _OPRISK_STRATEGY_SNAPSHOT_TABLE_CAUSAL
        if segment_mode == "causal"
        else _OPRISK_STRATEGY_SNAPSHOT_TABLE
    )


def _ensure_oprisk_strategy_snapshot_table(conn, segment_mode: str = "history") -> None:
    table = _oprisk_strategy_snapshot_table(segment_mode)
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS {table}("
        "latest_date TEXT PRIMARY KEY, payload_json TEXT NOT NULL, updated_at TEXT NOT NULL)"
    ))


def _load_oprisk_strategy_snapshot(
    latest_date: str, segment_mode: str = "history",
) -> Optional[OpriskStrategySummariesResponse]:
    """读取指定口径的策略级近一年业绩快照（按 latest_date 精确匹配）。"""
    from src.storage import DatabaseManager

    segment_mode = _normalize_oprisk_segment_mode(segment_mode)
    table = _oprisk_strategy_snapshot_table(segment_mode)
    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _ensure_oprisk_strategy_snapshot_table(conn, segment_mode)
        row = conn.execute(text(
            f"SELECT payload_json FROM {table} WHERE latest_date = :d"
        ), {"d": latest_date}).fetchone()
        session.commit()
    if not row:
        return None
    try:
        parsed = OpriskStrategySummariesResponse.model_validate_json(str(row[0]))
    except Exception as exc:  # noqa: BLE001 - corrupt snapshot falls back to on-demand compute
        logger.warning("oprisk strategy snapshot invalid for %s: %s", latest_date, exc)
        return None
    if (
        parsed.latest_date != latest_date
        or parsed.snapshot_version < _OPRISK_STRATEGY_SNAPSHOT_VERSION
        or parsed.segment_mode != segment_mode
    ):
        return None
    return parsed


def _save_oprisk_strategy_snapshot(
    resp: OpriskStrategySummariesResponse, segment_mode: Optional[str] = None,
) -> None:
    """保存指定口径的最新策略级业绩快照（每个口径只保留最新一条）。"""
    from datetime import datetime as _datetime

    from src.storage import DatabaseManager

    segment_mode = _normalize_oprisk_segment_mode(segment_mode or resp.segment_mode)
    table = _oprisk_strategy_snapshot_table(segment_mode)
    now = _datetime.now().isoformat(timespec="seconds")
    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _ensure_oprisk_strategy_snapshot_table(conn, segment_mode)
        conn.execute(text(
            f"INSERT OR REPLACE INTO {table}"
            "(latest_date, payload_json, updated_at) VALUES (:d, :p, :u)"
        ), {"d": resp.latest_date, "p": resp.model_dump_json(), "u": now})
        conn.execute(text(
            f"DELETE FROM {table} WHERE latest_date <> :d"
        ), {"d": resp.latest_date})
        session.commit()


def _ensure_oprisk_board_snapshot_table(conn) -> None:
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS {_OPRISK_BOARD_SNAPSHOT_TABLE}("
        "board TEXT PRIMARY KEY, latest_date TEXT NOT NULL,"
        " payload_json TEXT NOT NULL, updated_at TEXT NOT NULL)"
    ))


def _load_oprisk_board_snapshot(board: str, latest_date: str) -> Optional[KdjBreadthResponse]:
    """读取板块机会风险曲线快照（board + latest_date 精确匹配）。"""
    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _ensure_oprisk_board_snapshot_table(conn)
        row = conn.execute(text(
            f"SELECT payload_json FROM {_OPRISK_BOARD_SNAPSHOT_TABLE}"
            " WHERE board = :b AND latest_date = :d"
        ), {"b": board, "d": latest_date}).fetchone()
        session.commit()
    if not row:
        return None
    try:
        snapshot = KdjBreadthResponse.model_validate_json(str(row[0]))
    except Exception as exc:  # noqa: BLE001 - corrupt snapshot falls back to on-demand compute
        logger.warning("oprisk board snapshot invalid for %s %s: %s", board, latest_date, exc)
        return None
    # causal_rising 是由点位序列派生的当日状态；每次读取按当前规则重算，避免旧快照沿用旧口径。
    return snapshot.model_copy(update={
        "causal_rising": _oprisk_causal_rising_from_points(snapshot.points),
    })


def _save_oprisk_board_snapshot(board: str, resp: KdjBreadthResponse) -> None:
    """保存板块机会风险曲线快照（每板块只保留最新一条）。"""
    from datetime import datetime as _datetime

    from src.storage import DatabaseManager

    now = _datetime.now().isoformat(timespec="seconds")
    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _ensure_oprisk_board_snapshot_table(conn)
        conn.execute(text(
            f"INSERT OR REPLACE INTO {_OPRISK_BOARD_SNAPSHOT_TABLE}"
            "(board, latest_date, payload_json, updated_at) VALUES (:b, :d, :p, :u)"
        ), {"b": board, "d": resp.latest_date, "p": resp.model_dump_json(), "u": now})
        session.commit()


def _delete_oprisk_board_snapshots() -> None:
    """清除板快照（盘后强制重算前调用）。"""
    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        conn = session.connection()
        _ensure_oprisk_board_snapshot_table(conn)
        conn.execute(text(f"DELETE FROM {_OPRISK_BOARD_SNAPSHOT_TABLE}"))
        session.commit()


def refresh_oprisk_rise_rank_snapshot() -> bool:
    """盘后数据更新完成后调用：补齐最新交易日 KDJ breadth 并重建排行榜快照入库。"""
    from src.storage import DatabaseManager

    _delete_oprisk_board_snapshots()
    _KDJ_CACHE.clear()
    _BOARD_KDJ_CACHE.clear()
    get_kdj_breadth(board="all")

    db = DatabaseManager()
    with db.get_session() as session:
        latest = session.connection().execute(text(
            "SELECT MAX(date) FROM market_kdj_daily WHERE over_pct IS NOT NULL"
        )).scalar()
        session.commit()
    latest = str(latest or "")
    if not latest:
        return False
    histories: dict = {}
    matrices: dict = {}
    resp = _build_oprisk_rise_rankings(
        latest, histories_out=histories, matrices_out=matrices,
    )
    _save_oprisk_rise_rank_snapshot(resp, histories=histories)
    _OPRISK_RANK_CACHE.clear()
    for segment_mode in ("history", "causal"):
        try:
            strategy_resp = _build_oprisk_strategy_summaries(
                latest,
                preloaded_matrices=matrices.get("matrices"),
                segment_mode=segment_mode,
            )
            _save_oprisk_strategy_snapshot(strategy_resp, segment_mode=segment_mode)
        except Exception:  # noqa: BLE001 - strategy snapshot is best-effort during refresh
            logger.warning(
                "oprisk %s strategy snapshot refresh failed", segment_mode, exc_info=True,
            )
    return True


@router.get(
    "/oprisk-rise-rankings",
    response_model=OpriskRiseRankingsResponse,
    responses={500: {"model": ErrorResponse}},
    summary="机会风险·上升段累计收益排行（全市场/创业板/科创板 × 1月~全量，A股前10 + 港股通前5）",
)
def get_oprisk_rise_rankings() -> OpriskRiseRankingsResponse:
    """按板块风险曲线的上升段，统计各时间窗口内 A 股前 10 / 港股通前 5 的段内首末收盘复利排行。"""
    import time as _time

    from src.storage import DatabaseManager

    db = DatabaseManager()
    with db.get_session() as session:
        latest = session.connection().execute(text(
            "SELECT MAX(date) FROM market_kdj_daily WHERE over_pct IS NOT NULL"
        )).scalar()
        session.commit()
    latest = str(latest or "")
    if not latest:
        raise HTTPException(status_code=404, detail={
            "error": "not_found",
            "message": "market_kdj_daily 无数据，请先运行 scripts/backfill_kdj_breadth.py",
        })

    # 每日盘后已落库的快照优先（O(1) 直接返回）
    snapshot = _load_oprisk_rise_rank_snapshot(latest)
    if snapshot is not None:
        return snapshot

    now = _time.time()
    cached = _OPRISK_RANK_CACHE.get(latest)
    if cached is not None and now - cached[0] < _OPRISK_RANK_CACHE_TTL:
        return cached[1]

    with _OPRISK_RANK_LOCK:
        snapshot = _load_oprisk_rise_rank_snapshot(latest)
        if snapshot is not None:
            return snapshot
        cached = _OPRISK_RANK_CACHE.get(latest)
        if cached is not None and now - cached[0] < _OPRISK_RANK_CACHE_TTL:
            return cached[1]
        histories: dict = {}
        try:
            resp = _build_oprisk_rise_rankings(latest, histories_out=histories)
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.error("oprisk-rise-rankings failed: %s", exc, exc_info=True)
            raise HTTPException(status_code=500, detail={
                "error": "internal_error", "message": str(exc),
            }) from exc
        try:
            _save_oprisk_rise_rank_snapshot(resp, histories=histories)
        except Exception:  # noqa: BLE001 - snapshot save is best-effort
            logger.warning("oprisk-rise-rankings snapshot save failed", exc_info=True)
        _OPRISK_RANK_CACHE.clear()
        _OPRISK_RANK_CACHE[latest] = (_time.time(), resp)
        return resp


def _oprisk_current_rising_boards() -> Optional[list[str]]:
    """读取当前板块风险曲线并判断是否处于上升趋势；失败时返回 None。"""
    try:
        board_points: dict[str, list] = {}
        for board in ("cyb", "star"):
            board_resp = _board_kdj_breadth(board)
            board_points[board] = board_resp.points
        return _oprisk_rising_boards_from_points(board_points)
    except Exception:  # noqa: BLE001 - status overlay must not break strategy summaries
        logger.warning("oprisk strategy rising-state check failed", exc_info=True)
        return None


def _with_current_oprisk_rising(
    resp: OpriskStrategySummariesResponse,
) -> OpriskStrategySummariesResponse:
    """在读取缓存快照时补上当前板块上升状态，避免旧快照缺少该字段。"""
    rising = _oprisk_current_rising_boards()
    if rising is not None:
        resp.rising_boards = rising
        resp.any_board_rising = bool(rising)
    return resp


@router.get(
    "/oprisk-strategy-summaries",
    response_model=OpriskStrategySummariesResponse,
    responses={404: {"model": ErrorResponse}, 500: {"model": ErrorResponse}},
    summary="机会风险·四套固定筛选策略近一年业绩与最新上升段选股",
)
def get_oprisk_strategy_summaries(
    segment_mode: Optional[str] = None,
) -> OpriskStrategySummariesResponse:
    """重放近一年上升段，返回四套筛选策略的收益、胜率、乘积排名与最新选股。"""
    from src.storage import DatabaseManager

    segment_mode = _normalize_oprisk_segment_mode(segment_mode)
    db = DatabaseManager()
    with db.get_session() as session:
        latest = session.connection().execute(text(
            "SELECT MAX(date) FROM market_kdj_daily WHERE over_pct IS NOT NULL"
        )).scalar()
        session.commit()
    latest = str(latest or "")
    if not latest:
        raise HTTPException(status_code=404, detail={
            "error": "not_found",
            "message": "market_kdj_daily 无数据，请先运行 scripts/backfill_kdj_breadth.py",
        })

    snapshot = _load_oprisk_strategy_snapshot(latest, segment_mode)
    if snapshot is not None:
        return _with_current_oprisk_rising(snapshot)

    with _OPRISK_STRATEGY_LOCK:
        snapshot = _load_oprisk_strategy_snapshot(latest, segment_mode)
        if snapshot is not None:
            return _with_current_oprisk_rising(snapshot)
        try:
            resp = _build_oprisk_strategy_summaries(latest, segment_mode=segment_mode)
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.error("oprisk-strategy-summaries failed: %s", exc, exc_info=True)
            raise HTTPException(status_code=500, detail={
                "error": "internal_error", "message": str(exc),
            }) from exc
        try:
            _save_oprisk_strategy_snapshot(resp, segment_mode=segment_mode)
        except Exception:  # noqa: BLE001 - snapshot save is best-effort
            logger.warning("oprisk strategy snapshot save failed", exc_info=True)
        return _with_current_oprisk_rising(resp)


@router.get(
    "/oprisk-score-percentiles",
    response_model=OpriskScorePercentilesResponse,
    responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}},
    summary="机会风险·个股评分排行分位（按外部所选日期区间）",
)
def get_oprisk_score_percentiles(
    start: str = Query(..., description="区间开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="区间结束日期 YYYY-MM-DD"),
    segment_mode: Optional[str] = None,
) -> OpriskScorePercentilesResponse:
    """返回评分排行候选的当前评分在 [start, end] 历史评分中的 mid-rank 百分位。

    区间由机会风险主图当前选择的时间范围（含手动缩放）传入，不在此接口内固定窗口。
    """
    segment_mode = _normalize_oprisk_segment_mode(segment_mode)
    try:
        date.fromisoformat(start)
        date.fromisoformat(end)
    except ValueError:
        raise HTTPException(status_code=400, detail={
            "error": "bad_request",
            "message": "日期格式需为 YYYY-MM-DD",
        })
    if start > end:
        raise HTTPException(status_code=400, detail={
            "error": "bad_request",
            "message": "开始日期不能晚于结束日期",
        })

    snapshot = _load_latest_oprisk_rise_rank_snapshot()
    if snapshot is None:
        snapshot = get_oprisk_rise_rankings()

    score_items = (
        snapshot.causal_score_ranking_all or snapshot.causal_score_ranking
        if segment_mode == "causal"
        else snapshot.score_ranking_all or snapshot.score_ranking
    )
    if not score_items:
        raise HTTPException(status_code=404, detail={
            "error": "not_found",
            "message": "排行快照缺少当前口径的评分排行，请等待快照重建",
        })

    histories = _load_oprisk_score_histories(snapshot.latest_date)
    if histories is None:
        with _OPRISK_SCORE_HISTORY_LOCK:
            histories = _load_oprisk_score_histories(snapshot.latest_date)
            if histories is None:
                logger.info(
                    "Building OPRISK score history cache for %s",
                    snapshot.latest_date,
                )
                histories = _oprisk_score_histories_from_snapshot(snapshot)
                try:
                    _save_oprisk_score_histories(snapshot.latest_date, histories)
                except Exception as exc:  # noqa: BLE001 - percentile response is still useful
                    logger.warning(
                        "OPRISK score history cache save failed for %s: %s",
                        snapshot.latest_date,
                        exc,
                    )

    items: list[OpriskScorePercentileItem] = []
    for item in score_items:
        history = (
            (histories.get(item.market) or {}).get(item.code) or {}
            if histories else {}
        )
        values = [
            score for day, score in history.items()
            if start <= str(day) <= end
        ]
        items.append(OpriskScorePercentileItem(
            code=item.code,
            market=item.market,
            score_percentile=_oprisk_midrank_percentile(values, item.score),
        ))
    return OpriskScorePercentilesResponse(
        latest_date=snapshot.latest_date,
        start=start,
        end=end,
        items=items,
    )
