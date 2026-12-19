# -*- coding: utf-8 -*-
"""Market statistics API endpoints."""

from __future__ import annotations

import logging
from datetime import date
import threading
from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Query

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
    MvKlinePoint,
    AshareMvKlineResponse,
    MarginMktRatioPoint,
    MarginMktRatioResponse,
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
    """按日期区间返回 VIX 日收盘序列（升序），供回测资金曲线叠加对比。"""
    import time as _time

    from data_provider.tushare_fetcher import TushareFetcher

    start = start_date.replace("-", "")
    end = end_date.replace("-", "")
    cache_key = (start, end)
    cached = _VIX_CACHE.get(cache_key)
    if cached is not None and _time.time() - cached[0] < _VIX_CACHE_TTL:
        return cached[1]

    api = TushareFetcher.get_instance()._api
    if api is None:
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Tushare API 未初始化"})

    try:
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
    except Exception as exc:
        logger.error("vix_index fetch failed [%s, %s]: %s", start_date, end_date, exc)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": str(exc)}) from exc

    points: list[VixCurvePoint] = []
    for df in frames:
        for _, row in df.iterrows():
            raw = str(row.get("trade_date", ""))
            if len(raw) != 8:
                continue
            close = row.get("close")
            if close is None or close != close:  # NaN 过滤
                continue
            pct = row.get("pct_change")
            points.append(
                VixCurvePoint(
                    date=f"{raw[:4]}-{raw[4:6]}-{raw[6:]}",
                    close=float(close),
                    pct_change=(float(pct) if pct is not None and pct == pct else None),
                )
            )
    points.sort(key=lambda p: p.date)

    resp = VixCurveResponse(start_date=start_date, end_date=end_date, total=len(points), points=points)
    _VIX_CACHE.clear()
    _VIX_CACHE[cache_key] = (_time.time(), resp)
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
