# -*- coding: utf-8 -*-
"""公募基金数据 API 端点。"""

from __future__ import annotations

import logging
import time
from datetime import date, datetime, timedelta
from typing import List, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import bindparam, case, func

from src.data.stock_index_loader import get_index_stock_name
from src.storage import DatabaseManager, PublicFund, PublicFundPortfolio, PublicFundNav, ThsIndustryMap

logger = logging.getLogger(__name__)

router = APIRouter()

# 行业聚合结果缓存：key=(report_date, top_stocks) → (时间戳, response)
_INDUSTRY_CACHE: dict = {}
_INDUSTRY_CACHE_TTL = 600  # 秒


class PublicFundPortfolioTopItem(BaseModel):
    rank: int
    symbol: str
    name: Optional[str] = None
    industry: Optional[str] = None  # 同花顺行业分类（未映射为 None）
    fund_count: int
    total_mkv: float  # 持仓市值合计（元）
    avg_stk_mkv_ratio: Optional[float] = None  # 平均占基金股票市值比（%）
    share_pct: Optional[float] = None  # 占全部公募持仓总市值的比例（%）
    prev_share_pct: Optional[float] = None
    share_change_pp: Optional[float] = None  # 占比环比变化（百分点）
    prev_fund_count: Optional[int] = None  # 上期持仓基金数
    prev_mkv: Optional[float] = None  # 上期持仓市值（元）
    mkv_change_pct: Optional[float] = None  # 持仓市值环比变化（%）
    fund_count_change: Optional[int] = None  # 持仓基金数环比变化（个）
    report_date: str


class PublicFundPortfolioTopResponse(BaseModel):
    report_date: str
    prev_report_date: Optional[str] = None  # 环比对比的上期报告期
    total_rows: int  # 报告期持仓明细总行数
    total_symbols: int  # 报告期个股总数（分页 total）
    page: int = 1
    page_size: int = 100
    sort_by: Optional[str] = None  # 当前排序字段
    sort_order: str = "desc"
    items: List[PublicFundPortfolioTopItem]


def _parse_period(period: str) -> date:
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(period, fmt).date()
        except ValueError:
            continue
    raise HTTPException(status_code=400, detail=f"非法报告期格式: {period}")


@router.get("/portfolio-top", response_model=PublicFundPortfolioTopResponse)
def get_portfolio_top(
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(50, ge=1, le=200, description="每页条数"),
    period: Optional[str] = Query(None, description="报告期 YYYY-MM-DD / YYYYMMDD，默认取最新"),
    sort_by: Optional[str] = Query(None, description="排序字段: total_mkv/mkv_change_pct/fund_count/fund_count_change，默认 total_mkv"),
    sort_order: str = Query("desc", pattern="^(asc|desc)$", description="排序方向"),
):
    """全量个股持仓（服务端分页 + 服务端排序，含环比）。"""
    db = DatabaseManager()
    # 源数据存在异常 ratio（>100% 甚至百万级），聚合时只取有效区间
    valid_ratio = case(
        (
            func.coalesce(PublicFundPortfolio.stk_mkv_ratio, 0).between(0, 100),
            PublicFundPortfolio.stk_mkv_ratio,
        ),
        else_=None,
    )
    _SORT_FIELDS = {"total_mkv", "mkv_change_pct", "fund_count", "fund_count_change", "share_change_pp"}
    if sort_by is not None and sort_by not in _SORT_FIELDS:
        raise HTTPException(status_code=400, detail=f"非法排序字段: {sort_by}，可选 {sorted(_SORT_FIELDS)}")
    sort_key = sort_by if sort_by is not None else "total_mkv"
    reverse = sort_order != "asc"

    with db.get_session() as session:
        if period:
            report_day = _parse_period(period)
        else:
            report_day = session.query(func.max(PublicFundPortfolio.report_date)).scalar()
        if report_day is None:
            raise HTTPException(status_code=404, detail="public_fund_portfolio 表无数据")

        # 全量个股聚合（~3.5k 行；环比排序需与上期对比后排序，故不在此分页）
        rows = (
            session.query(
                PublicFundPortfolio.symbol,
                func.sum(PublicFundPortfolio.mkv).label("total_mkv"),
                func.count(func.distinct(PublicFundPortfolio.fund_ts_code)).label("fund_count"),
                func.avg(valid_ratio).label("avg_ratio"),
            )
            .filter(PublicFundPortfolio.report_date == report_day)
            .group_by(PublicFundPortfolio.symbol)
            .all()
        )

        total_rows = (
            session.query(func.count())
            .select_from(PublicFundPortfolio)
            .filter(PublicFundPortfolio.report_date == report_day)
            .scalar() or 0
        )
        total_symbols = (
            session.query(func.count(func.distinct(PublicFundPortfolio.symbol)))
            .filter(PublicFundPortfolio.report_date == report_day)
            .scalar() or 0
        )

        # 环比：取表中上一位报告期，聚合上期个股市值/基金数
        prev_day = (
            session.query(func.max(PublicFundPortfolio.report_date))
            .filter(PublicFundPortfolio.report_date < report_day)
            .scalar()
        )
        prev_agg: dict[str, dict] = {}
        if prev_day is not None:
            prev_rows = (
                session.query(
                    PublicFundPortfolio.symbol,
                    func.sum(PublicFundPortfolio.mkv).label("total_mkv"),
                    func.count(func.distinct(PublicFundPortfolio.fund_ts_code)).label("fund_count"),
                )
                .filter(PublicFundPortfolio.report_date == prev_day)
                .group_by(PublicFundPortfolio.symbol)
                .all()
            )
            prev_agg = {
                str(r.symbol or "").strip(): {
                    "mkv": float(r.total_mkv or 0),
                    "fund_count": int(r.fund_count or 0),
                }
                for r in prev_rows
            }

        industry_map: dict[str, str] = {
            str(code).strip(): str(name).strip()
            for code, name in session.query(ThsIndustryMap.stock_code, ThsIndustryMap.industry_name).all()
        }

    items: List[PublicFundPortfolioTopItem] = []
    report_date_str = report_day.strftime("%Y-%m-%d") if hasattr(report_day, "strftime") else str(report_day)
    prev_date_str = None
    if prev_day is not None and hasattr(prev_day, "strftime"):
        prev_date_str = prev_day.strftime("%Y-%m-%d")

    # 全量记录 + 环比 → 服务端排序 → 切页
    total_mkv_all = sum(float(r.total_mkv or 0) for r in rows)
    prev_total_mkv_all = sum(p["mkv"] for p in prev_agg.values())
    records: List[dict] = []
    for row in rows:
        symbol = str(row.symbol or "").strip()
        cur_mkv = float(row.total_mkv or 0)
        cur_fund_count = int(row.fund_count or 0)
        prev = prev_agg.get(symbol)
        prev_mkv = prev["mkv"] if prev else None
        prev_fund_count = prev["fund_count"] if prev else None
        share_pct = round(cur_mkv / total_mkv_all * 100, 3) if total_mkv_all > 0 else None
        prev_share_pct = (
            round(prev_mkv / prev_total_mkv_all * 100, 3)
            if prev_mkv is not None and prev_total_mkv_all > 0 else None
        )
        try:
            name = get_index_stock_name(symbol)
        except Exception:  # 名称解析失败不阻断
            name = None
        records.append({
            "symbol": symbol,
            "name": name,
            "industry": industry_map.get(symbol.split(".")[0].strip()),
            "fund_count": cur_fund_count,
            "total_mkv": cur_mkv,
            "avg_stk_mkv_ratio": (float(row.avg_ratio) if row.avg_ratio is not None else None),
            "share_pct": share_pct,
            "prev_share_pct": prev_share_pct,
            "share_change_pp": (
                round(share_pct - prev_share_pct, 3)
                if share_pct is not None and prev_share_pct is not None else None
            ),
            "prev_fund_count": prev_fund_count,
            "prev_mkv": prev_mkv,
            "mkv_change_pct": (
                round((cur_mkv - prev_mkv) / prev_mkv * 100, 2)
                if prev_mkv is not None and prev_mkv > 0 else None
            ),
            "fund_count_change": (
                cur_fund_count - prev_fund_count if prev_fund_count is not None else None
            ),
        })

    def _skey(v):
        # 排序时空值始终排最后（升序/降序均如此）
        if v is None:
            return float("-inf") if reverse else float("inf")
        return v

    records.sort(key=lambda r: _skey(r[sort_key]), reverse=reverse)

    items: List[PublicFundPortfolioTopItem] = []
    page_records = records[(page - 1) * page_size: page * page_size]
    for i, rec in enumerate(page_records, 1):
        items.append(PublicFundPortfolioTopItem(
            rank=(page - 1) * page_size + i,
            report_date=report_date_str,
            **rec,
        ))

    return PublicFundPortfolioTopResponse(
        report_date=report_date_str,
        prev_report_date=prev_date_str,
        total_rows=total_rows,
        total_symbols=total_symbols,
        page=page,
        page_size=page_size,
        sort_by=sort_key,
        sort_order=sort_order,
        items=items,
    )


class PublicFundIndustryStockItem(BaseModel):
    rank: int
    symbol: str
    name: Optional[str] = None
    fund_count: int
    total_mkv: float  # 元
    avg_stk_mkv_ratio: Optional[float] = None
    industry_share_pct: float  # 占该行业持仓市值的比例（%）
    prev_fund_count: Optional[int] = None
    prev_mkv: Optional[float] = None
    mkv_change_pct: Optional[float] = None  # 持仓市值环比变化（%）
    fund_count_change: Optional[int] = None
    prev_industry_share_pct: Optional[float] = None  # 上期占该行业比（%）
    industry_share_change_pp: Optional[float] = None  # 占该行业比环比变化（百分点）


class PublicFundIndustryItem(BaseModel):
    rank: int
    industry: str
    total_mkv: float  # 元
    share_pct: float  # 占全部公募持仓市值的比例（%）
    fund_count: int
    stock_count: int
    prev_mkv: Optional[float] = None
    prev_share_pct: Optional[float] = None
    share_change_pp: Optional[float] = None  # 仓位占比环比变化（百分点）
    mkv_change_pct: Optional[float] = None  # 持仓市值环比变化（%）
    fund_count_change: Optional[int] = None
    top_stocks: List[PublicFundIndustryStockItem]


class PublicFundIndustryResponse(BaseModel):
    report_date: str
    prev_report_date: Optional[str] = None
    total_mkv: float
    mapped_symbols: int
    unmapped_symbols: int
    industries: List[PublicFundIndustryItem]


@router.get("/portfolio-industry", response_model=PublicFundIndustryResponse)
def get_portfolio_industry(
    top_stocks: int = Query(0, ge=0, le=9999, description="每个行业返回的重仓个股条数，0=返回行业全部个股"),
    period: Optional[str] = Query(None, description="报告期 YYYY-MM-DD / YYYYMMDD，默认取最新"),
):
    """按同花顺行业分类汇总公募持仓：行业仓位占比 + 每行业重仓个股（含环比）。"""
    db = DatabaseManager()
    # 源数据存在异常 ratio（>100% 甚至百万级），聚合时只取有效区间
    valid_ratio = case(
        (
            func.coalesce(PublicFundPortfolio.stk_mkv_ratio, 0).between(0, 100),
            PublicFundPortfolio.stk_mkv_ratio,
        ),
        else_=None,
    )
    UNMAPPED = "其他（未分类）"
    # symbol 去掉交易所后缀，用于 JOIN 行业映射（stock_code 无后缀）
    sym_code = func.substr(
        PublicFundPortfolio.symbol,
        1,
        func.instr(PublicFundPortfolio.symbol + ".", ".") - 1,
    )
    with db.get_session() as session:
        if period:
            report_day = _parse_period(period)
        else:
            report_day = session.query(func.max(PublicFundPortfolio.report_date)).scalar()
        if report_day is None:
            raise HTTPException(status_code=404, detail="public_fund_portfolio 表无数据")

        # 全量持仓报告期（中报/年报）聚合耗时较长（百万行级），加 TTL 缓存
        cache_key = (report_day, top_stocks)
        cached = _INDUSTRY_CACHE.get(cache_key)
        if cached is not None and time.time() - cached[0] < _INDUSTRY_CACHE_TTL:
            return cached[1]

        # 纯 SQL 聚合（中报/年报全量持仓可达数百万行，禁止拉明细进 Python）
        def _symbol_agg(day):
            rows = (
                session.query(
                    PublicFundPortfolio.symbol,
                    func.sum(PublicFundPortfolio.mkv).label("total_mkv"),
                    func.count(func.distinct(PublicFundPortfolio.fund_ts_code)).label("fund_count"),
                    func.avg(valid_ratio).label("avg_ratio"),
                )
                .filter(PublicFundPortfolio.report_date == day)
                .group_by(PublicFundPortfolio.symbol)
                .all()
            )
            return {
                str(r.symbol or "").strip(): {
                    "mkv": float(r.total_mkv or 0),
                    "fund_count": int(r.fund_count or 0),
                    "avg_ratio": (float(r.avg_ratio) if r.avg_ratio is not None else None),
                }
                for r in rows
            }

        def _industry_fund_count(day):
            """按行业精确去重统计持仓基金数（LEFT JOIN 行业映射，未映射归 UNMAPPED）。"""
            ind_expr = case(
                (ThsIndustryMap.industry_name.is_(None), UNMAPPED),
                else_=ThsIndustryMap.industry_name,
            )
            rows = (
                session.query(ind_expr, func.count(func.distinct(PublicFundPortfolio.fund_ts_code)))
                .outerjoin(ThsIndustryMap, sym_code == ThsIndustryMap.stock_code)
                .filter(PublicFundPortfolio.report_date == day)
                .group_by(ind_expr)
                .all()
            )
            return {str(r[0]): int(r[1] or 0) for r in rows}

        stock_agg = _symbol_agg(report_day)

        # 环比：取表中上一位报告期
        prev_day = (
            session.query(func.max(PublicFundPortfolio.report_date))
            .filter(PublicFundPortfolio.report_date < report_day)
            .scalar()
        )
        prev_stock_agg = _symbol_agg(prev_day) if prev_day is not None else {}
        industry_fund_count = _industry_fund_count(report_day)
        prev_industry_fund_count = _industry_fund_count(prev_day) if prev_day is not None else {}

        industry_map: dict[str, str] = {
            str(code).strip(): str(name).strip()
            for code, name in session.query(ThsIndustryMap.stock_code, ThsIndustryMap.industry_name).all()
        }

    prev_total_mkv = sum(a["mkv"] for a in prev_stock_agg.values())

    # 上期行业市值聚合（个股聚合结果累加，轻量）
    prev_industry_agg: dict[str, dict] = {}
    for symbol, agg in prev_stock_agg.items():
        pind = industry_map.get(symbol.split(".")[0].strip()) or UNMAPPED
        pb = prev_industry_agg.setdefault(pind, {"mkv": 0.0})
        pb["mkv"] += agg["mkv"]

    # 按行业聚合（行业市值 = 个股聚合结果累加；基金数来自 SQL 精确去重）
    total_mkv = sum(a["mkv"] for a in stock_agg.values())
    if total_mkv <= 0:
        raise HTTPException(status_code=404, detail="报告期内无有效持仓市值数据")
    industry_agg: dict[str, dict] = {}
    mapped_count = 0
    for symbol, agg in stock_agg.items():
        ind = industry_map.get(symbol.split(".")[0].strip())
        if ind:
            mapped_count += 1
        else:
            ind = UNMAPPED
        bucket = industry_agg.setdefault(ind, {"mkv": 0.0, "stocks": []})
        bucket["mkv"] += agg["mkv"]
        bucket["stocks"].append((symbol, agg))

    industries: List[PublicFundIndustryItem] = []
    report_date_str = report_day.strftime("%Y-%m-%d") if hasattr(report_day, "strftime") else str(report_day)
    prev_date_str = None
    if prev_day is not None and hasattr(prev_day, "strftime"):
        prev_date_str = prev_day.strftime("%Y-%m-%d")

    def _mkv_chg(cur: float, prev: float | None) -> float | None:
        if prev is None or prev <= 0:
            return None
        return round((cur - prev) / prev * 100, 2)

    for i, (ind, bucket) in enumerate(
        sorted(industry_agg.items(), key=lambda kv: kv[1]["mkv"], reverse=True), 1
    ):
        ind_mkv = bucket["mkv"]
        stocks_sorted = sorted(bucket["stocks"], key=lambda s: s[1]["mkv"], reverse=True)
        if top_stocks > 0:
            stocks_sorted = stocks_sorted[:top_stocks]
        prev_ind = prev_industry_agg.get(ind)
        prev_ind_mkv = prev_ind["mkv"] if prev_ind else None
        stock_items: List[PublicFundIndustryStockItem] = []
        for j, (symbol, agg) in enumerate(stocks_sorted, 1):
            name = None
            try:
                name = get_index_stock_name(symbol)
            except Exception:
                name = None
            prev = prev_stock_agg.get(symbol)
            prev_ind_share = (
                round(prev["mkv"] / prev_ind_mkv * 100, 2)
                if prev is not None and prev_ind_mkv is not None and prev_ind_mkv > 0
                else None
            )
            cur_ind_share = round(agg["mkv"] / ind_mkv * 100, 2)
            stock_items.append(PublicFundIndustryStockItem(
                rank=j,
                symbol=symbol,
                name=name,
                fund_count=agg["fund_count"],
                total_mkv=agg["mkv"],
                avg_stk_mkv_ratio=agg["avg_ratio"],
                industry_share_pct=cur_ind_share,
                prev_fund_count=(prev["fund_count"] if prev else None),
                prev_mkv=(prev["mkv"] if prev else None),
                mkv_change_pct=_mkv_chg(agg["mkv"], prev["mkv"] if prev else None),
                fund_count_change=(
                    agg["fund_count"] - prev["fund_count"] if prev else None
                ),
                prev_industry_share_pct=prev_ind_share,
                industry_share_change_pp=(
                    round(cur_ind_share - prev_ind_share, 2) if prev_ind_share is not None else None
                ),
            ))
        # 行业环比
        prev_ind_mkv = prev_ind["mkv"] if prev_ind else None
        prev_share = (
            round(prev_ind_mkv / prev_total_mkv * 100, 2)
            if prev_ind_mkv is not None and prev_total_mkv > 0 else None
        )
        cur_share = round(ind_mkv / total_mkv * 100, 2)
        prev_fund_cnt = prev_industry_fund_count.get(ind)
        industries.append(PublicFundIndustryItem(
            rank=i,
            industry=ind,
            total_mkv=ind_mkv,
            share_pct=cur_share,
            fund_count=industry_fund_count.get(ind, 0),
            stock_count=len(bucket["stocks"]),
            prev_mkv=prev_ind_mkv,
            prev_share_pct=prev_share,
            share_change_pp=(round(cur_share - prev_share, 2) if prev_share is not None else None),
            mkv_change_pct=_mkv_chg(ind_mkv, prev_ind_mkv),
            fund_count_change=(
                industry_fund_count.get(ind, 0) - prev_fund_cnt
                if prev_fund_cnt is not None else None
            ),
            top_stocks=stock_items,
        ))

    resp = PublicFundIndustryResponse(
        report_date=report_date_str,
        prev_report_date=prev_date_str,
        total_mkv=total_mkv,
        mapped_symbols=mapped_count,
        unmapped_symbols=len(stock_agg) - mapped_count,
        industries=industries,
    )
    _INDUSTRY_CACHE[cache_key] = (time.time(), resp)
    return resp


# ── 行业仓位变化趋势（行业展开曲线图） ──────────────────────────

_TREND_CACHE: dict = {}  # key: 全部报告期元组 → (时间戳, {行业: [(日期, 仓位占比%)]})
_TREND_CACHE_TTL = 600  # 秒


class PublicFundIndustryTrendPoint(BaseModel):
    report_date: str
    share_pct: float  # 行业仓位占比（%）


class PublicFundIndustryTrendItem(BaseModel):
    industry: str
    points: List[PublicFundIndustryTrendPoint]


class PublicFundIndustryTrendResponse(BaseModel):
    periods: List[str]  # 全部报告期（升序）
    items: List[PublicFundIndustryTrendItem]


@router.get("/portfolio-industry-trend", response_model=PublicFundIndustryTrendResponse)
def get_portfolio_industry_trend(
    industry: Optional[str] = Query(None, description="行业名称；不传返回全部行业"),
):
    """各行业仓位占比随报告期的变化趋势（按全部持仓市值口径，逐期聚合）。"""
    db = DatabaseManager()
    UNMAPPED = "其他（未分类）"
    with db.get_session() as session:
        periods = [
            d
            for (d,) in session.query(PublicFundPortfolio.report_date)
            .distinct()
            .order_by(PublicFundPortfolio.report_date)
            .all()
        ]
        if not periods:
            raise HTTPException(status_code=404, detail="public_fund_portfolio 表无数据")
        cache_key = tuple(str(p) for p in periods)

        cached = _TREND_CACHE.get(cache_key)
        if cached is not None and time.time() - cached[0] < _TREND_CACHE_TTL:
            series = cached[1]
        else:
            industry_map: dict[str, str] = {
                str(code).strip(): str(name).strip()
                for code, name in session.query(
                    ThsIndustryMap.stock_code, ThsIndustryMap.industry_name
                ).all()
            }
            series: dict[str, list[tuple[str, float]]] = {}
            for day in periods:
                rows = (
                    session.query(
                        PublicFundPortfolio.symbol,
                        func.sum(PublicFundPortfolio.mkv).label("mkv"),
                    )
                    .filter(PublicFundPortfolio.report_date == day)
                    .group_by(PublicFundPortfolio.symbol)
                    .all()
                )
                ind_mkv: dict[str, float] = {}
                for sym, mkv in rows:
                    ind = industry_map.get(str(sym or "").split(".")[0].strip()) or UNMAPPED
                    ind_mkv[ind] = ind_mkv.get(ind, 0.0) + float(mkv or 0)
                total = sum(ind_mkv.values())
                if total <= 0:
                    continue
                dstr = day.strftime("%Y-%m-%d") if hasattr(day, "strftime") else str(day)
                for ind, mkv in ind_mkv.items():
                    series.setdefault(ind, []).append((dstr, round(mkv / total * 100, 2)))
            _TREND_CACHE.clear()
            _TREND_CACHE[cache_key] = (time.time(), series)

    items: List[PublicFundIndustryTrendItem] = []
    wanted = industry.strip() if industry else None
    for ind, points in sorted(series.items(), key=lambda kv: -(kv[1][-1][1] if kv[1] else 0)):
        if wanted and ind != wanted:
            continue
        items.append(PublicFundIndustryTrendItem(
            industry=ind,
            points=[PublicFundIndustryTrendPoint(report_date=d, share_pct=sp) for d, sp in points],
        ))
    return PublicFundIndustryTrendResponse(periods=list(cache_key), items=items)


# ── 基金净值总览（fund_nav，区间涨跌幅） ──────────────────────────

_NAV_CACHE: dict = {}  # key: 最新净值日期 str → (时间戳, records 列表)
_NAV_CACHE_TTL = 600  # 秒

_NAV_SORT_FIELDS = {"chg_1w", "chg_1m", "chg_3m", "chg_6m", "chg_1y", "chg_ytd"}

# 区间 → 回看自然日数（锚点日 = 最新净值日期 - N 天，取该日或之前最近一条净值）
_NAV_ANCHOR_OFFSETS = {
    "chg_1w": 7,
    "chg_1m": 30,
    "chg_3m": 91,
    "chg_6m": 182,
    "chg_1y": 365,
}

# 锚点扫描窗口（天）：每只基金几乎每个交易日都披露净值，
# 只在锚点日前 N 天的窗口内取「锚点日前最近一条净值」，避免全表扫描。
# 窗口内无净值的基金（长期停牌/清盘）该区间涨跌幅记 None。
_NAV_WINDOW_DAYS = 60
# 最新净值扫描窗口：存续基金正常每日披露，30 天未披露视为无最新净值
_NAV_LATEST_WINDOW_DAYS = 30


class PublicFundNavItem(BaseModel):
    rank: int
    ts_code: str
    name: Optional[str] = None
    fund_type: Optional[str] = None
    management: Optional[str] = None
    nav_date: Optional[str] = None  # 该基金最新净值日期
    unit_nav: Optional[float] = None  # 最新单位净值
    accum_nav: Optional[float] = None  # 最新累计净值
    chg_1w: Optional[float] = None  # 近 1 周涨跌幅（%）
    chg_1m: Optional[float] = None  # 近 1 月涨跌幅（%）
    chg_3m: Optional[float] = None  # 近 3 月涨跌幅（%）
    chg_6m: Optional[float] = None  # 近 6 月涨跌幅（%）
    chg_1y: Optional[float] = None  # 近 1 年涨跌幅（%）
    chg_ytd: Optional[float] = None  # 今年来涨跌幅（%）


class PublicFundNavResponse(BaseModel):
    nav_date: str  # 全市场最新净值日期
    total: int  # 基金总数（分页 total）
    page: int = 1
    page_size: int = 50
    sort_by: str = "chg_ytd"
    sort_order: str = "desc"
    items: List[PublicFundNavItem]


def _nav_chg(
    cur: tuple[float | None, float | None, float | None],
    base: tuple[float | None, float | None, float | None],
    allow_adj: bool = True,
) -> float | None:
    """计算区间涨跌幅（%）。cur/base 为 (unit_nav, accum_nav, adj_nav)。

    优先复权净值（分红再投资口径），但 Tushare 部分基金在转型/份额折算后
    复权净值口径发生跳变（如 中信保诚稳鸿债券 2026-06 复权值突然放大 6 倍、
    鹏华弘达 2026-06 复权值翻倍），故先用累计净值收益率交叉校验复权口径，
    偏差超阈值则退化用累计/单位净值；allow_adj=False 表示区间内检测到
    复权净值单日跳变（口径重置），直接跳过复权口径。
    """
    cu, ca, cj = cur
    bu, ba, bj = base

    def _ratio(a: float | None, b: float | None) -> float | None:
        if a is None or b is None or a <= 0 or b <= 0:
            return None
        return a / b

    r_adj = _ratio(cj, bj) if allow_adj else None
    r_acc = _ratio(ca, ba)
    r_unit = _ratio(cu, bu)

    if r_adj is not None:
        # 口径一致性校验：复权与累计收益率应接近（分红多的基金复权略高，2 倍阈值足够宽）
        if r_acc is None or 0.5 < r_adj / r_acc < 2.0:
            return round((r_adj - 1) * 100, 2)
    if r_acc is not None:
        return round((r_acc - 1) * 100, 2)
    if r_unit is not None:
        return round((r_unit - 1) * 100, 2)
    return None


# 复权净值单日跳变阈值：正常单日涨跌不会超过该值（A股涨跌停约 10%），
# 超过即视为转型/份额折算导致的复权口径重置
_ADJ_DAILY_JUMP_THRESHOLD = 0.25


def _adj_rescaled_funds(session, start: str, end: str) -> set[str]:
    """检测 [start, end] 区间内复权净值发生单日跳变的基金（口径重置标志）。

    复权净值的设计目标是连续（分红不改变复权净值），正常日变动幅度很小；
    若区间内出现单日跳变超阈值，说明源数据在该日切换了复权口径，区间两端
    不可直接相除。用 SQLite 窗口函数 LAG 一次扫描完成。
    """
    from sqlalchemy import text

    sql = text(
        "WITH w AS ("
        "  SELECT ts_code, adj_nav,"
        "         LAG(adj_nav) OVER (PARTITION BY ts_code ORDER BY nav_date) AS prev_adj"
        "  FROM public_fund_nav"
        "  WHERE nav_date >= :s AND nav_date <= :e AND adj_nav IS NOT NULL AND adj_nav > 0"
        ") "
        "SELECT ts_code FROM w "
        "WHERE prev_adj IS NOT NULL AND ABS(adj_nav / prev_adj - 1) > :th "
        "GROUP BY ts_code"
    )
    return {
        str(r[0]).strip()
        for r in session.execute(sql, {"s": start, "e": end, "th": _ADJ_DAILY_JUMP_THRESHOLD})
    }


def _nav_records(session) -> tuple[str, list[dict]]:
    """计算全量基金各区间涨跌幅（基于最新净值日期的锚点日）。"""
    from src.storage import PublicFund, PublicFundNav

    from sqlalchemy import text

    latest_day = session.query(func.max(PublicFundNav.nav_date)).scalar()
    if latest_day is None:
        raise HTTPException(status_code=404, detail="public_fund_nav 表无数据，请先回填净值")

    # 锚点日：区间起点（取该日或之前最近一条净值）
    anchors: dict[str, str] = {}
    for key, offset in _NAV_ANCHOR_OFFSETS.items():
        anchors[key] = (latest_day - timedelta(days=offset)).strftime("%Y-%m-%d")
    # 今年来：年初（1 月 1 日）或之前最近一条净值
    anchors["chg_ytd"] = f"{latest_day.year}-01-01"

    def _nav_at(day: str | None) -> dict[str, tuple[str, float | None, float | None, float | None]]:
        """每只基金在 day（含）之前最新一条净值；day=None 取各基金最新一条。

        利用 SQLite GROUP BY + MAX() 裸列特性（bare column 取自 MAX 所在行），
        并限制在窗口天数内扫描，单次查询只扫窗口期数据，避免大表全扫。
        """
        if day:
            win_start = (
                datetime.strptime(day, "%Y-%m-%d").date() - timedelta(days=_NAV_WINDOW_DAYS)
            ).strftime("%Y-%m-%d")
            sql = text(
                "SELECT ts_code, MAX(nav_date), unit_nav, accum_nav, adj_nav "
                "FROM public_fund_nav WHERE nav_date > :s AND nav_date <= :d GROUP BY ts_code"
            )
            rows = session.execute(sql, {"s": win_start, "d": day}).all()
        else:
            win_start = (latest_day - timedelta(days=_NAV_LATEST_WINDOW_DAYS)).strftime("%Y-%m-%d")
            sql = text(
                "SELECT ts_code, MAX(nav_date), unit_nav, accum_nav, adj_nav "
                "FROM public_fund_nav WHERE nav_date > :s GROUP BY ts_code"
            )
            rows = session.execute(sql, {"s": win_start}).all()
        out: dict[str, tuple[str, float | None, float | None, float | None]] = {}
        for ts_code, nav_date, unit, accum, adj in rows:
            out[str(ts_code).strip()] = (
                nav_date.strftime("%Y-%m-%d") if hasattr(nav_date, "strftime") else str(nav_date),
                unit, accum, adj,
            )
        return out

    latest_map = _nav_at(None)
    latest: dict[str, tuple[str, float | None, float | None, float | None]] = latest_map

    anchor_navs = {key: _nav_at(day) for key, day in anchors.items()}

    latest_day_str = latest_day.strftime("%Y-%m-%d")
    # 逐区间检测复权净值口径跳变的基金：区间内单日跳变超阈值 → 该区间不可用复权口径
    rescaled: dict[str, set[str]] = {
        key: _adj_rescaled_funds(session, day, latest_day_str)
        for key, day in anchors.items()
    }

    # 基金基础信息（名称/类型/管理人），名称优先 pre_name，缺省用全名
    from sqlalchemy import func as sa_func
    name_expr = sa_func.coalesce(PublicFund.pre_name, PublicFund.name)
    fund_meta: dict[str, dict] = {
        str(r[0]).strip(): {"name": r[1], "fund_type": r[2], "management": r[3]}
        for r in session.query(
            PublicFund.ts_code, name_expr, PublicFund.fund_type, PublicFund.management
        ).all()
    }

    # 只输出 public_fund 中的存续基金（A/C 合并口径），避免份额重复
    records: list[dict] = []
    for ts_code, meta in fund_meta.items():
        cur = latest.get(ts_code)
        rec = {
            "ts_code": ts_code,
            "name": meta.get("name"),
            "fund_type": meta.get("fund_type"),
            "management": meta.get("management"),
            "nav_date": (cur[0] if cur else None),
            "unit_nav": (cur[1] if cur else None),
            "accum_nav": (cur[2] if cur else None),
        }
        for key, nav_map in anchor_navs.items():
            if cur is None:
                rec[key] = None
                continue
            base = nav_map.get(ts_code)
            rec[key] = (
                _nav_chg(cur[1:], base[1:], allow_adj=(ts_code not in rescaled[key]))
                if base else None
            )
        records.append(rec)
    return latest_day.strftime("%Y-%m-%d"), records


# ── 单只基金最近 4 个报告期重仓股（基金全量展开） ──────────────────

# 每个报告期最多展示的重仓股数（季报仅前十大；中/年报全量持仓裁剪到前 20）
_FUND_DETAIL_TOP_N = 20
_FUND_DETAIL_CACHE: dict[str, tuple[float, dict]] = {}
_FUND_DETAIL_CACHE_TTL = 600


class FundPortfolioHolding(BaseModel):
    ratio: Optional[float] = None  # 占基金股票市值比（%）
    mkv: Optional[float] = None    # 持股市值（元）
    rank: Optional[int] = None     # 该报告期内按占比的排名


class FundPortfolioStockItem(BaseModel):
    symbol: str
    name: Optional[str] = None
    industry: Optional[str] = None
    holdings: dict[str, FundPortfolioHolding]  # report_date("YYYY-MM-DD") → 持仓数据


class FundPortfolioDetailResponse(BaseModel):
    ts_code: str
    name: Optional[str] = None
    periods: List[str]  # 最近 4 个报告期（新 → 旧）
    items: List[FundPortfolioStockItem]


@router.get("/portfolio-fund-detail", response_model=FundPortfolioDetailResponse)
def get_fund_portfolio_detail(ts_code: str = Query(..., description="基金代码（份额级）")):
    """单只基金最近 4 个报告期的重仓股变化（A/C 份额合并口径）。"""
    cached = _FUND_DETAIL_CACHE.get(ts_code)
    if cached is not None and time.time() - cached[0] < _FUND_DETAIL_CACHE_TTL:
        return cached[1]

    db = DatabaseManager()
    with db.get_session() as session:
        fund = session.query(PublicFund).filter(PublicFund.ts_code == ts_code).first()
        if fund is None:
            raise HTTPException(status_code=404, detail=f"基金不存在: {ts_code}")

        # A/C 份额合并口径：持仓可能登记在任一份额代码下
        share_codes = [ts_code]
        try:
            import json as _json

            extra = _json.loads(fund.share_codes) if fund.share_codes else []
            if isinstance(extra, list):
                share_codes.extend(str(c).strip() for c in extra if str(c).strip())
        except Exception:
            pass
        share_codes = list(dict.fromkeys(share_codes))

        from sqlalchemy import text

        # 最近 4 个有持仓数据的报告期
        period_rows = session.execute(
            text(
                "SELECT DISTINCT report_date FROM public_fund_portfolio "
                "WHERE fund_ts_code IN :codes ORDER BY report_date DESC LIMIT 4"
            ).bindparams(bindparam("codes", expanding=True)),
            {"codes": share_codes},
        ).all()
        periods = [
            r[0].strftime("%Y-%m-%d") if hasattr(r[0], "strftime") else str(r[0])
            for r in period_rows
        ]
        if not periods:
            return FundPortfolioDetailResponse(
                ts_code=ts_code, name=fund.pre_name or fund.name, periods=[], items=[],
            )

        rows = (
            session.query(PublicFundPortfolio)
            .filter(
                PublicFundPortfolio.fund_ts_code.in_(share_codes),
                PublicFundPortfolio.report_date.in_(
                    [datetime.strptime(p, "%Y-%m-%d").date() for p in periods]
                ),
            )
            .all()
        )

        # 行业映射（symbol 去后缀）
        industry_map: dict[str, str] = {
            str(code).strip(): str(name).strip()
            for code, name in session.query(ThsIndustryMap.stock_code, ThsIndustryMap.industry_name).all()
        }

    # 每个报告期按占比排序裁剪（季报仅前十大，中/年报全量取前 20）
    by_period: dict[str, list] = {p: [] for p in periods}
    for r in rows:
        by_period.setdefault(
            r.report_date.strftime("%Y-%m-%d") if hasattr(r.report_date, "strftime") else str(r.report_date),
            [],
        ).append(r)
    for p in by_period:
        by_period[p].sort(key=lambda r: (r.stk_mkv_ratio or 0), reverse=True)
        by_period[p] = by_period[p][:_FUND_DETAIL_TOP_N]

    # 汇总个股（按最新报告期占比降序，最新期不在场的老重仓股排后）
    items: dict[str, dict] = {}
    for p in periods:
        for rank, r in enumerate(by_period[p], start=1):
            sym = str(r.symbol).strip()
            item = items.setdefault(
                sym,
                {"symbol": sym, "name": get_index_stock_name(sym),
                 "industry": industry_map.get(sym.split(".")[0].strip()),
                 "holdings": {}},
            )
            item["holdings"][p] = FundPortfolioHolding(
                ratio=(float(r.stk_mkv_ratio) if r.stk_mkv_ratio is not None else None),
                mkv=(float(r.mkv) if r.mkv is not None else None),
                rank=rank,
            )

    def _latest_ratio(item: dict) -> float:
        h = item["holdings"].get(periods[0])
        return h.ratio if (h and h.ratio is not None) else -1.0

    ordered = sorted(items.values(), key=_latest_ratio, reverse=True)
    resp = FundPortfolioDetailResponse(
        ts_code=ts_code,
        name=fund.pre_name or fund.name,
        periods=periods,
        items=[FundPortfolioStockItem(**it) for it in ordered],
    )
    _FUND_DETAIL_CACHE.clear()
    _FUND_DETAIL_CACHE[ts_code] = (time.time(), resp)
    return resp


@router.get("/nav-overview", response_model=PublicFundNavResponse)
def get_nav_overview(
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(50, ge=1, le=200, description="每页条数"),
    sort_by: Optional[str] = Query(None, description=f"排序字段: {sorted(_NAV_SORT_FIELDS)}，默认 chg_ytd"),
    sort_order: str = Query("desc", pattern="^(asc|desc)$", description="排序方向"),
):
    """全量基金净值总览（服务端分页 + 服务端排序，含近 1 月/3 月/6 月/1 年/3 年/今年来涨跌幅）。"""
    db = DatabaseManager()
    sort_key = sort_by if sort_by is not None else "chg_ytd"
    if sort_key not in _NAV_SORT_FIELDS:
        raise HTTPException(status_code=400, detail=f"非法排序字段: {sort_key}，可选 {sorted(_NAV_SORT_FIELDS)}")
    reverse = sort_order != "asc"

    # 先取最新净值日期查缓存（未命中才做全量涨跌幅计算，计算耗时数十秒）
    with db.get_session() as session:
        latest_day = session.query(func.max(PublicFundNav.nav_date)).scalar()
    if latest_day is None:
        raise HTTPException(status_code=404, detail="public_fund_nav 表无数据，请先回填净值")
    latest_day_str = latest_day.strftime("%Y-%m-%d") if hasattr(latest_day, "strftime") else str(latest_day)

    cache_key = latest_day_str
    cached = _NAV_CACHE.get(cache_key)
    if cached is not None and time.time() - cached[0] < _NAV_CACHE_TTL:
        records = cached[1]
    else:
        with db.get_session() as session:
            _, records = _nav_records(session)
        _NAV_CACHE.clear()
        _NAV_CACHE[cache_key] = (time.time(), records)

    def _skey(v):
        # 排序时空值始终排最后（升序/降序均如此）
        if v is None:
            return float("-inf") if reverse else float("inf")
        return v

    records.sort(key=lambda r: _skey(r.get(sort_key)), reverse=reverse)

    page_records = records[(page - 1) * page_size: page * page_size]
    items: List[PublicFundNavItem] = []
    for i, rec in enumerate(page_records, 1):
        items.append(PublicFundNavItem(rank=(page - 1) * page_size + i, **rec))

    return PublicFundNavResponse(
        nav_date=latest_day_str,
        total=len(records),
        page=page,
        page_size=page_size,
        sort_by=sort_key,
        sort_order=sort_order,
        items=items,
    )
