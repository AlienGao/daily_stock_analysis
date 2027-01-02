# -*- coding: utf-8 -*-
"""公募基金数据 API 端点。"""

from __future__ import annotations

import logging
import re
import threading
import time
from datetime import date, datetime, timedelta
from functools import lru_cache
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import bindparam, case, func, or_, text

from api.v1.schemas.market import StockIndicatorSignals
from data_provider.base import _is_hk_market
from src.data.stock_index_loader import get_index_stock_name
from src.storage import (
    DatabaseManager,
    IndustryMarginDaily,
    MarginDetail,
    PublicFund,
    PublicFundPortfolio,
    PublicFundNav,
    ThsIndustryMap,
)
from src.services.public_fund_snapshot_service import (
    PUBLIC_FUND_SNAPSHOT_NAV_DEVIATION,
    PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW,
    load_latest_public_fund_snapshot,
)

logger = logging.getLogger(__name__)

router = APIRouter()

# ── 个股名称解析（名称索引优先，未覆盖回退 Tushare stock_basic） ─────
_STOCK_BASIC_NAME_CACHE: dict = {"ts": 0.0, "map": {}}
_STOCK_BASIC_NAME_TTL = 86400  # 秒，股票名称极少变动


def _stock_basic_name_map() -> Dict[str, str]:
    """Tushare stock_basic 全量 ts_code→名称（进程内缓存 24h），失败返回已有缓存。"""
    if _STOCK_BASIC_NAME_CACHE["map"] and time.time() - _STOCK_BASIC_NAME_CACHE["ts"] < _STOCK_BASIC_NAME_TTL:
        return _STOCK_BASIC_NAME_CACHE["map"]
    try:
        from data_provider.tushare_fetcher import TushareFetcher

        df = TushareFetcher.get_instance()._api.stock_basic(fields="ts_code,name")
        m = {
            str(r.ts_code).strip(): str(r.name).strip()
            for r in df.itertuples(index=False)
            if r.name and str(r.name).strip() not in ("nan", "None")
        }
        if m:
            _STOCK_BASIC_NAME_CACHE.update(ts=time.time(), map=m)
            logger.info("stock_basic 名称表已缓存 %d 条", len(m))
        return _STOCK_BASIC_NAME_CACHE["map"]
    except Exception as exc:
        logger.warning("拉取 stock_basic 名称表失败（保留已有缓存）: %s", exc)
        return _STOCK_BASIC_NAME_CACHE["map"]


def _resolve_stock_name(symbol: str) -> Optional[str]:
    """名称解析：前端股票名称索引优先，未覆盖（如新上市股）回退 stock_basic。

    stock_basic 的 ts_code 带交易所后缀（如 920298.BJ），裸代码需尝试后缀匹配。
    """
    code = str(symbol or "").strip()
    if not code:
        return None
    try:
        name = get_index_stock_name(code)
    except Exception:
        name = None
    if name:
        return name
    basic = _stock_basic_name_map()
    name = basic.get(code)
    if name:
        return name
    if "." not in code:
        for suffix in (".BJ", ".SH", ".SZ"):
            name = basic.get(code + suffix)
            if name:
                return name
    return None


@lru_cache(maxsize=30000)
def _pinyin_keys(name: str) -> tuple[str, str]:
    """中文名 → (首字母串, 全拼串)，如 '中际旭创' → ('zjxc', 'zhongjixuchuang')。"""
    try:
        from pypinyin import lazy_pinyin

        parts = [p for p in lazy_pinyin(name) if p]
        full = "".join(parts).lower()
        initials = "".join(p[0] for p in parts).lower()
        return initials, full
    except Exception:
        return "", ""


def _kw_match_pinyin(kw: str, name: Optional[str]) -> bool:
    """关键词匹配中文名：原文包含 或 首字母串/全拼串包含（kw 需已转小写）。"""
    if not kw or not name:
        return False
    if kw in name.lower():
        return True
    ini, full = _pinyin_keys(name)
    return (bool(ini) and kw in ini) or (bool(full) and kw in full)

# 行业聚合结果缓存：key=(report_date, top_stocks, universe) → (时间戳, response)
_INDUSTRY_CACHE: dict = {}
_INDUSTRY_CACHE_TTL = 600  # 秒


class PublicFundPortfolioTopItem(BaseModel):
    rank: int
    symbol: str
    name: Optional[str] = None
    industry: Optional[str] = None  # 同花顺行业分类（未映射为 None）
    sw_l1: Optional[str] = None  # 申万一级行业（sw_index_member + sw_index_basic）
    sw_l2: Optional[str] = None  # 申万二级行业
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
    rzye: Optional[float] = None  # 融资余额（元，最新交易日）
    rzye_change_pct: Optional[float] = None  # 较上一交易日涨跌（%）
    kdj_score: Optional[int] = None  # 个股技术评分（80% KDJ机会分 + 20% 趋势确认 - 10% 过热）
    kdj_rating: Optional[str] = None  # 操作评级（积极参与/逢低布局/观望/谨慎防御）
    trend_score: Optional[int] = None  # 趋势确认分 0-100
    opportunity_score: Optional[int] = None  # KDJ 机会分 0-100
    overheat_score: Optional[int] = None  # 过热风险分 0-100
    indicator_signals: Optional[StockIndicatorSignals] = None  # 5 指标信号（MACD/OBV/KDJ/RSI/MA）
    board_corr: Optional[float] = None  # 与所处板块指数近 120 日日收益相关系数
    board_index: Optional[str] = None  # 对应板块指数名称（如 创业板指 / 科创50）
    risk_level: Optional[str] = None  # 风险级别 high/mid/low（无标签为 None）
    risk_score: Optional[float] = None  # 风险分（公告标题关键词加权 + 时间衰减）
    risk_tags: Optional[str] = None  # 命中标签（逗号分隔，如 investigation,delisting）
    risk_last_event_date: Optional[str] = None  # 最近风险事件公告日
    risk_last_event_title: Optional[str] = None  # 最近风险事件公告标题
    report_date: str


class PublicFundPortfolioTopResponse(BaseModel):
    report_date: str
    prev_report_date: Optional[str] = None  # 环比对比的上期报告期
    margin_date: Optional[str] = None  # 融资余额数据日（最新交易日）
    stock_score_date: Optional[str] = None  # 个股技术评分日（含盘中临时评分）
    stock_score_intraday: bool = False  # 评分是否为盘中实时行情临时计算
    stock_score_as_of: Optional[str] = None  # 盘中临时评分的实时行情快照时间
    total_rows: int  # 报告期 A 股持仓明细总行数（不含港股）
    total_symbols: int  # 报告期 A 股个股总数（分页 total，不含港股）
    page: int = 1
    page_size: int = 100
    sort_by: Optional[str] = None  # 当前排序字段
    sort_order: str = "desc"
    keyword: Optional[str] = None  # 模糊搜索关键词（匹配代码/名称/行业）
    items: List[PublicFundPortfolioTopItem]


class RiskAnnouncementItem(BaseModel):
    ann_date: str  # 公告日期 YYYY-MM-DD
    title: str
    tags: List[str]  # 命中的风险标签
    url: Optional[str] = None
    source: Optional[str] = None


class RiskAnnouncementResponse(BaseModel):
    code: str
    name: Optional[str] = None
    total: int  # 命中公告总数（过滤后）
    items: List[RiskAnnouncementItem]


def _parse_period(period: str) -> date:
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(period, fmt).date()
        except ValueError:
            continue
    raise HTTPException(status_code=400, detail=f"非法报告期格式: {period}")


# 个股融资余额（margin_detail 最新两个交易日）缓存：key=最新交易日 str → (时间戳, 最新map, 上期map)
_MARGIN_TOP_CACHE: dict = {}
_MARGIN_TOP_CACHE_TTL = 600  # 秒


def _latest_margin_maps(session) -> tuple[str | None, dict[str, float], dict[str, float]]:
    """个股融资余额：返回 (最新交易日 YYYYMMDD, code→最新rzye, code→上一交易日rzye)，单位元。

    数据来自 margin_detail（盘后定时任务逐日 upsert，(code, trade_date) 唯一，
    code 为 6 位裸代码）。两日合计约 9k 行，按 trade_date 索引查询毫秒级。
    """
    latest = session.query(func.max(MarginDetail.trade_date)).scalar()
    if latest is None:
        return None, {}, {}
    # 交易日打开时自动补数：库内落后则增量回填 margin_detail 并重取最新
    try:
        _maybe_auto_backfill_margin_detail(str(latest))
    except Exception as exc:
        logger.warning("个股两融自动补数异常（不影响本次返回）: %s", exc)
    latest = session.query(func.max(MarginDetail.trade_date)).scalar()
    if latest is None:
        return None, {}, {}
    cached = _MARGIN_TOP_CACHE.get(str(latest))
    if cached is not None and time.time() - cached[0] < _MARGIN_TOP_CACHE_TTL:
        return str(latest), cached[1], cached[2]

    prev = (
        session.query(func.max(MarginDetail.trade_date))
        .filter(MarginDetail.trade_date < latest)
        .scalar()
    )
    dates = [d for d in (latest, prev) if d]
    rows = (
        session.query(MarginDetail.code, MarginDetail.trade_date, MarginDetail.rzye)
        .filter(MarginDetail.trade_date.in_(dates))
        .all()
    )
    cur_map: dict[str, float] = {}
    prev_map: dict[str, float] = {}
    for code, td, rzye in rows:
        if rzye is None:
            continue
        bucket = cur_map if td == latest else prev_map
        bucket[str(code).strip()] = float(rzye)

    _MARGIN_TOP_CACHE.clear()
    _MARGIN_TOP_CACHE[str(latest)] = (time.time(), cur_map, prev_map)
    return str(latest), cur_map, prev_map


_TOP_CACHE: dict = {}  # key: 报告期 ISO str → (时间戳, meta dict)
_TOP_CACHE_TTL = 600  # 秒
_SW_MAP_CACHE: dict = {}  # 个股裸代码 → (申万一级, 申万二级)


def _sw_industry_map(db) -> dict[str, tuple[str, str]]:
    """个股裸代码 → (申万一级名称, 申万二级名称)，来自 sw_index_member + sw_index_basic。"""
    cached = _SW_MAP_CACHE.get("map")
    if cached is not None and time.time() - cached[0] < _TOP_CACHE_TTL:
        return cached[1]
    from src.storage import SwIndexBasic, SwIndexMember

    mapping: dict[str, tuple[str, str]] = {}
    try:
        with db.get_session() as session:
            rows = session.query(
                SwIndexMember.ts_code, SwIndexBasic.parent_name, SwIndexBasic.name
            ).join(SwIndexBasic, SwIndexMember.l2_code == SwIndexBasic.ts_code).all()
        for code, l1_name, l2_name in rows:
            bare = str(code or "").split(".")[0].strip()
            if bare:
                mapping[bare] = (l1_name or "", l2_name or "")
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to load SW industry member map: %s", exc)
    _SW_MAP_CACHE["map"] = (time.time(), mapping)
    return mapping


def _latest_stock_kdj_snapshot(
    include_intraday: bool = False,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """个股最新技术评分/评级/分项，以及评分日/盘中快照信息。

    每次请求现取（底层按 stock_kdj_daily 最新日期缓存，跨日自动失效），
    不写入标的 meta 缓存，避免评分更新后列表仍显示旧值。
    include_intraday=true 时优先使用当日实时行情的盘中临时评分；
    无临时的标的保留代码但清空评分字段，避免全市场股票池缩水。
    """
    meta: dict[str, Any] = {"date": None, "intraday": False, "as_of": None}
    try:
        from api.v1.endpoints.market import get_stock_kdj_scores_latest
        kdj_resp = get_stock_kdj_scores_latest(include_intraday=include_intraday)
        score_map = {
            item.code: {
                "score": item.score,
                "rating": item.rating,
                "trend_score": item.trend_score,
                "opportunity_score": item.opportunity_score,
                "overheat_score": item.overheat_score,
            }
            for item in kdj_resp.items
            if not str(item.code).upper().startswith("HK")
        }
        meta = {
            "date": kdj_resp.latest_date,
            "intraday": bool(kdj_resp.is_intraday),
            "as_of": kdj_resp.as_of,
        }
        return score_map, meta
    except Exception as exc:  # noqa: BLE001
        logger.warning("个股技术评分读取失败（不影响持仓列表）: %s", exc)
        return {}, meta


def _is_hk_stock_symbol(symbol: Any) -> bool:
    """是否为港股代码：兼容 .HK 后缀、HK 前缀及 4-5 位裸码。"""
    return _is_hk_market(str(symbol or "").strip())


def _exclude_hk_holdings_clause():
    """持仓表 SQL 过滤：排除港股（公募持仓 symbol 为带交易所后缀的 ts_code）。"""
    upper_symbol = func.upper(PublicFundPortfolio.symbol)
    return ~or_(upper_symbol.like("HK%"), upper_symbol.like("%.HK"))


# ── 个股风险标签（stock_risk_tag 落库表，10 分钟缓存） ──────────────────────
_RISK_TAG_CACHE: dict = {}
_RISK_TAG_TTL = 600  # 秒


def _risk_tag_map() -> dict[str, dict]:
    """code → {level, score, tags, last_event_date, last_event_title}。"""
    import time as _time

    cached = _RISK_TAG_CACHE.get("map")
    if cached is not None and _time.time() - cached[0] < _RISK_TAG_TTL:
        return cached[1]
    out: dict[str, dict] = {}
    try:
        from src.risk_tags import RISK_TAG_RULES
        label_of = {r.tag: r.label for r in RISK_TAG_RULES}
        from src.storage import DatabaseManager, StockRiskTag
        with DatabaseManager().get_session() as session:
            for obj in session.query(StockRiskTag).all():
                out[obj.code] = {
                    "level": obj.level,
                    "score": float(obj.score),
                    "tags": obj.tags_json or "",
                    "tag_labels": [label_of.get(t, t) for t in (obj.tags_json or "").split(",") if t],
                    "event_cnt": int(obj.event_cnt or 0),
                    "last_event_date": obj.last_event_date,
                    "last_event_title": obj.last_event_title,
                }
    except Exception as exc:  # noqa: BLE001
        logger.warning("风险标签读取失败（不影响列表）: %s", exc)
    _RISK_TAG_CACHE.clear()
    _RISK_TAG_CACHE["map"] = (_time.time(), out)
    return out


# ── 个股与所处板块指数涨跌相关性（近 120 个交易日日收益 Pearson 相关） ─────
_BOARD_CORR_WIN = 120
_BOARD_CAL_DAYS = _BOARD_CORR_WIN + 10
_BOARD_INDEX_MAP = {
    "60": ("000001.SH", "上证指数"),
    "00": ("399001.SZ", "深证成指"),
    "30": ("399006.SZ", "创业板指"),
    "68": ("000688.SH", "科创50"),
}
_BOARD_CORR_CACHE: dict = {}  # key: 最新交易日 ISO str → (时间戳, {6位code: (corr, 指数名)})
_BOARD_CORR_TTL = 1800  # 秒
_BOARD_CORR_LOCK = threading.Lock()


def _board_correlation_map() -> dict[str, tuple[float, str]]:
    """全市场个股与其所属板块指数的日收益相关系数：code → (corr, 指数名)。

    口径：近 120 个交易日、后复权收盘价（close × adj_factor）日收益，
    与所属板块指数同期日收益求 Pearson 相关；交易日历以上证指数为准，
    剔除 stock_daily 中非交易日回填残留。北交所无北证50指数行情，不给值。
    按最新指数交易日缓存 30 分钟（首次全量约 2-3 秒）。
    """
    db = DatabaseManager()
    with db.get_session() as s:
        latest = s.connection().execute(text("SELECT MAX(trade_date) FROM index_daily")).scalar()
        s.commit()
    latest_str = str(latest or "")
    cached = _BOARD_CORR_CACHE.get(latest_str)
    if cached is not None and time.time() - cached[0] < _BOARD_CORR_TTL:
        return cached[1]
    with _BOARD_CORR_LOCK:
        cached = _BOARD_CORR_CACHE.get(latest_str)
        if cached is not None and time.time() - cached[0] < _BOARD_CORR_TTL:
            return cached[1]
        try:
            import pandas as pd

            codes = ",".join(f"'{c}'" for c, _ in _BOARD_INDEX_MAP.values())
            with db.get_session() as s:
                c = s.connection()
                idx_all = pd.read_sql(
                    text(f"SELECT trade_date, ts_code, close FROM index_daily "
                         f"WHERE ts_code IN ({codes}) ORDER BY trade_date DESC LIMIT :n"),
                    c, params={"n": _BOARD_CAL_DAYS * len(_BOARD_INDEX_MAP) + 50},
                )
                sh_days = sorted({
                    f"{str(x)[:4]}-{str(x)[4:6]}-{str(x)[6:8]}"
                    for x in idx_all.loc[idx_all["ts_code"] == "000001.SH", "trade_date"]
                })[-_BOARD_CAL_DAYS:]
                d0, d1 = sh_days[0], sh_days[-1]
                sdf = pd.read_sql(
                    text("SELECT code, date, close FROM stock_daily "
                         "WHERE date >= :d0 AND date <= :d1 "
                         "AND code NOT LIKE 'HK%' AND code NOT LIKE '%.HK' ORDER BY code, date"),
                    c, params={"d0": d0, "d1": d1}, parse_dates=["date"],
                )
                adj = pd.read_sql(
                    text("SELECT code, trade_date, adj_factor FROM stock_adj_factor "
                         "WHERE trade_date >= :d0"),
                    c, params={"d0": d0},
                )
                s.commit()

            sdf["date"] = sdf["date"].dt.strftime("%Y-%m-%d")
            sdf = sdf[sdf["date"].isin(sh_days)]
            adj["date"] = adj["trade_date"].astype(str).str.slice(0, 10)
            sdf = sdf.merge(adj[["code", "date", "adj_factor"]], on=["code", "date"], how="left")
            sdf["adj_factor"] = sdf["adj_factor"].fillna(1.0)
            sdf["close_adj"] = sdf["close"].astype(float) * sdf["adj_factor"].astype(float)

            idx_all["date"] = (
                idx_all["trade_date"].astype(str).str.slice(0, 4) + "-"
                + idx_all["trade_date"].astype(str).str.slice(4, 6) + "-"
                + idx_all["trade_date"].astype(str).str.slice(6, 8)
            )
            idx_all = idx_all[idx_all["date"].isin(sh_days)]
            idx_ret = {}
            for ts, g in idx_all.groupby("ts_code"):
                ser = g.set_index("date")["close"].astype(float).sort_index().pct_change()
                idx_ret[ts] = ser.iloc[-_BOARD_CORR_WIN:]

            result: dict[str, tuple[float, str]] = {}
            for pre, (ts, idx_name) in _BOARD_INDEX_MAP.items():
                sub = sdf[sdf["code"].str.startswith(pre)]
                if sub.empty or ts not in idx_ret:
                    continue
                m = sub.pivot(index="date", columns="code", values="close_adj").sort_index()
                m = m.pct_change().iloc[-_BOARD_CORR_WIN:]
                corr = m.corrwith(idx_ret[ts].reindex(m.index), axis=0)
                for code, val in corr.items():
                    if pd.notna(val):
                        result[str(code)] = (round(float(val), 3), idx_name)
            _BOARD_CORR_CACHE.clear()
            _BOARD_CORR_CACHE[latest_str] = (time.time(), result)
            return result
        except Exception as exc:  # noqa: BLE001
            logger.warning("个股板块相关性计算失败（不影响持仓列表）: %s", exc)
            return {}


def _build_portfolio_top_meta(db: DatabaseManager, report_day: date) -> dict:
    """聚合指定报告期的全量 A 股持仓 records（重查询，约 2-3 秒，按报告期缓存）。

    排序/搜索/分页在缓存列表上进行，翻页与搜索不再重复聚合上百万行持仓。
    港股不进入展示列表；持仓占比分母仍使用全部公募持仓（含港股）。
    """
    # 源数据存在异常 ratio（>100% 甚至百万级），聚合时只取有效区间
    valid_ratio = case(
        (
            func.coalesce(PublicFundPortfolio.stk_mkv_ratio, 0).between(0, 100),
            PublicFundPortfolio.stk_mkv_ratio,
        ),
        else_=None,
    )
    with db.get_session() as session:
        # 全量个股聚合（~3.5k 行；环比排序需与上期对比后排序，故不在此分页）
        all_rows = (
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
        # 列表只展示 A 股；持仓占比的分母继续沿用全部公募持仓（含港股）
        rows = [r for r in all_rows if not _is_hk_stock_symbol(r.symbol)]

        total_rows = (
            session.query(func.count())
            .select_from(PublicFundPortfolio)
            .filter(PublicFundPortfolio.report_date == report_day, _exclude_hk_holdings_clause())
            .scalar() or 0
        )
        total_symbols = (
            session.query(func.count(func.distinct(PublicFundPortfolio.symbol)))
            .filter(PublicFundPortfolio.report_date == report_day, _exclude_hk_holdings_clause())
            .scalar() or 0
        )

        # 环比：取表中上一位报告期，聚合上期个股市值/基金数
        prev_day = (
            session.query(func.max(PublicFundPortfolio.report_date))
            .filter(PublicFundPortfolio.report_date < report_day)
            .scalar()
        )
        prev_agg: dict[str, dict] = {}
        prev_total_mkv_all = 0.0
        if prev_day is not None:
            prev_rows_all = (
                session.query(
                    PublicFundPortfolio.symbol,
                    func.sum(PublicFundPortfolio.mkv).label("total_mkv"),
                    func.count(func.distinct(PublicFundPortfolio.fund_ts_code)).label("fund_count"),
                )
                .filter(PublicFundPortfolio.report_date == prev_day)
                .group_by(PublicFundPortfolio.symbol)
                .all()
            )
            prev_total_mkv_all = sum(float(r.total_mkv or 0) for r in prev_rows_all)
            prev_agg = {
                str(r.symbol or "").strip(): {
                    "mkv": float(r.total_mkv or 0),
                    "fund_count": int(r.fund_count or 0),
                }
                for r in prev_rows_all
                if not _is_hk_stock_symbol(r.symbol)
            }

        industry_map: dict[str, str] = {
            str(code).strip(): str(name).strip()
            for code, name in session.query(ThsIndustryMap.stock_code, ThsIndustryMap.industry_name).all()
        }

        margin_date, cur_margin, prev_margin = _latest_margin_maps(session)

    report_date_str = report_day.strftime("%Y-%m-%d") if hasattr(report_day, "strftime") else str(report_day)
    prev_date_str = None
    if prev_day is not None and hasattr(prev_day, "strftime"):
        prev_date_str = prev_day.strftime("%Y-%m-%d")

    # 全量记录 + 环比 → 服务端排序 → 切页
    total_mkv_all = sum(float(r.total_mkv or 0) for r in all_rows)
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
        name = _resolve_stock_name(symbol)
        bare_code = symbol.split(".")[0].strip()
        rzye_val = cur_margin.get(bare_code)
        prev_rzye_val = prev_margin.get(bare_code)
        records.append({
            "symbol": symbol,
            "name": name,
            "industry": industry_map.get(bare_code),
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
            "rzye": rzye_val,
            "rzye_change_pct": (
                round((rzye_val / prev_rzye_val - 1) * 100, 2)
                if rzye_val is not None and prev_rzye_val is not None and prev_rzye_val > 0
                else None
            ),
            "kdj_score": None,
            "kdj_rating": None,
        })

    return {
        "report_date": report_date_str,
        "prev_date": prev_date_str,
        "margin_date": margin_date,
        "total_rows": total_rows,
        "total_symbols": total_symbols,
        "records": records,
    }


@router.get("/portfolio-top", response_model=PublicFundPortfolioTopResponse)
def get_portfolio_top(
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(50, ge=1, le=200, description="每页条数"),
    period: Optional[str] = Query(None, description="报告期 YYYY-MM-DD / YYYYMMDD，默认取最新"),
    sort_by: Optional[str] = Query(None, description="排序字段: total_mkv/mkv_change_pct/fund_count/fund_count_change，默认 total_mkv"),
    sort_order: str = Query("desc", pattern="^(asc|desc)$", description="排序方向"),
    keyword: Optional[str] = Query(None, max_length=40, description="模糊搜索：代码/名称/行业（不区分大小写，包含匹配）"),
    universe: str = Query("holdings", pattern="^(holdings|all)$", description="holdings=基金持仓视角；all=全市场视角（全量 A 股，含非持仓股）"),
    risk_level: Optional[str] = Query(None, pattern="^(high|mid|low)$", description="风险等级筛选：high=高危 / mid=中危 / low=提示，缺省不过滤"),
):
    """全量 A 股持仓（服务端分页 + 服务端排序，含环比）；港股不在该列表展示。

    universe=all 时扩展为全量 A 股，并继续排除 KDJ 数据中的港股代码。
    """
    _SORT_FIELDS = {
        "total_mkv",
        "mkv_change_pct",
        "fund_count",
        "fund_count_change",
        "share_change_pp",
        "rzye",
        "rzye_change_pct",
        "kdj_score",
        "board_corr",
        "risk_score",
    }
    if sort_by is not None and sort_by not in _SORT_FIELDS:
        raise HTTPException(status_code=400, detail=f"非法排序字段: {sort_by}，可选 {sorted(_SORT_FIELDS)}")
    sort_key = sort_by if sort_by is not None else "total_mkv"
    reverse = sort_order != "asc"

    db = DatabaseManager()
    with db.get_session() as session:
        report_day = (
            _parse_period(period)
            if period
            else session.query(func.max(PublicFundPortfolio.report_date)).scalar()
        )
    if report_day is None:
        raise HTTPException(status_code=404, detail="public_fund_portfolio 表无数据")
    report_date_str = report_day.strftime("%Y-%m-%d") if hasattr(report_day, "strftime") else str(report_day)

    cached_top = _TOP_CACHE.get(report_date_str)
    if cached_top is not None and time.time() - cached_top[0] < _TOP_CACHE_TTL:
        meta = cached_top[1]
    else:
        meta = _build_portfolio_top_meta(db, report_day)
        _TOP_CACHE.clear()
        _TOP_CACHE[report_date_str] = (time.time(), meta)

    prev_date_str = meta["prev_date"]
    margin_date = meta["margin_date"]
    total_rows = meta["total_rows"]
    total_symbols = meta["total_symbols"]
    # 现取最新技术评分/评级并拷贝记录（排序/过滤不污染 meta 缓存）
    kdj_map, stock_score_meta = _latest_stock_kdj_snapshot(include_intraday=True)
    corr_map = _board_correlation_map()
    risk_map = _risk_tag_map()
    sw_map = _sw_industry_map(db)
    records = []
    seen_codes = set()
    for rec in meta["records"]:
        bare_code = str(rec.get("symbol") or "").split(".")[0].strip()
        seen_codes.add(bare_code)
        kdj = kdj_map.get(bare_code)
        corr = corr_map.get(bare_code)
        risk = risk_map.get(bare_code)
        sw_l1, sw_l2 = sw_map.get(bare_code, ("", ""))
        records.append({
            **rec,
            "sw_l1": sw_l1 or None,
            "sw_l2": sw_l2 or None,
            "kdj_score": kdj["score"] if kdj else None,
            "kdj_rating": kdj["rating"] if kdj else None,
            "trend_score": kdj["trend_score"] if kdj else None,
            "opportunity_score": kdj["opportunity_score"] if kdj else None,
            "overheat_score": kdj["overheat_score"] if kdj else None,
            "board_corr": corr[0] if corr else None,
            "board_index": corr[1] if corr else None,
            "risk_level": risk["level"] if risk else None,
            "risk_score": risk["score"] if risk else None,
            "risk_tags": risk["tags"] if risk else None,
            "risk_last_event_date": risk["last_event_date"] if risk else None,
            "risk_last_event_title": risk["last_event_title"] if risk else None,
        })

    # 全市场视角：补齐技术评分覆盖但不在基金持仓中的个股（持仓字段置空）
    if universe == "all":
        industry_map_all: dict[str, str] = {}
        with db.get_session() as session:
            from src.storage import ThsIndustryMap
            industry_map_all = {
                str(c).strip(): str(n).strip()
                for c, n in session.query(ThsIndustryMap.stock_code, ThsIndustryMap.industry_name).all()
            }
        extra = 0
        for bare_code, kdj in kdj_map.items():
            if _is_hk_stock_symbol(bare_code):
                continue
            if bare_code in seen_codes:
                continue
            risk = risk_map.get(bare_code)
            sw_l1, sw_l2 = sw_map.get(bare_code, ("", ""))
            records.append({
                "symbol": bare_code,
                "name": _resolve_stock_name(bare_code),
                "industry": industry_map_all.get(bare_code),
                "sw_l1": sw_l1 or None,
                "sw_l2": sw_l2 or None,
                "fund_count": 0,
                "total_mkv": 0.0,
                "avg_stk_mkv_ratio": None,
                "share_pct": None,
                "prev_share_pct": None,
                "share_change_pp": None,
                "prev_fund_count": None,
                "prev_mkv": None,
                "mkv_change_pct": None,
                "fund_count_change": None,
                "rzye": None,
                "rzye_change_pct": None,
                "kdj_score": kdj["score"],
                "kdj_rating": kdj["rating"],
                "trend_score": kdj["trend_score"],
                "opportunity_score": kdj["opportunity_score"],
                "overheat_score": kdj["overheat_score"],
                "board_corr": None,
                "board_index": None,
                "risk_level": risk["level"] if risk else None,
                "risk_score": risk["score"] if risk else None,
                "risk_tags": risk["tags"] if risk else None,
                "risk_last_event_date": risk["last_event_date"] if risk else None,
                "risk_last_event_title": risk["last_event_title"] if risk else None,
            })
            extra += 1
        total_rows = len(records)
        total_symbols = len(records)

    def _skey(v):
        # 排序时空值始终排最后（升序/降序均如此）
        if v is None:
            return float("-inf") if reverse else float("inf")
        return v

    # 关键词模糊过滤（代码/名称/行业，不区分大小写；中文名支持拼音首字母与全拼）
    kw = (keyword or "").strip().lower()
    matched_symbols = len(records)
    if kw:
        records = [
            r for r in records
            if kw in r["symbol"].lower()
            or _kw_match_pinyin(kw, r.get("name"))
            or _kw_match_pinyin(kw, r.get("industry"))
            or _kw_match_pinyin(kw, r.get("sw_l1"))
            or _kw_match_pinyin(kw, r.get("sw_l2"))
        ]
        matched_symbols = len(records)

    # 风险等级筛选（high/mid/low，基于公告风险标签；与关键词过滤可叠加）
    if risk_level:
        records = [r for r in records if r.get("risk_level") == risk_level]
        matched_symbols = len(records)

    records.sort(key=lambda r: _skey(r[sort_key]), reverse=reverse)

    items: List[PublicFundPortfolioTopItem] = []
    page_records = records[(page - 1) * page_size: page * page_size]
    indicator_map: dict[str, StockIndicatorSignals] = {}
    if page_records:
        try:
            from api.v1.endpoints.market import load_stock_indicator_signals_batch

            indicator_map = load_stock_indicator_signals_batch(
                db,
                [str(r.get("symbol") or "").split(".")[0].strip() for r in page_records],
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("Failed to compute stock indicator signals for portfolio list: %s", exc)
    for i, rec in enumerate(page_records, 1):
        bare_code = str(rec.get("symbol") or "").split(".")[0].strip()
        items.append(PublicFundPortfolioTopItem(
            rank=(page - 1) * page_size + i,
            report_date=report_date_str,
            indicator_signals=indicator_map.get(bare_code),
            **rec,
        ))

    return PublicFundPortfolioTopResponse(
        report_date=report_date_str,
        prev_report_date=prev_date_str,
        margin_date=margin_date,
        stock_score_date=stock_score_meta["date"],
        stock_score_intraday=bool(stock_score_meta["intraday"]),
        stock_score_as_of=stock_score_meta["as_of"],
        total_rows=total_rows,
        # 搜索/风险筛选时以匹配数作为分页 total，避免翻页总页数与实际不符
        total_symbols=matched_symbols if (kw or risk_level) else total_symbols,
        page=page,
        page_size=page_size,
        sort_by=sort_key,
        sort_order=sort_order,
        keyword=kw or None,
        items=items,
    )


@router.get("/risk-announcements", response_model=RiskAnnouncementResponse, summary="个股风险公告（标题命中风险关键词）")
def get_risk_announcements(
    code: str = Query(..., min_length=5, max_length=10, description="股票代码（6 位裸码或带后缀）"),
    limit: int = Query(200, ge=1, le=500, description="返回条数上限"),
):
    """返回该股标题命中风险关键词的公告（负向语境已过滤），按日期倒序。"""
    from src.risk_tags import match_events
    from src.storage import DatabaseManager
    from sqlalchemy import text as _text

    bare = code.split(".")[0].strip()
    db = DatabaseManager()
    with db.get_session() as session:
        rows = session.execute(_text(
            "SELECT ann_date, title, url, source, name FROM stock_announcement "
            "WHERE code = :c ORDER BY ann_date DESC LIMIT 3000"),
            {"c": bare},
        ).fetchall()
    items: List[RiskAnnouncementItem] = []
    # 名称以当前简称为准（公司改名后，历史公告的 name 仍是旧简称）；
    # 解析不到时退回最新一条公告的 name，避免循环覆盖成最早一条的旧名。
    name = _resolve_stock_name(bare)
    for ann_date, title, url, source, nm in rows:
        if not name and nm:
            name = str(nm)
        tags = match_events(str(title or ""), str(ann_date)[:10])
        if not tags:
            continue
        items.append(RiskAnnouncementItem(
            ann_date=str(ann_date)[:10],
            title=str(title),
            tags=tags,
            url=url,
            source=source,
        ))
        if len(items) >= limit:
            break
    return RiskAnnouncementResponse(code=bare, name=name, total=len(items), items=items)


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
    stock_count: int  # 当前报告期基金持仓个股数；universe=all 的展开列表可包含更多行业成分股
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
    top_stocks: int = Query(0, ge=0, le=9999, description="每个行业返回的个股条数，0=返回当前视角的全部个股"),
    period: Optional[str] = Query(None, description="报告期 YYYY-MM-DD / YYYYMMDD，默认取最新"),
    universe: str = Query(
        "holdings",
        pattern="^(holdings|all)$",
        description="holdings=基金持仓视角；all=全市场视角（各行业展开包含全部已映射个股）",
    ),
):
    """按同花顺行业分类汇总公募持仓：行业仓位占比 + 每行业个股（含环比）。

    universe=all 时各行业展开个股补齐为同花顺行业全部映射个股，未持仓个股的持仓字段为 0/空；
    行业仓位、持仓市值、持仓个股数及环比仍按基金持仓口径。
    """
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
        cache_key = (report_day, top_stocks, universe)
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

        industry_map: dict[str, str] = {}
        industry_members: dict[str, list[str]] = {}
        for stock_code, industry_name in session.query(
            ThsIndustryMap.stock_code, ThsIndustryMap.industry_name
        ).all():
            code = str(stock_code).strip()
            ind = str(industry_name).strip()
            if not code or not ind:
                continue
            industry_map[code] = ind
            if universe == "all":
                industry_members.setdefault(ind, []).append(code)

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

    holding_stock_counts = {ind: len(bucket["stocks"]) for ind, bucket in industry_agg.items()}
    if universe == "all":
        # 全市场视角：补齐每个行业所有同花顺已映射个股；未持仓个股持仓字段为 0/空
        for ind, codes in industry_members.items():
            bucket = industry_agg.setdefault(ind, {"mkv": 0.0, "stocks": []})
            seen_codes = {
                str(symbol).split(".")[0].strip()
                for symbol, _ in bucket["stocks"]
            }
            for code in sorted(codes):
                if code in seen_codes:
                    continue
                bucket["stocks"].append((code, {"mkv": 0.0, "fund_count": 0, "avg_ratio": None}))
                seen_codes.add(code)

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
            name = _resolve_stock_name(symbol)
            prev = prev_stock_agg.get(symbol)
            prev_ind_share = (
                round(prev["mkv"] / prev_ind_mkv * 100, 2)
                if prev is not None and prev_ind_mkv is not None and prev_ind_mkv > 0
                else None
            )
            cur_ind_share = round(agg["mkv"] / ind_mkv * 100, 2) if ind_mkv > 0 else 0.0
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
            stock_count=holding_stock_counts.get(ind, 0),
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


# ── 行业两融余额网格（margin_detail → 行业聚合，近 N 自然日） ──────

class PublicFundIndustryMarginResponse(BaseModel):
    latest_date: str  # 最新交易日
    dates: List[str]  # 窗口内交易日（升序）
    base_date: Optional[str] = None  # 窗口前一交易日（values 内含其数据，用于首列涨跌）
    industries: List[str]  # 行业列表（按最新余额降序）
    values: Dict[str, Dict[str, float]]  # 行业 → 日期 → 融资余额（亿元）
    changes: Dict[str, Dict[str, Optional[float]]]  # 行业 → 日期 → 较上一交易日涨跌（%），None=无上期


_MARGIN_CACHE: dict = {}
_MARGIN_CACHE_TTL = 600  # 秒

# ── ETF 两融余额网格（margin_detail 中 ETF 部分，按品种分组） ──────

_ETF_CODE_PREFIXES = ("51", "56", "58", "15")  # 沪 51/56/58 + 深 15

_ETF_GROUP_PATTERNS: list[tuple[str, "re.Pattern[str]"]] = [
    ("债券", re.compile(r"债|存单|短融")),
    ("货币", re.compile(r"货币|现金|货ETF")),
    ("商品", re.compile(r"黄金(?!产业|股票)|白银|豆粕|原油|能源化工|饲料|生猪|期货")),
    ("跨境", re.compile(r"纳斯达克|标普|纳指|道琼斯|美国|日经|德国|法国|沙特|亚太|东南亚|港股|香港|恒生|中概|H股|沪港深|全球|海外|新兴市场|中东|亚洲")),
    ("宽基", re.compile(r"沪深300|中证500|中证800|中证1000|中证2000|中证A500|中证A50|中证A100|中证100|上证50|上证180|上证指数|科创板50|科创50|科创100|科创综指|创业板|深证100|深证成指|北证50|双创|基本面50|中证全指指数")),
]
_ETF_GROUPS = ["宽基", "行业主题", "跨境", "商品", "债券", "货币"]

# 指数标签提取（按序首个命中；用于「按指数合并」聚合同一标的的多家公司产品）
# 顺序敏感：长/特异指数在前（创业板50 先于创业板、中证1000 先于中证100）
_ETF_INDEX_PATTERNS: list[tuple[str, "re.Pattern[str]"]] = [
    # 跨境
    ("恒生科技", re.compile(r"恒生科技")),
    ("恒生互联网", re.compile(r"恒生互联网")),
    ("恒生医疗", re.compile(r"恒生医疗")),
    ("恒生红利", re.compile(r"恒生红利")),
    ("恒生", re.compile(r"恒生|恒指")),
    ("纳斯达克100", re.compile(r"纳斯达克|纳指")),
    ("标普消费", re.compile(r"标普消费")),
    ("标普500", re.compile(r"标普")),
    ("中概互联", re.compile(r"中概|中国互联网")),
    ("H股", re.compile(r"H股|国企指数")),
    ("沪港深", re.compile(r"沪港深")),
    ("日经225", re.compile(r"日经")),
    ("德国DAX", re.compile(r"德国")),
    ("法国CAC40", re.compile(r"法国")),
    ("沙特", re.compile(r"沙特")),
    ("亚太精选", re.compile(r"亚太")),
    # 商品
    ("黄金产业", re.compile(r"黄金产业|黄金股票")),
    ("黄金", re.compile(r"黄金")),
    ("白银", re.compile(r"白银")),
    ("豆粕", re.compile(r"豆粕")),
    ("原油", re.compile(r"原油")),
    ("能源化工", re.compile(r"能源化工")),
    ("饲料", re.compile(r"饲料")),
    ("生猪", re.compile(r"生猪")),
    # 债券
    ("短融", re.compile(r"短融")),
    ("可转债", re.compile(r"可转债|转债")),
    ("政金债", re.compile(r"政金债|政策性金融债")),
    ("30年国债", re.compile(r"30年国债|三十年国债")),
    ("国债", re.compile(r"国债")),
    # 宽基
    ("沪深300", re.compile(r"沪深300")),
    ("中证2000", re.compile(r"中证2000")),
    ("中证1000", re.compile(r"中证1000")),
    ("中证800", re.compile(r"中证800")),
    ("中证500", re.compile(r"中证500")),
    ("中证A500", re.compile(r"中证A500")),
    ("中证A50", re.compile(r"中证A50")),
    ("中证A100", re.compile(r"中证A100")),
    ("中证100", re.compile(r"中证100")),
    ("上证50", re.compile(r"上证50")),
    ("上证180", re.compile(r"上证180")),
    ("科创50", re.compile(r"科创板50|科创50")),
    ("科创100", re.compile(r"科创板100|科创100")),
    ("科创综指", re.compile(r"科创综指")),
    ("创业板50", re.compile(r"创业板50")),
    ("创业板", re.compile(r"创业板")),
    ("深证100", re.compile(r"深证100")),
    ("北证50", re.compile(r"北证50")),
    ("双创", re.compile(r"双创|科创创业")),
    ("基本面50", re.compile(r"基本面50")),
    # 行业主题（常见大品种）
    ("证券", re.compile(r"证券公司|证券")),
    ("银行", re.compile(r"银行")),
    ("半导体", re.compile(r"半导体")),
    ("芯片", re.compile(r"芯片")),
    ("医疗", re.compile(r"医疗")),
    ("医药", re.compile(r"医药")),
    ("生物科技", re.compile(r"生物科技|生物医药")),
    ("创新药", re.compile(r"创新药")),
    ("军工", re.compile(r"军工")),
    ("光伏", re.compile(r"光伏")),
    ("新能源车", re.compile(r"新能源车|新能源汽车|智能汽车|电动车")),
    ("新能源", re.compile(r"新能源")),
    ("白酒", re.compile(r"白酒")),
    ("酒", re.compile(r"酒")),
    ("消费", re.compile(r"消费")),
    ("计算机", re.compile(r"计算机")),
    ("人工智能", re.compile(r"人工智能|AI")),
    ("机器人", re.compile(r"机器人")),
    ("云计算", re.compile(r"云计算|大数据")),
    ("游戏", re.compile(r"游戏|动漫")),
    ("传媒", re.compile(r"传媒")),
    ("通信", re.compile(r"通信")),
    ("5G", re.compile(r"5G")),
    ("钢铁", re.compile(r"钢铁")),
    ("煤炭", re.compile(r"煤炭")),
    ("基建", re.compile(r"基建")),
    ("房地产", re.compile(r"房地产|地产")),
    ("电池", re.compile(r"电池")),
    ("化工", re.compile(r"化工")),
    ("保险", re.compile(r"保险")),
    ("家电", re.compile(r"家电")),
    ("电力", re.compile(r"电力|公用事业")),
    ("养殖", re.compile(r"养殖|畜牧")),
    ("有色金属(行业)", re.compile(r"有色")),
]


def _etf_index_label(name: Optional[str]) -> Optional[str]:
    """从基金名称提取跟踪指数标签（首个命中），未命中返回 None。"""
    if not name:
        return None
    for label, pat in _ETF_INDEX_PATTERNS:
        if pat.search(name):
            return label
    return None


def _merge_etf_by_index(items: List[PublicFundEtfMarginItem]) -> List[PublicFundEtfMarginItem]:
    """同一跟踪指数的多家公司 ETF 合并为一行：余额逐日加总，涨跌由加总值重算。

    分组键 = (品种分组, 指数标签)；未命中指数规则的 ETF 保持单只展示。
    合并行的 code 取指数标签（跨组同名时追加组名保证唯一）。
    """
    agg: dict[tuple[str, str], dict] = {}
    for it in items:
        label = _etf_index_label(it.name) or it.name or it.code
        key = (it.group, label)
        bucket = agg.setdefault(key, {
            "group": it.group, "label": label, "count": 0,
            "values": {}, "dates": list(it.values.keys()),
            "base": 0.0, "has_base": False, "codes": [],
        })
        bucket["count"] += 1
        bucket["codes"].append(it.code)
        for d, v in it.values.items():
            if v is not None:
                bucket["values"][d] = bucket["values"].get(d, 0.0) + v
        if it.base_value is not None:
            bucket["base"] += it.base_value
            bucket["has_base"] = True

    merged: List[PublicFundEtfMarginItem] = []
    used_codes: set[str] = set()
    for (group, label), b in agg.items():
        code = label
        if code in used_codes:  # 跨组同名指数（如行业/商品都含某标签）时保证唯一
            code = f"{label}（{group}）"
        used_codes.add(code)
        values: Dict[str, Optional[float]] = {}
        changes: Dict[str, Optional[float]] = {}
        prev: Optional[float] = None
        for d in b["dates"]:
            v = b["values"].get(d)
            values[d] = round(v, 2) if v is not None else None
            changes[d] = (
                round((v / prev - 1) * 100, 2)
                if v is not None and prev is not None and prev > 0
                else None
            )
            if v is not None:
                prev = v
        merged.append(PublicFundEtfMarginItem(
            code=code,
            name=label,
            group=group,
            etf_count=b["count"],
            values=values,
            changes=changes,
            base_value=round(b["base"], 2) if b["has_base"] else None,
            member_codes=sorted(b["codes"]),
        ))
    return merged

_ETF_NAMES_CACHE: dict = {"ts": 0.0, "names": {}}  # 基金名称缓存（24h）
_ETF_NAMES_CACHE_TTL = 86400


def _classify_etf(name: Optional[str]) -> str:
    if name:
        for group, pat in _ETF_GROUP_PATTERNS:
            if pat.search(name):
                return group
    return "行业主题"


def _etf_names() -> dict[str, str]:
    """ETF 代码（6 位）→ 基金名称，来自 Tushare fund_basic（进程内缓存 24h）。"""
    if time.time() - _ETF_NAMES_CACHE["ts"] < _ETF_NAMES_CACHE_TTL and _ETF_NAMES_CACHE["names"]:
        return _ETF_NAMES_CACHE["names"]
    try:
        from data_provider.tushare_fetcher import TushareFetcher
        api = TushareFetcher.get_instance()._api
        df = api.fund_basic(market="E", fields="ts_code,name")
        names = {
            str(ts).split(".")[0].strip(): str(nm).strip()
            for ts, nm in zip(df["ts_code"], df["name"])
            if ts and nm
        }
        if names:
            _ETF_NAMES_CACHE["ts"] = time.time()
            _ETF_NAMES_CACHE["names"] = names
        return names
    except Exception as exc:
        logger.warning("获取 ETF 名称失败（fund_basic）: %s", exc)
        return _ETF_NAMES_CACHE["names"]


class PublicFundEtfMarginItem(BaseModel):
    code: str
    name: Optional[str] = None
    group: str
    etf_count: int = 1  # 合并展示时为该指数下产品数，单只视图恒为 1
    values: Dict[str, Optional[float]]  # 日期 → 融资余额（亿元）
    changes: Dict[str, Optional[float]]  # 日期 → 较上一交易日涨跌（%），None=无上期
    base_value: Optional[float] = None  # 窗口基准日余额（亿元），供前端对任意子集合计首列环比
    member_codes: Optional[List[str]] = None  # 合并展示时该指数下的成员 ETF 代码列表（单只为 None）


class PublicFundEtfMarginTotals(BaseModel):
    """全部 ETF 融资余额每日合计（亿元）与逐日环比（%）。"""

    values: Dict[str, Optional[float]]
    changes: Dict[str, Optional[float]]


class PublicFundEtfMarginResponse(BaseModel):
    latest_date: str
    dates: List[str]  # 展示窗口交易日（升序）
    groups: List[str]
    items: List[PublicFundEtfMarginItem]  # 按最新余额降序
    totals: PublicFundEtfMarginTotals

# ── 行业两融自动补数（交易日打开时若数据滞后则增量回填） ──────────
_MARGIN_BACKFILL_LOCK = threading.Lock()
# 交易日历当日缓存：expected 每天只查一次 trade_cal，后续请求直接比对库内日期。
# 不做时间节流：数据滞后时每次请求都重试补数，上游一发布立即跟上（失败请求
# 由 _margin_day_looks_complete 拦截残缺数据，不会写入半截日）。
_EXPECTED_MARGIN_CACHE: dict[str, Optional[date]] = {}
# 残缺交易日重拉节流：最新交易日行数明显偏低（上游仅披露部分市场，如仅沪市）时，
# 按该日记录上次重拉时间戳，避免上游未补齐前每次请求都空拉一遍分页明细。
_MARGIN_INCOMPLETE_RETRY: dict[str, float] = {}
_MARGIN_INCOMPLETE_RETRY_TTL = 600  # 秒


def _expected_margin_latest(today: date) -> Optional[date]:
    """两融数据应已可得的最新交易日 = 今天之前的最近一个交易日。

    两融明细 T+1 盘前公布，因此任何时刻最新可得数据即为上一交易日（或更早）。
    结果按天缓存（交易日历日内不变），避免每个请求都打 trade_cal。
    """
    key = today.strftime("%Y%m%d")
    if key in _EXPECTED_MARGIN_CACHE:
        return _EXPECTED_MARGIN_CACHE[key]
    try:
        from data_provider.tushare_fetcher import TushareFetcher

        api = TushareFetcher.get_instance()._api
        df = api.trade_cal(
            exchange="SSE",
            start_date=(today - timedelta(days=15)).strftime("%Y%m%d"),
            end_date=today.strftime("%Y%m%d"),
            is_open="1",
        )
        past = sorted(
            datetime.strptime(str(d).strip(), "%Y%m%d").date()
            for d in df["cal_date"].tolist()
            if datetime.strptime(str(d).strip(), "%Y%m%d").date() < today
        )
        expected = past[-1] if past else None
    except Exception as exc:
        logger.warning("获取交易日历失败，跳过行业两融新鲜度检查: %s", exc)
        expected = None
    _EXPECTED_MARGIN_CACHE[key] = expected
    return expected


def _auto_backfill_industry_margin(latest_db: date, expected: date) -> int:
    """补齐 (latest_db, expected] 区间缺失的行业两融数据，返回入库行数。

    复用 scripts/backfill_industry_margin 的拉取/聚合/入库函数（含锁重试），
    单日缺失约 1~2 秒，失败的天跳过不影响已有数据（UPSERT 可重跑）。
    """
    import scripts.backfill_industry_margin as bf
    from data_provider.tushare_fetcher import TushareFetcher

    db = DatabaseManager()
    industry_map = bf.load_industry_map(db)
    fetcher = TushareFetcher.get_instance()
    days = bf.fetch_trade_days(fetcher, latest_db + timedelta(days=1), expected)
    saved_total = 0
    for day_str in days:
        try:
            rows = bf.fetch_margin_day(fetcher, day_str)
        except Exception as exc:
            logger.warning("行业两融自动补数 trade_date=%s 拉取失败: %s", day_str, exc)
            continue
        if not rows or not _margin_day_looks_complete(db, day_str, rows):
            # T+1 尚未公布（早间）或披露中只拉到部分数据，跳过避免写入残缺行业聚合
            continue
        day, agg = bf.aggregate_day(rows, industry_map)
        if day is None or not agg:
            continue
        saved_total += bf.upsert_industry_margin(db, day, agg)
        time.sleep(0.15)
    return saved_total


def _maybe_auto_backfill_margin(latest_db: date) -> bool:
    """打开行业两融时检查数据新鲜度：落后则自动补齐，返回是否发生了补数。

    - 交易日 08:30 前不触发（T+1 数据可能尚未公布，避免空拉）；
    - 不做时间节流：滞后时每次请求都重试，上游一发布立即跟上；
    - 并发保护：进程锁，同一时刻只允许一个请求在补数，其余直接返回现有数据。
    """
    now = datetime.now()
    if now.hour < 8 or (now.hour == 8 and now.minute < 30):
        return False
    if not _MARGIN_BACKFILL_LOCK.acquire(blocking=False):
        logger.warning("行业两融补数锁被占用（另一补数进行中），本次跳过新鲜度检查")
        return False
    try:
        expected = _expected_margin_latest(now.date())
        if expected is None:
            return False
        changed = False
        if latest_db < expected:
            logger.info(
                "行业两融数据滞后（库内最新 %s，应已有 %s），自动补数…",
                latest_db, expected,
            )
            saved = _auto_backfill_industry_margin(latest_db, expected)
            if saved > 0:
                logger.info("行业两融自动补数完成，入库 %d 行", saved)
                _MARGIN_CACHE.clear()
                changed = True
            else:
                logger.warning("行业两融自动补数未入库任何行（上游可能尚未发布或限频），下次请求重试")
        # 最新交易日残缺（上游仅披露部分市场，如仅沪市）时，重拉个股明细并同步重算行业聚合
        if _reload_incomplete_margin_latest_locked(expected) > 0:
            _MARGIN_CACHE.clear()
            changed = True
        return changed
    finally:
        _MARGIN_BACKFILL_LOCK.release()


def _margin_day_looks_complete(db, day_str: str, rows: list[dict]) -> bool:
    """检查单日两融明细是否已完整披露。

    两融明细 T+1 早间分批披露，过早拉取只能拿到部分个股。以库内最近一个
    有数据交易日的行数为基准，本次行数不足其 90% 视为披露中，跳过本次写入
    （下次打开会重新触发补数）。
    """
    with db.get_session() as session:
        latest_day = (
            session.query(func.max(MarginDetail.trade_date))
            .filter(MarginDetail.trade_date < day_str)
            .scalar()
        )
        prev_total = (
            session.query(func.count(MarginDetail.code))
            .filter(MarginDetail.trade_date == latest_day)
            .scalar()
            if latest_day else None
        )
    ref = prev_total or 4000
    if len(rows) < ref * 0.9:
        logger.info(
            "两融明细 trade_date=%s 仅 %d 行（基准 %d），疑似披露中，跳过本次写入",
            day_str, len(rows), ref,
        )
        return False
    return True


def _margin_detail_day_incomplete(db, day_str: str) -> bool:
    """库内某交易日两融明细行数是否明显偏低（疑似上游仅披露了部分市场）。

    口径与 _margin_day_looks_complete 一致：以库内前一交易日行数为基准
    （无更早数据时取 4000），不足其 90% 视为残缺。
    """
    with db.get_session() as session:
        cur_total = (
            session.query(func.count(MarginDetail.code))
            .filter(MarginDetail.trade_date == day_str)
            .scalar()
        ) or 0
        prev_day = (
            session.query(func.max(MarginDetail.trade_date))
            .filter(MarginDetail.trade_date < day_str)
            .scalar()
        )
        prev_total = (
            session.query(func.count(MarginDetail.code))
            .filter(MarginDetail.trade_date == prev_day)
            .scalar()
            if prev_day else None
        )
    ref = prev_total or 4000
    return cur_total < ref * 0.9


def _reload_incomplete_margin_latest_locked(expected: date) -> int:
    """重拉残缺的最新交易日两融明细（须已持有 _MARGIN_BACKFILL_LOCK），返回入库行数。

    场景：上游仅披露了部分市场（如某日仅有沪市、深市未发布），库里已有该交易日
    但行数明显偏低。重拉成功时 UPSERT 覆盖整日并同步重算行业聚合；上游仍未补齐
    时由 _margin_day_looks_complete 拦截不写入，并受 _MARGIN_INCOMPLETE_RETRY_TTL
    节流，避免每次请求都空拉。
    """
    db = DatabaseManager()
    with db.get_session() as session:
        cur_latest = session.query(func.max(MarginDetail.trade_date)).scalar()
    if not cur_latest:
        return 0
    day_str = str(cur_latest)
    if not _margin_detail_day_incomplete(db, day_str):
        return 0
    last_try = _MARGIN_INCOMPLETE_RETRY.get(day_str)
    if last_try is not None and time.time() - last_try < _MARGIN_INCOMPLETE_RETRY_TTL:
        return 0
    _MARGIN_INCOMPLETE_RETRY[day_str] = time.time()
    logger.info("个股两融最新交易日 %s 行数明显偏低（疑似仅部分市场已披露），尝试重拉补齐…", day_str)
    saved = _auto_backfill_margin_detail(day_str, expected, include_latest=True)
    if saved > 0:
        _MARGIN_INCOMPLETE_RETRY.pop(day_str, None)
        logger.info("个股两融残缺交易日 %s 重拉补齐，入库 %d 行", day_str, saved)
    else:
        logger.warning("个股两融残缺交易日 %s 重拉未入库（上游尚未补齐），%d 秒后再试",
                       day_str, _MARGIN_INCOMPLETE_RETRY_TTL)
    return saved


def _auto_backfill_margin_detail(latest_db: str, expected: date, include_latest: bool = False) -> int:
    """补齐 (latest_db, expected] 区间的个股两融明细（margin_detail），返回入库行数。

    include_latest=True 时连同 latest_db 当日一起重拉（用于修复已入库但残缺的交易日）。
    复用 backfill_industry_margin 的 fetch_margin_day（分页拉全市场单日明细），
    按 (code, trade_date) UPSERT（source=auto），单日约 4.5k 行。
    """
    import scripts.backfill_industry_margin as bf
    from data_provider.tushare_fetcher import TushareFetcher
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert

    fetcher = TushareFetcher.get_instance()
    start = datetime.strptime(latest_db, "%Y%m%d").date() + (timedelta(days=0) if include_latest else timedelta(days=1))
    days = bf.fetch_trade_days(fetcher, start, expected)
    db = DatabaseManager()
    industry_map = bf.load_industry_map(db)  # 供补数后同步重算行业聚合
    saved_total = 0
    for day_str in days:
        try:
            rows = bf.fetch_margin_day(fetcher, day_str)
        except Exception as exc:
            logger.warning("个股两融自动补数 trade_date=%s 拉取失败: %s", day_str, exc)
            continue
        if not rows or not _margin_day_looks_complete(db, day_str, rows):
            # T+1 尚未公布（早间）或披露中只拉到部分数据，跳过等下次触发
            continue
        records = []
        for row in rows:
            code = str(row.get("ts_code") or "").strip().split(".")[0]
            if not code:
                continue
            records.append({
                "code": code,
                "trade_date": day_str,
                "rzye": row.get("rzye"),
                "rzmre": row.get("rzmre"),
                "rzche": row.get("rzche"),
                "rqye": row.get("rqye"),
                "rqmcl": row.get("rqmcl"),
                "rqchl": row.get("rqchl"),
                "rqyl": row.get("rqyl"),
                "source": "auto",
            })
        if not records:
            continue
        with db.get_session() as session:
            for i in range(0, len(records), 500):
                chunk = records[i:i + 500]
                stmt = sqlite_insert(MarginDetail).values(chunk)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["code", "trade_date"],
                    set_={
                        "rzye": stmt.excluded.rzye,
                        "rzmre": stmt.excluded.rzmre,
                        "rzche": stmt.excluded.rzche,
                        "rqye": stmt.excluded.rqye,
                        "rqmcl": stmt.excluded.rqmcl,
                        "rqchl": stmt.excluded.rqchl,
                        "rqyl": stmt.excluded.rqyl,
                        "source": stmt.excluded.source,
                        "updated_at": datetime.now(),
                    },
                )
                session.execute(stmt)
            session.commit()
        saved_total += len(records)
        logger.info("个股两融自动补数 trade_date=%s 入库 %d 行", day_str, len(records))
        # 个股明细已完整入库，同步重算该日行业聚合（覆盖此前可能的部分披露残缺值）
        try:
            day, agg = bf.aggregate_day(rows, industry_map)
            if day is not None and agg:
                fixed = bf.upsert_industry_margin(db, day, agg)
                logger.info("行业两融聚合随个股补数重算 trade_date=%s，%d 行业", day_str, fixed)
        except Exception as exc:
            logger.warning("行业聚合重算失败 trade_date=%s: %s", day_str, exc)
        time.sleep(0.15)
    return saved_total


def _maybe_auto_backfill_margin_detail(latest_db: str) -> None:
    """打开个股全量时检查 margin_detail 新鲜度：交易日数据滞后则自动补齐。

    与行业两融同款保护：交易日 08:30 前不触发（T+1 未公布）、不做时间节流
    （滞后时每次请求都重试，上游一发布立即跟上）、复用 _MARGIN_BACKFILL_LOCK
    并发保护（两个补数互斥，避免叠加 API 限频压力）。

    新鲜度满足后还会检查最新交易日是否残缺（上游仅披露部分市场导致行数明显
    偏低），残缺时重拉该日补齐（带 10 分钟节流，避免上游未补齐前反复空拉）。
    """
    now = datetime.now()
    if now.hour < 8 or (now.hour == 8 and now.minute < 30):
        return
    if not _MARGIN_BACKFILL_LOCK.acquire(blocking=False):
        logger.warning("个股两融补数锁被占用（另一补数进行中），本次跳过新鲜度检查")
        return
    try:
        expected = _expected_margin_latest(now.date())
        if expected is None:
            return
        expected_str = expected.strftime("%Y%m%d")
        if str(latest_db) < expected_str:
            logger.info(
                "个股两融数据滞后（库内最新 %s，应已有 %s），自动补数…",
                latest_db, expected_str,
            )
            saved = _auto_backfill_margin_detail(str(latest_db), expected)
            if saved > 0:
                logger.info("个股两融自动补数完成，入库 %d 行", saved)
                _MARGIN_TOP_CACHE.clear()
            else:
                logger.warning("个股两融自动补数未入库任何行（上游可能尚未发布或限频），下次请求重试")
        # 最新交易日行数明显偏低（如某日仅沪市已披露、深市缺失）时重拉该日
        if _reload_incomplete_margin_latest_locked(expected) > 0:
            _MARGIN_TOP_CACHE.clear()
    finally:
        _MARGIN_BACKFILL_LOCK.release()


@router.get("/industry-margin", response_model=PublicFundIndustryMarginResponse)
def get_industry_margin(
    days: int = Query(30, ge=5, le=120, description="回看自然日数（默认 30）"),
) -> PublicFundIndustryMarginResponse:
    """行业两融余额网格：x 轴日期、y 轴行业，含逐日较上一交易日涨跌。

    数据来自 industry_margin_daily（margin_detail 按行业聚合，仅已映射个股）。
    首列涨跌基于窗口前一个交易日计算，保证第一列也有红绿背景。
    """
    db = DatabaseManager()
    with db.get_session() as session:
        def _query_dates() -> list:
            # 窗口：最近 days 自然日内的交易日 + 前一交易日（用于首列涨跌）
            return [
                r[0] for r in session.query(IndustryMarginDaily.trade_date)
                .distinct().order_by(IndustryMarginDaily.trade_date.desc())
                .limit(days + 1).all()
            ]

        all_dates = _query_dates()
        if not all_dates:
            raise HTTPException(status_code=404, detail="industry_margin_daily 无数据，请先运行 scripts/backfill_industry_margin.py")

        latest = all_dates[0]
        # 交易日打开时自动补数：库内数据落后则增量回填并重查窗口
        if _maybe_auto_backfill_margin(latest):
            all_dates = _query_dates()
            latest = all_dates[0]
        # 升序，含窗口前一交易日（extra），首列涨跌基于它计算
        window_dates = list(reversed(all_dates))
        keys_all = [d.strftime("%Y-%m-%d") for d in window_dates]
        date_keys = keys_all[1:]  # 展示窗口丢掉 extra 前一日

        rows = (
            session.query(
                IndustryMarginDaily.trade_date,
                IndustryMarginDaily.industry_name,
                IndustryMarginDaily.rzye,
            )
            .filter(IndustryMarginDaily.trade_date.in_(window_dates))
            .all()
        )

    values: Dict[str, Dict[str, float]] = {}
    for trade_date, ind, rzye in rows:
        if rzye is None:
            continue
        key = trade_date.strftime("%Y-%m-%d")
        values.setdefault(ind, {})[key] = round(rzye / 1e8, 2)  # 元 → 亿元

    # 涨跌：对每个行业按时间序列计算较上一交易日变化（%）
    changes: Dict[str, Dict[str, Optional[float]]] = {}
    for ind, series in values.items():
        chg: Dict[str, Optional[float]] = {}
        prev: Optional[float] = None
        for key in keys_all:
            cur = series.get(key)
            chg[key] = (
                round((cur / prev - 1) * 100, 2)
                if cur is not None and prev is not None and prev > 0
                else None
            )
            if cur is not None:
                prev = cur
        changes[ind] = {k: chg[k] for k in date_keys}

    industries = sorted(
        values.keys(),
        key=lambda ind: values[ind].get(date_keys[-1], 0),
        reverse=True,
    )

    resp = PublicFundIndustryMarginResponse(
        latest_date=(latest.strftime("%Y-%m-%d") if hasattr(latest, "strftime") else str(latest)),
        dates=date_keys,
        base_date=keys_all[0],
        industries=industries,
        values=values,
        changes=changes,
    )
    cache_key = ("industry-margin", days, resp.latest_date)
    cached = _MARGIN_CACHE.get(cache_key)
    if cached is None or time.time() - cached[0] > _MARGIN_CACHE_TTL:
        _MARGIN_CACHE.clear()
        _MARGIN_CACHE[cache_key] = (time.time(), resp)
    return resp


class IndustryMarginStockItem(BaseModel):
    code: str  # 6 位裸代码
    name: Optional[str] = None
    values: Dict[str, Optional[float]]  # 日期 → 融资余额（亿元），无数据为 None
    changes: Dict[str, Optional[float]]  # 日期 → 较上一交易日涨跌（%），首列/无上期为 None


class PublicFundIndustryStocksResponse(BaseModel):
    industry: str
    dates: List[str]  # 展示窗口内交易日（升序，不含首列基准日）
    items: List[IndustryMarginStockItem]  # 按最新融资余额降序


@router.get("/industry-margin-stocks", response_model=PublicFundIndustryStocksResponse)
def get_industry_margin_stocks(
    industry: str = Query(..., description="同花顺行业名称"),
    days: int = Query(30, ge=5, le=120, description="回看自然日数（与行业两融网格一致）"),
) -> PublicFundIndustryStocksResponse:
    """行业两融行展开：该行业包含的所有个股逐日融资余额（margin_detail + ths_industry_map）。

    个股全集取自 ths_industry_map（行业内全部已映射个股，含无两融标的，值显示 --）；
    余额来自 margin_detail（(code, trade_date) 唯一）。首列涨跌基于窗口前一交易日。
    """
    db = DatabaseManager()
    with db.get_session() as session:
        codes = [
            str(r[0]).strip()
            for r in session.query(ThsIndustryMap.stock_code)
            .filter(ThsIndustryMap.industry_name == industry)
            .all()
        ]
        if not codes:
            raise HTTPException(status_code=404, detail=f"行业「{industry}」无已映射个股")

        # 与行业两融网格同款窗口：days+1 个交易日（首日仅作涨跌基准）
        all_dates = [
            r[0] for r in session.query(MarginDetail.trade_date)
            .distinct().order_by(MarginDetail.trade_date.desc())
            .limit(days + 1).all()
        ]
        if not all_dates:
            raise HTTPException(status_code=404, detail="margin_detail 无数据")
        window_dates = list(reversed(all_dates))
        # margin_detail.trade_date 为 YYYYMMDD 字符串，输出统一格式化为 YYYY-MM-DD
        raw_keys_all = [d if isinstance(d, str) else d.strftime("%Y%m%d") for d in window_dates]
        _fmt_date = lambda k: f"{k[:4]}-{k[4:6]}-{k[6:8]}"
        date_keys = [_fmt_date(k) for k in raw_keys_all[1:]]  # 展示窗口丢掉基准日

        rows = (
            session.query(MarginDetail.code, MarginDetail.trade_date, MarginDetail.rzye)
            .filter(MarginDetail.code.in_(codes), MarginDetail.trade_date.in_(window_dates))
            .all()
        )

    # 裸代码 → 名称（Tushare stock_basic，进程内缓存）
    bare_names = {k.split(".")[0]: v for k, v in _stock_basic_name_map().items()}

    # code → 日期 → 余额（元）
    raw: Dict[str, Dict[str, float]] = {}
    for code, td, rzye in rows:
        if rzye is None:
            continue
        key = td if isinstance(td, str) else td.strftime("%Y%m%d")
        raw.setdefault(str(code).strip(), {})[key] = float(rzye)

    items: List[IndustryMarginStockItem] = []
    for code in set(codes) | set(raw.keys()):
        series = raw.get(code, {})
        values = {
            _fmt_date(k): (round(series[k] / 1e8, 2) if series.get(k) is not None else None)
            for k in raw_keys_all[1:]
        }
        chg: Dict[str, Optional[float]] = {}
        prev: Optional[float] = None
        for k in raw_keys_all:
            cur = series.get(k)
            chg[_fmt_date(k)] = (
                round((cur / prev - 1) * 100, 2)
                if cur is not None and prev is not None and prev > 0
                else None
            )
            if cur is not None:
                prev = cur
        items.append(IndustryMarginStockItem(
            code=code,
            name=bare_names.get(code),
            values=values,
            changes={k: chg[k] for k in date_keys},
        ))

    items.sort(
        key=lambda it: (
            -(it.values.get(date_keys[-1]) or 0),
            it.code,
        ),
    )
    return PublicFundIndustryStocksResponse(industry=industry, dates=date_keys, items=items)


@router.get("/etf-margin", response_model=PublicFundEtfMarginResponse)
def get_etf_margin(
    days: int = Query(30, ge=2, le=90, description="展示交易日窗口长度"),
    merged: bool = Query(False, description="按跟踪指数合并（不同基金公司同一指数的产品余额逐日加总）"),
):
    """ETF 两融余额网格：margin_detail 中全部 ETF（沪 51/56/58、深 15），按品种分组。

    交易所两融披露天然包含 ETF，数据随 margin_detail 盘后任务/自动补数同步更新。
    首列涨跌基于窗口前一交易日（取 days+1 个交易日切窗口，与行业网格口径一致）。
    """
    db = DatabaseManager()
    with db.get_session() as session:
        # 交易日打开时顺手检查新鲜度（10 分钟节流，滞后自动补数；异常不影响返回）
        try:
            latest_db = session.query(func.max(MarginDetail.trade_date)).scalar()
            if latest_db:
                _maybe_auto_backfill_margin_detail(str(latest_db))
                latest_db = session.query(func.max(MarginDetail.trade_date)).scalar()
        except Exception as exc:
            logger.warning("ETF 两融新鲜度检查失败（跳过补数）: %s", exc)
            latest_db = session.query(func.max(MarginDetail.trade_date)).scalar()

        all_dates = [
            r[0] for r in session.query(MarginDetail.trade_date)
            .filter(MarginDetail.trade_date.isnot(None))
            .distinct().order_by(MarginDetail.trade_date.desc())
            .limit(days + 1).all()
        ]
        if not all_dates:
            raise HTTPException(status_code=404, detail="margin_detail 无数据")

        window = all_dates[: days + 1]  # 含基准日，用于首列涨跌
        rows = (
            session.query(MarginDetail.code, MarginDetail.trade_date, MarginDetail.rzye)
            .filter(
                MarginDetail.trade_date.in_(window),
                or_(*[MarginDetail.code.like(f"{p}%") for p in _ETF_CODE_PREFIXES]),
                MarginDetail.rzye.isnot(None),
            )
            .all()
        )

    names = _etf_names()
    series: dict[str, dict[str, float]] = {}
    for code, td, rzye in rows:
        if rzye is None:
            continue
        key = str(td)
        series.setdefault(str(code).strip(), {})[key] = float(rzye)

    def _fmt_date(k: str) -> str:
        return f"{k[:4]}-{k[4:6]}-{k[6:]}" if len(k) == 8 else k

    # window 降序取回；升序后 [0] 为基准日（只用于首列涨跌），其余进展示窗口
    asc = list(reversed(window))
    display_dates = [_fmt_date(k) for k in asc[1:]]
    items: List[PublicFundEtfMarginItem] = []
    base_key = asc[0]
    for code, ser in series.items():
        values: Dict[str, Optional[float]] = {}
        changes: Dict[str, Optional[float]] = {}
        prev: Optional[float] = None
        for k in asc:
            cur = ser.get(k)
            if k != asc[0]:  # 基准日只用于首列涨跌，不进展示窗口
                d = _fmt_date(k)
                values[d] = round(cur / 1e8, 2) if cur is not None else None
                changes[d] = (
                    round((cur / prev - 1) * 100, 2)
                    if cur is not None and prev is not None and prev > 0
                    else None
                )
            if cur is not None:
                prev = cur
        base = ser.get(base_key)
        items.append(PublicFundEtfMarginItem(
            code=code,
            name=names.get(code),
            group=_classify_etf(names.get(code)),
            values=values,
            changes=changes,
            base_value=round(base / 1e8, 2) if base is not None else None,
        ))

    # 每日合计：全部 ETF 余额逐日加总（亿元），涨跌由加总值环比计算（首列基于基准日）
    total_values: Dict[str, Optional[float]] = {}
    total_changes: Dict[str, Optional[float]] = {}
    prev_total: Optional[float] = None
    for k in asc:
        cur = 0.0
        has = False
        for ser in series.values():
            v = ser.get(k)
            if v is not None:
                cur += v
                has = True
        d = _fmt_date(k)
        total_values[d] = round(cur / 1e8, 2) if has else None
        total_changes[d] = (
            round((cur / prev_total - 1) * 100, 2)
            if has and prev_total is not None and prev_total > 0
            else None
        )
        if has:
            prev_total = cur

    if merged:
        items = _merge_etf_by_index(items)

    items.sort(key=lambda it: (-(it.values.get(display_dates[-1]) or 0), it.code))
    return PublicFundEtfMarginResponse(
        latest_date=_fmt_date(all_dates[0]),
        dates=display_dates,
        groups=_ETF_GROUPS,
        items=items,
        totals=PublicFundEtfMarginTotals(values=total_values, changes=total_changes),
    )


# ── 两融趋势图（2025 年至今融资余额逐日变化，行业/ETF 分组） ──────

_MARGIN_TREND_CACHE: dict = {}  # key → (时间戳, response model_dump)；随最新交易日失效
_MARGIN_TREND_CACHE_TTL = 600


def _fmt_trend_date(k: str) -> str:
    k = str(k)
    return f"{k[:4]}-{k[4:6]}-{k[6:]}" if len(k) == 8 and "-" not in k else k


class PublicFundIndustryMarginTrendItem(BaseModel):
    industry: str
    values: Dict[str, Optional[float]]  # 日期 → 行业融资余额合计（亿元）


class PublicFundIndustryMarginTrendResponse(BaseModel):
    start_date: str
    latest_date: str
    dates: List[str]  # 交易日（升序，YYYY-MM-DD）
    items: List[PublicFundIndustryMarginTrendItem]  # 按最新余额降序


@router.get("/industry-margin-trend", response_model=PublicFundIndustryMarginTrendResponse)
def get_industry_margin_trend(
    start: Optional[str] = Query(None, description="起始交易日 YYYYMMDD；不传=库内最早数据"),
):
    """各行业融资余额逐日合计趋势：margin_detail 已映射个股按行业聚合（亿元）。

    industry_margin_daily 只保留近期窗口，长区间趋势在此现场聚合（约 1~3 秒，缓存 10 分钟）。
    """
    db = DatabaseManager()
    with db.get_session() as session:
        latest_db = session.query(func.max(MarginDetail.trade_date)).scalar()
        if not latest_db:
            raise HTTPException(status_code=404, detail="margin_detail 无数据")
        if not start:
            start = str(session.query(func.min(MarginDetail.trade_date)).scalar() or latest_db)
        start = "".join(ch for ch in start if ch.isdigit()) or "20250101"
        cache_key = ("industry", str(latest_db), start)
        cached = _MARGIN_TREND_CACHE.get(cache_key)
        if cached and time.time() - cached[0] < _MARGIN_TREND_CACHE_TTL:
            return PublicFundIndustryMarginTrendResponse(**cached[1])

        rows = (
            session.query(
                MarginDetail.trade_date,
                ThsIndustryMap.industry_name,
                func.sum(MarginDetail.rzye).label("rzye"),
            )
            .join(ThsIndustryMap, MarginDetail.code == ThsIndustryMap.stock_code)
            .filter(MarginDetail.trade_date >= start, MarginDetail.rzye.isnot(None))
            .group_by(MarginDetail.trade_date, ThsIndustryMap.industry_name)
            .all()
        )

    by_date: dict[str, dict[str, float]] = {}
    for td, ind, rzye in rows:
        if not ind or rzye is None:
            continue
        by_date.setdefault(str(td), {})[str(ind)] = float(rzye)
    dates = sorted(by_date)
    if not dates:
        raise HTTPException(status_code=404, detail="区间内无两融数据")

    industries: dict[str, Dict[str, Optional[float]]] = {}
    for d in dates:
        ds = _fmt_trend_date(d)
        for ind, v in by_date[d].items():
            industries.setdefault(ind, {})[ds] = round(v / 1e8, 2)
    items = [PublicFundIndustryMarginTrendItem(industry=ind, values=ser) for ind, ser in industries.items()]
    last = _fmt_trend_date(dates[-1])
    items.sort(key=lambda it: -(it.values.get(last) or 0))
    resp = PublicFundIndustryMarginTrendResponse(
        start_date=_fmt_trend_date(start),
        latest_date=_fmt_trend_date(latest_db),
        dates=[_fmt_trend_date(d) for d in dates],
        items=items,
    )
    _MARGIN_TREND_CACHE.clear()
    _MARGIN_TREND_CACHE[cache_key] = (time.time(), resp.model_dump())
    return resp


class PublicFundEtfMarginTrendResponse(BaseModel):
    group: str
    etf_count: int  # 该组 ETF 数量（「全部」为全部 ETF 数）
    start_date: str
    latest_date: str
    dates: List[str]  # 交易日（升序，YYYY-MM-DD）
    values: Dict[str, Optional[float]]  # 日期 → 该组 ETF 融资余额合计（亿元）


# ── 风格比值曲线（创业板指 / 中证红利，成长 vs 红利风格轮动观察） ──────

_STYLE_RATIO_CACHE: dict = {}  # (start, latest_db) → (时间戳, response model_dump)
_STYLE_RATIO_CACHE_TTL = 600
_STYLE_RATIO_TTL_FALLBACK = 1800  # tushare 拉取失败时旧缓存的延长保鲜期

# 跨境指数 tushare index_daily 更新滞后的尾部补偿：index_daily 缺最近交易日时，
# 用对应 ETF 收盘的日收益延伸指数序列（index_t ≈ index_last × etf_t / etf_last，含少量溢价噪声）。
_INDEX_ETF_TAIL_PROXY = {
    "H30533.CSI": "513050.SH",  # 中证海外互联50 → 中概互联ETF
}


def _extend_index_tail_with_etf(api, ts_code: str, close_map: dict, end_date_str: str) -> dict:
    """若指数序列尾部滞后于对应 ETF 的可得日期，用 ETF 日收益近似补齐缺失交易日。"""
    proxy = _INDEX_ETF_TAIL_PROXY.get(ts_code)
    if not proxy or not close_map:
        return close_map
    last_idx = max(close_map)
    try:
        df = api.fund_daily(ts_code=proxy, start_date=last_idx, end_date=end_date_str)
        etf = {str(r.trade_date): float(r.close) for r in df.itertuples() if r.close is not None}
    except Exception:
        return close_map
    if last_idx not in etf or not etf.get(last_idx):
        return close_map  # ETF 无锚定日收盘，无法换算日收益
    base = etf[last_idx]
    for d in sorted(etf):
        if d > last_idx:
            close_map[d] = close_map[last_idx] * etf[d] / base
    return close_map

# ECB 欧央行参考汇率（合成美元指数用）：zip 全量下载，内存缓存 1 小时
_ECB_FX_CACHE: dict = {}  # 无参 → (时间戳, {YYYYMMDD: (usd, jpy, gbp, cad, sek, chf)})
_ECB_FX_CACHE_TTL = 3600
# ICE 美元指数公式系数：50.14348112 × EUR^-0.576 × JPY^0.136 × GBP^-0.119 × CAD^0.091 × SEK^0.042 × CHF^0.036
_DXY_COEF = 50.14348112


def _fetch_ecb_fx() -> dict[str, tuple]:
    """拉取欧央行参考汇率（EUR 基准），返回 {YYYYMMDD: (USD, JPY, GBP, CAD, SEK, CHF)}。"""
    cached = _ECB_FX_CACHE.get("data")
    if cached and time.time() - cached[0] < _ECB_FX_CACHE_TTL:
        return cached[1]
    import io
    import ssl
    import urllib.request
    import zipfile
    url = "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip"
    try:
        import certifi
        ctx = ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        ctx = ssl.create_default_context()
    try:
        with urllib.request.urlopen(url, timeout=30, context=ctx) as resp:
            raw = resp.read()
    except ssl.SSLError:
        # 公开只读数据，证书链异常时降级跳过校验
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        with urllib.request.urlopen(url, timeout=30, context=ctx) as resp:
            raw = resp.read()
    out: dict[str, tuple] = {}
    with zipfile.ZipFile(io.BytesIO(raw)) as zf:
        name = next(n for n in zf.namelist() if n.endswith(".csv"))
        text = zf.read(name).decode("utf-8")
    import csv as _csv
    for row in _csv.DictReader(text.splitlines()):
        try:
            usd = float(row["USD"])
            jpy = float(row["JPY"])
            gbp = float(row["GBP"])
            cad = float(row["CAD"])
            sek = float(row["SEK"])
            chf = float(row["CHF"])
        except (KeyError, ValueError):
            continue  # 缺失值为 N/A
        # GBP 与 EUR 同为「美元计价」：USDJPY/USDCAD/USDSEK/USDCHF = xxx/USD，GBPUSD = USD/GBP
        out[row["Date"].replace("-", "")] = (usd, jpy / usd, usd / gbp, cad / usd, sek / usd, chf / usd)
    if not out:
        raise RuntimeError("ECB 汇率数据解析为空")
    _ECB_FX_CACHE["data"] = (time.time(), out)
    return out


_SINA_GLOBAL_CACHE: dict = {}  # symbol → (时间戳, {YYYYMMDD: close})
_SINA_GLOBAL_CACHE_TTL = 3600


def _fetch_sina_global(symbol: str, start: str) -> dict[str, float]:
    """新浪财经全球品种日线（如 XAU=伦敦金现货、XAG=伦敦银），美元计价，更新至当日。"""
    cached = _SINA_GLOBAL_CACHE.get(symbol)
    if cached and time.time() - cached[0] < _SINA_GLOBAL_CACHE_TTL:
        return {d: v for d, v in cached[1].items() if d >= start}
    import json as _json
    import re as _re
    import ssl
    import urllib.request
    url = (
        "https://stock2.finance.sina.com.cn/futures/api/jsonp.php/"
        "var%20_sina_=/GlobalFuturesService.getGlobalFuturesDailyKLine?symbol=" + symbol
    )
    try:
        import certifi
        ctx = ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        ctx = ssl.create_default_context()
    headers = {"Referer": "https://finance.sina.com.cn", "User-Agent": "Mozilla/5.0"}
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30, context=ctx) as resp:
            text = resp.read().decode("utf-8")
    except ssl.SSLError:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        with urllib.request.urlopen(req, timeout=30, context=ctx) as resp:
            text = resp.read().decode("utf-8")
    m = _re.search(r"\((\[.*?\])\)", text, _re.S)
    if not m:
        raise RuntimeError("新浪全球品种数据解析失败")
    out: dict[str, float] = {}
    for row in _json.loads(m.group(1)):
        d = str(row.get("date", "")).replace("-", "")
        try:
            c = float(row["close"])
        except (KeyError, ValueError, TypeError):
            continue
        if c > 0:
            out[d] = c
    if not out:
        raise RuntimeError("新浪全球品种数据为空")
    _SINA_GLOBAL_CACHE[symbol] = (time.time(), out)
    return {d: v for d, v in out.items() if d >= start}


def _fetch_dxy_ecb(start: str) -> dict[str, float]:
    """用 ECB 六大货币对按 ICE 口径合成美元指数（日期戳准确，替代 tushare 外汇）。"""
    fx = _fetch_ecb_fx()
    return {
        d: _DXY_COEF
        * usd ** (-0.576) * jpy ** 0.136 * gbp ** (-0.119)
        * cad ** 0.091 * sek ** 0.042 * chf ** 0.036
        for d, (usd, jpy, gbp, cad, sek, chf) in fx.items()
        if d >= start
    }


def _fetch_fut_ts(api, ts_code: str, start: str) -> dict[str, float]:
    """tushare 期货日线（fut_daily）：单次调用有行数上限，按年分段翻页拉全史。"""
    out: dict[str, float] = {}
    this_year = date.today().year
    begin_year = int(start[:4])
    for y in range(begin_year, this_year + 1):
        df = api.fut_daily(
            ts_code=ts_code,
            start_date=f"{y}0101",
            end_date=f"{y}1231",
        )
        if df is None or df.empty:
            continue
        for r in df.itertuples():
            d = str(r.trade_date)
            if r.close is not None and d >= start:
                out[d] = float(r.close)
    return out


def _fetch_vix_ts(api, start: str) -> dict[str, float]:
    """tushare VIX 恐慌指数（vix_index）：单次调用仅返回 300 行，按年分段翻页拉全史。"""
    out: dict[str, float] = {}
    this_year = date.today().year
    begin_year = int(start[:4])
    for y in range(begin_year, this_year + 1):
        df = api.vix_index(
            start_date=f"{y}0101",
            end_date=f"{y}1231",
        )
        if df is None or df.empty:
            continue
        for r in df.itertuples():
            d = str(r.trade_date)
            if r.close is not None and d >= start:
                out[d] = float(r.close)
    return out


class PublicFundStyleRatioResponse(BaseModel):
    a_code: str  # 分子指数代码
    b_code: str  # 分母指数代码
    start_date: str
    latest_date: str
    dates: List[str]  # 交易日（升序，YYYY-MM-DD）
    ratio: List[Optional[float]]  # a / b 收盘比值
    a_close: List[float]  # 分子指数收盘
    b_close: List[float]  # 分母指数收盘
    a_pct: List[Optional[float]]  # 分子指数当日涨跌%（首日 None）
    b_pct: List[Optional[float]]  # 分母指数当日涨跌%（首日 None）


class IndexCloseResponse(BaseModel):
    code: str
    start_date: str
    latest_date: str
    dates: List[str]  # 交易日（升序，YYYY-MM-DD）
    closes: List[float]


# 指数收盘价序列缓存：(code, start) → (ts, resp)
_INDEX_CLOSE_CACHE: dict = {}
_INDEX_CLOSE_CACHE_TTL = 600


@router.get("/index-close", response_model=IndexCloseResponse)
def get_index_close(
    code: str = Query(..., description="指数代码：A股指数 ts_code（如 000300.SH）、无后缀全球指数（如 HKTECH）、.ECB 美元指数"),
    start: Optional[str] = Query(None, description="起始交易日 YYYYMMDD；不传=近 1 年"),
):
    """指数收盘价逐日序列（融资余额曲线叠加指数走势等用途）。

    数据源路由与 etf-style-ratio 一致：无后缀=index_global、.ECB=美元指数、其余=index_daily。
    """
    import time as _time

    code = code.strip().upper()
    start_d = "".join(ch for ch in (start or "") if ch.isdigit())
    if not start_d:
        start_d = (date.today() - timedelta(days=365)).strftime("%Y%m%d")
    end_d = date.today().strftime("%Y%m%d")

    cache_key = (code, start_d)
    cached = _INDEX_CLOSE_CACHE.get(cache_key)
    if cached and _time.time() - cached[0] < _INDEX_CLOSE_CACHE_TTL:
        return IndexCloseResponse(**cached[1])

    try:
        from data_provider.tushare_fetcher import TushareFetcher

        api = TushareFetcher.get_instance()._api
        if code.endswith(".ECB"):
            close_map = _fetch_dxy_ecb(start_d)
        elif "." not in code:
            df = api.index_global(ts_code=code)
            close_map = {str(r.trade_date): float(r.close) for r in df.itertuples() if r.close is not None}
        else:
            df = api.index_daily(
                ts_code=code, start_date=start_d, end_date=end_d,
                fields="trade_date,close",
            )
            close_map = {str(r.trade_date): float(r.close) for r in df.itertuples() if r.close is not None}
            close_map = _extend_index_tail_with_etf(api, code, close_map, end_d)
    except Exception as exc:
        logger.warning("index-close 拉取失败(%s): %s", code, exc)
        raise HTTPException(status_code=502, detail=f"指数行情拉取失败：{code}")

    if not close_map:
        raise HTTPException(status_code=404, detail=f"指数无行情数据：{code}")
    dates = sorted(close_map)
    resp = IndexCloseResponse(
        code=code,
        start_date=_fmt_trend_date(dates[0]),
        latest_date=_fmt_trend_date(dates[-1]),
        dates=[_fmt_trend_date(d) for d in dates],
        closes=[close_map[d] for d in dates],
    )
    _INDEX_CLOSE_CACHE.clear()
    _INDEX_CLOSE_CACHE[cache_key] = (_time.time(), resp.model_dump())
    return resp


@router.get("/etf-style-ratio", response_model=PublicFundStyleRatioResponse)
def get_etf_style_ratio(
    start: Optional[str] = Query(None, description="起始交易日 YYYYMMDD；不传=近 1 年"),
    a: str = Query("399006.SZ", description="分子指数 ts_code（默认创业板指）"),
    b: str = Query("000922.CSI", description="分母指数 ts_code（默认中证红利）"),
):
    """两指数收盘比值逐日曲线（风格轮动观察：比值升=分子占优，降=分母占优）。"""
    a = a.strip().upper()
    b = b.strip().upper()
    start = "".join(ch for ch in (start or "") if ch.isdigit())
    if not start:
        start = (date.today() - timedelta(days=365)).strftime("%Y%m%d")
    # 解耦：不锚定本地两融库日期，直接拉到自然日今天（指数收盘先于两融明细更新）
    end_date_str = date.today().strftime("%Y%m%d")

    cache_key = (start, a, b)
    cached = _STYLE_RATIO_CACHE.get(cache_key)
    if cached and time.time() - cached[0] < _STYLE_RATIO_CACHE_TTL:
        return PublicFundStyleRatioResponse(**cached[1])

    def _fetch_series(api, ts_code: str) -> dict[str, float]:
        """按代码形态选择数据源：.ECB=ECB合成美元指数；.FXCM=外汇(fx_daily.bid_close)；.TS=tushare专有品种(如VIX)；.SHF=上期所期货(fut_daily)；.SINA=新浪全球品种(如XAU伦敦金)；无后缀=全球指数(index_global)；其余=A股指数(index_daily)。"""
        if ts_code.endswith(".ECB"):
            return _fetch_dxy_ecb(start)
        if ts_code.endswith(".TS"):
            return _fetch_vix_ts(api, start)
        if ts_code.endswith(".SHF"):
            return _fetch_fut_ts(api, ts_code, start)
        if ts_code.endswith(".SINA"):
            return _fetch_sina_global(ts_code[: -len(".SINA")], start)
        if ts_code.endswith(".FXCM"):
            df = api.fx_daily(ts_code=ts_code)
            return {
                str(r.trade_date): float(r.bid_close)
                for r in df.itertuples()
                if r.bid_close is not None
            }
        if "." not in ts_code:
            df = api.index_global(ts_code=ts_code)
            return {str(r.trade_date): float(r.close) for r in df.itertuples() if r.close is not None}
        df = api.index_daily(
            ts_code=ts_code, start_date=start, end_date=end_date_str,
            fields="trade_date,close",
        )
        close_map = {str(r.trade_date): float(r.close) for r in df.itertuples() if r.close is not None}
        close_map = _extend_index_tail_with_etf(api, ts_code, close_map, end_date_str)
        return close_map

    try:
        from data_provider.tushare_fetcher import TushareFetcher

        api = TushareFetcher.get_instance()._api
        close_a = _fetch_series(api, a)
        close_b = _fetch_series(api, b)
        if not close_a or not close_b:
            raise RuntimeError(f"指数数据为空：{a} {len(close_a)} 天、{b} {len(close_b)} 天")
    except Exception as exc:
        logger.warning("风格比值曲线拉取失败(%s/%s): %s", a, b, exc)
        # 拉取失败时降级使用旧缓存（延长保鲜），无缓存则报错
        if cached and time.time() - cached[0] < _STYLE_RATIO_CACHE_TTL + _STYLE_RATIO_TTL_FALLBACK:
            return PublicFundStyleRatioResponse(**cached[1])
        raise HTTPException(status_code=502, detail="指数行情拉取失败，请稍后重试")

    common = sorted(set(close_a) & set(close_b))
    if len(common) < 2:
        raise HTTPException(status_code=502, detail="两指数交易日交集不足")
    a_close = [close_a[d] for d in common]
    b_close = [close_b[d] for d in common]
    ratio = [round(x / y, 6) if y else None for x, y in zip(a_close, b_close)]
    dates = [_fmt_trend_date(d) for d in common]

    def _pct_series(closes: list[float]) -> list[Optional[float]]:
        out: list[Optional[float]] = [None]
        for i in range(1, len(closes)):
            out.append(round((closes[i] / closes[i - 1] - 1) * 100, 2) if closes[i - 1] else None)
        return out

    resp = PublicFundStyleRatioResponse(
        a_code=a,
        b_code=b,
        start_date=dates[0],
        latest_date=dates[-1],
        dates=dates,
        ratio=ratio,
        a_close=a_close,
        b_close=b_close,
        a_pct=_pct_series(a_close),
        b_pct=_pct_series(b_close),
    )
    _STYLE_RATIO_CACHE.clear()
    _STYLE_RATIO_CACHE[cache_key] = (time.time(), resp.model_dump())
    return resp


@router.get("/etf-margin-trend", response_model=PublicFundEtfMarginTrendResponse)
def get_etf_margin_trend(
    group: str = Query("全部", description="ETF 分组：全部/宽基/行业主题/跨境/商品/债券/货币"),
    code: Optional[str] = Query(None, description="单只 ETF 代码（如 510300）；传入时忽略 group"),
    codes: Optional[str] = Query(None, description="逗号分隔的多只 ETF 代码；传入时忽略 group/code（合并指数合计）"),
    start: Optional[str] = Query(None, description="起始交易日 YYYYMMDD；不传=库内最早数据"),
):
    """指定分组或单只/多只 ETF 融资余额逐日合计趋势（亿元）。"""
    code = (code or "").strip()
    code_list = [c.strip() for c in (codes or "").split(",") if c.strip()]
    # 去重保序
    seen: set[str] = set()
    code_list = [c for c in code_list if not (c in seen or seen.add(c))]
    if code_list:
        bad = [c for c in code_list if not c.startswith(_ETF_CODE_PREFIXES)]
        if bad:
            raise HTTPException(status_code=400, detail=f"非 ETF 代码：{','.join(bad)}")
    elif code:
        if not code.startswith(_ETF_CODE_PREFIXES):
            raise HTTPException(status_code=400, detail=f"非 ETF 代码：{code}")
    elif group != "全部" and group not in _ETF_GROUPS:
        raise HTTPException(status_code=400, detail=f"未知分组：{group}")
    db = DatabaseManager()
    with db.get_session() as session:
        latest_db = session.query(func.max(MarginDetail.trade_date)).scalar()
        if not latest_db:
            raise HTTPException(status_code=404, detail="margin_detail 无数据")
        if not start:
            start = str(session.query(func.min(MarginDetail.trade_date)).scalar() or latest_db)
        start = "".join(ch for ch in start if ch.isdigit()) or "20250101"
        if code_list:
            cache_key = ("etf-codes", ",".join(sorted(code_list)), str(latest_db), start)
        elif code:
            cache_key = ("etf-code", code, str(latest_db), start)
        else:
            cache_key = ("etf", group, str(latest_db), start)
        cached = _MARGIN_TREND_CACHE.get(cache_key)
        if cached and time.time() - cached[0] < _MARGIN_TREND_CACHE_TTL:
            return PublicFundEtfMarginTrendResponse(**cached[1])

        etf_prefix_filter = or_(*[MarginDetail.code.like(f"{p}%") for p in _ETF_CODE_PREFIXES])
        base_q = (
            session.query(
                MarginDetail.trade_date,
                func.sum(MarginDetail.rzye).label("rzye"),
                func.count(MarginDetail.code).label("cnt"),
            )
            .filter(MarginDetail.trade_date >= start, MarginDetail.rzye.isnot(None))
        )
        if code_list:
            rows = base_q.filter(MarginDetail.code.in_(code_list)).group_by(MarginDetail.trade_date).all()
            etf_count = len(code_list)
        elif code:
            rows = base_q.filter(MarginDetail.code == code).group_by(MarginDetail.trade_date).all()
            etf_count = 1
        elif group == "全部":
            etf_count = (
                session.query(func.count(func.distinct(MarginDetail.code)))
                .filter(etf_prefix_filter)
                .scalar()
            ) or 0
            rows = base_q.filter(etf_prefix_filter).group_by(MarginDetail.trade_date).all()
        else:
            # 分组分类依赖 fund_basic 名称，放 session 外单独取（可能触发 Tushare 调用）
            codes = [
                r[0]
                for r in session.query(MarginDetail.code).filter(etf_prefix_filter).distinct().all()
            ]
            names = _etf_names()
            group_codes = [c for c in codes if _classify_etf(names.get(str(c).strip())) == group]
            etf_count = len(group_codes)
            if not group_codes:
                raise HTTPException(status_code=404, detail=f"分组「{group}」无 ETF")
            rows = base_q.filter(MarginDetail.code.in_(group_codes)).group_by(MarginDetail.trade_date).all()

    values: Dict[str, Optional[float]] = {}
    for td, rzye, _cnt in rows:
        values[_fmt_trend_date(td)] = round(float(rzye) / 1e8, 2) if rzye is not None else None
    if not values:
        raise HTTPException(status_code=404, detail="区间内无两融数据")
    resp = PublicFundEtfMarginTrendResponse(
        group=",".join(code_list) if code_list else (code or group),
        etf_count=int(etf_count or 0),
        start_date=_fmt_trend_date(start),
        latest_date=_fmt_trend_date(latest_db),
        dates=sorted(values),
        values=values,
    )
    _MARGIN_TREND_CACHE[cache_key] = (time.time(), resp.model_dump())
    return resp


# ── 基金净值总览（fund_nav，区间涨跌幅） ──────────────────────────

_NAV_CACHE: dict = {}  # key: 最新净值日期 str → (时间戳, records 列表)
_NAV_CACHE_TTL = 600  # 秒
# 过期兜底：保留最近一次全量计算结果。全量计算约 15-20 秒（~2.4 万只基金逐只算区间涨跌幅），
# 缓存每 10 分钟过期一次，若同步重算会让打开「基金全量」的请求偶发超时。
# 过期后立即返回旧数据 + 后台重建，首个冷启动（无旧数据）才同步计算。
_NAV_STALE: dict = {}  # key: 净值日 str → {"nav_date": str, "records": [...]}
_NAV_REBUILD_LOCK = threading.Lock()
_NAV_REBUILDING = {"key": None}


def _nav_rebuild_async(cache_key: str) -> None:
    """后台重建净值总览 records（幂等：同 key 重建中则跳过）。"""
    if not _NAV_REBUILD_LOCK.acquire(blocking=False):
        return
    _NAV_REBUILDING["key"] = cache_key

    def _rebuild():
        try:
            db = DatabaseManager()
            with db.get_session() as session:
                nav_day, records = _nav_records(session)
            nav_date_str = nav_day.strftime("%Y-%m-%d") if hasattr(nav_day, "strftime") else str(nav_day)
            _NAV_CACHE.clear()
            _NAV_CACHE[nav_date_str] = (time.time(), records)
            _NAV_STALE.clear()
            _NAV_STALE[nav_date_str] = {"nav_date": nav_date_str, "records": records}
            logger.info("基金净值总览后台重建完成（%d 条，净值日 %s）", len(records), nav_date_str)
        except Exception as exc:
            logger.warning("基金净值总览后台重建失败: %s", exc)
        finally:
            _NAV_REBUILDING["key"] = None
            _NAV_REBUILD_LOCK.release()

    threading.Thread(target=_rebuild, daemon=True, name="nav-overview-rebuild").start()

_NAV_SORT_FIELDS = {"chg_1w", "chg_1m", "chg_3m", "chg_6m", "chg_1y", "chg_ytd", "drift2_cnt", "score"}

# ── 综合评分（收益 + 低漂移） ──────────────────────────
_NAV_SCORE_RET_WEIGHT = 0.6  # 近 1 年收益分位权重
_NAV_SCORE_DRIFT_WEIGHT = 0.4  # 无漂移分位（100 − 漂移次数分位）权重
_NAV_SCORE_MIN_DAYS = 120  # 近一年参与漂移统计天数低于该值的基金不给分（新基金/样本不足）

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

# ── 基金净值自动补数（与两融同款保护） ──────────────────────────
_NAV_BACKFILL_LOCK = threading.Lock()
_NAV_STALE_CHECK = {"ts": 0.0}  # 新鲜度检查节流
_NAV_STALE_CHECK_TTL = 600


def _nav_day_rows_look_complete(db, day: date, rows: list) -> bool:
    """完整性检查：本次拉到的行数 < 库内前一交易日 90% 视为披露中，跳过写入。

    基金净值在 T 日晚间至 T+1 陆续披露，过早拉取会得到残缺日且不再刷新。
    """
    with db.get_session() as session:
        prev_day = (
            session.query(func.max(PublicFundNav.nav_date))
            .filter(PublicFundNav.nav_date < day)
            .scalar()
        )
        if prev_day is None:
            return True
        prev_cnt = (
            session.query(func.count())
            .select_from(PublicFundNav)
            .filter(PublicFundNav.nav_date == prev_day)
            .scalar() or 0
        )
    if prev_cnt <= 0:
        return True
    return len(rows) >= prev_cnt * 0.9


def _auto_backfill_nav(latest_db: date, expected: date) -> int:
    """从库内最新净值日起逐日拉取 fund_nav 入库（复用回填脚本的拉取与 UPSERT）。"""
    from data_provider.tushare_fetcher import TushareFetcher
    import scripts.backfill_public_fund_nav as bf

    fetcher = TushareFetcher.get_instance()
    db = DatabaseManager()
    days = bf.fetch_trade_days(fetcher, latest_db, expected)  # 升序 YYYYMMDD
    saved_total = 0
    for day_str in days:
        d = datetime.strptime(day_str, "%Y%m%d").date()
        try:
            rows = bf.fetch_nav_day(fetcher, day_str)
        except Exception as exc:
            logger.warning("fund_nav 拉取失败 nav_date=%s: %s", day_str, exc)
            continue
        if not rows:
            continue
        if not _nav_day_rows_look_complete(db, d, rows):
            logger.info("基金净值披露中，暂不写入 nav_date=%s（%d 行 < 前日 90%%）", day_str, len(rows))
            break
        saved_total += bf.upsert_nav_day(db, rows)
        logger.info("基金净值自动补数 nav_date=%s 入库 %d 行", day_str, saved_total)
        time.sleep(0.15)
    return saved_total


def _maybe_auto_backfill_nav(latest_db: date) -> None:
    """打开基金全量时检查 public_fund_nav 新鲜度：落后最近交易日则自动补齐。

    与两融补数同款保护：交易日 08:30 前不触发（T 日净值 T 晚至 T+1 陆续披露）、
    10 分钟节流、独立进程锁；披露中（行数 < 前日 90%）跳过当日不写入。
    """
    now = datetime.now()
    if now.hour < 8 or (now.hour == 8 and now.minute < 30):
        return
    if time.time() - _NAV_STALE_CHECK["ts"] < _NAV_STALE_CHECK_TTL:
        return
    if not _NAV_BACKFILL_LOCK.acquire(blocking=False):
        logger.warning("基金净值补数锁被占用（另一补数进行中），本次跳过新鲜度检查")
        return
    try:
        _NAV_STALE_CHECK["ts"] = time.time()
        expected = _expected_margin_latest(now.date())
        if expected is None:
            return
        if latest_db >= expected:
            return
        gap_days = (expected - latest_db).days
        if gap_days > 40:  # 长期未更新时避免单请求巨量拉取，走手动脚本回填
            logger.warning("基金净值滞后 %d 天，超出自动补数范围，请手动回填", gap_days)
            return
        logger.info("基金净值滞后（库内最新 %s，应已有 %s），自动补数…", latest_db, expected)
        saved = _auto_backfill_nav(latest_db, expected)
        if saved > 0:
            logger.info("基金净值自动补数完成，入库 %d 行", saved)
            _NAV_CACHE.clear()
        else:
            logger.warning("基金净值自动补数未入库任何行（上游可能尚未发布或限频），10 分钟后重试")
    finally:
        _NAV_BACKFILL_LOCK.release()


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
    drift2_cnt: Optional[int] = None  # 近一年收益漂移 |实际−估算|>2% 的天数（后台统计中为 None）
    drift_days: Optional[int] = None  # 近一年参与漂移统计的天数（当日净值已披露且行情覆盖率达标）
    score: Optional[float] = None  # 综合评分 0-100：近1年收益分位×60% + 无漂移分位×40%（漂移未统计为 None）


class PublicFundNavResponse(BaseModel):
    nav_date: str  # 全市场最新净值日期
    total: int  # 基金总数（分页 total）
    page: int = 1
    page_size: int = 50
    sort_by: str = "chg_ytd"
    sort_order: str = "desc"
    keyword: Optional[str] = None  # 模糊搜索关键词（匹配基金代码/名称）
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


def _nav_score_map(records: list[dict], drift_map: dict[str, dict]) -> dict[str, float]:
    """按全量基金计算近一年收益分位与低漂移分位的综合评分。"""
    import bisect as _bisect

    score_map: dict[str, float] = {}
    sorted_1y = sorted(r["chg_1y"] for r in records if r.get("chg_1y") is not None)
    eligible_cnt = sorted(
        d["cnt"] for d in drift_map.values() if d.get("days", 0) >= _NAV_SCORE_MIN_DAYS
    )
    if sorted_1y and eligible_cnt:
        for r in records:
            c1y = r.get("chg_1y")
            d = drift_map.get(r.get("ts_code")) or {}
            if c1y is None or d.get("days", 0) < _NAV_SCORE_MIN_DAYS:
                continue
            ret_p = _bisect.bisect_right(sorted_1y, c1y) / len(sorted_1y) * 100
            drift_p = _bisect.bisect_right(eligible_cnt, d["cnt"]) / len(eligible_cnt) * 100
            score_map[r["ts_code"]] = round(
                ret_p * _NAV_SCORE_RET_WEIGHT + (100 - drift_p) * _NAV_SCORE_DRIFT_WEIGHT, 1
            )
    return score_map


def _nav_overview_response(
    records: list[dict],
    nav_date: str,
    *,
    page: int,
    page_size: int,
    sort_key: str,
    sort_order: str,
    keyword: Optional[str],
) -> PublicFundNavResponse:
    """对已补全漂移与综合评分的基金记录做筛选、排序和分页。"""
    records = list(records)
    kw = (keyword or "").strip().lower()
    if kw:
        records = [
            r for r in records
            if kw in (r.get("ts_code") or "").lower()
            or _kw_match_pinyin(kw, r.get("name"))
        ]
    reverse = sort_order != "asc"

    def _skey(v):
        # 排序时空值始终排最后（升序、降序均如此）
        if v is None:
            return float("-inf") if reverse else float("inf")
        return v

    if sort_key == "drift2_cnt":
        records.sort(key=lambda r: _skey(r.get("drift2_cnt")), reverse=reverse)
    elif sort_key == "score":
        records.sort(key=lambda r: _skey(r.get("score")), reverse=reverse)
    else:
        records.sort(key=lambda r: _skey(r.get(sort_key)), reverse=reverse)

    start = (page - 1) * page_size
    allowed = set(PublicFundNavItem.model_fields) - {"rank"}
    items = [
        PublicFundNavItem(
            rank=start + i,
            **{k: v for k, v in rec.items() if k in allowed},
        )
        for i, rec in enumerate(records[start:start + page_size], 1)
    ]
    return PublicFundNavResponse(
        nav_date=nav_date,
        total=len(records),
        page=page,
        page_size=page_size,
        sort_by=sort_key,
        sort_order=sort_order,
        keyword=kw or None,
        items=items,
    )


# ── 收益漂移统计（近一年 |实际−估算|>2% 天数，基金全量列） ──────────

_NAV_DRIFT_THRESHOLD = 2.0  # 单日漂移绝对值阈值（%）
_NAV_DRIFT_CACHE: dict = {}  # key: 最新净值日 str → (时间戳, {主代码: {"cnt": n, "days": m}})
_NAV_DRIFT_CACHE_TTL = 600  # 秒
_NAV_DRIFT_REBUILD_LOCK = threading.Lock()

# 护栏（与 /nav-deviation 单日版一致）
_NAV_DRIFT_MAX_ACTUAL = 21.0  # 实际收益护栏：单日超 ±21% 视为净值口径异常
_NAV_DRIFT_MAX_EST = 25.0  # 估算收益护栏：单日超 ±25% 物理上不可能
_NAV_DRIFT_MAX_WTOTAL = 1.05  # 披露权重合计（小数）>105% 为坏数据（联接基金穿透折算等）
_NAV_DRIFT_MIN_COVERAGE = 0.5  # 行情覆盖率（匹配权重/披露权重）低于 50% 的当日不计


def _drift_load_db(nav_date_str: str):
    """从 fund_drift_stat 表读取指定锚点净值日的漂移统计（重启后兜底）。"""
    try:
        from src.storage import FundDriftStat

        db = DatabaseManager()
        with db.get_session() as session:
            rows = session.query(FundDriftStat).filter(FundDriftStat.nav_date == nav_date_str).all()
        if not rows:
            return None
        return {r.ts_code: {"cnt": r.cnt, "days": r.days} for r in rows}
    except Exception:
        logger.warning("fund_drift_stat 读取失败，跳过落库兜底", exc_info=True)
        return None


def _drift_save_db(nav_date_str: str, counts: dict) -> None:
    """漂移统计覆盖写入 fund_drift_stat（按锚点净值日整批替换）。"""
    from src.storage import FundDriftStat

    db = DatabaseManager()
    with db.get_session() as session:
        session.query(FundDriftStat).filter(FundDriftStat.nav_date == nav_date_str).delete()
        session.bulk_save_objects([
            FundDriftStat(nav_date=nav_date_str, ts_code=str(code),
                          cnt=int(d.get("cnt") or 0), days=int(d.get("days") or 0))
            for code, d in counts.items()
        ])
        session.commit()


def _nav_drift_rebuild_async(cache_key: str) -> None:
    """后台重建收益漂移统计（幂等：重建中则跳过）；完成后落库 + 更新内存缓存。"""
    if not _NAV_DRIFT_REBUILD_LOCK.acquire(blocking=False):
        return

    def _rebuild():
        try:
            db = DatabaseManager()
            with db.get_session() as session:
                counts = _nav_drift_counts(session)
            _NAV_DRIFT_CACHE.clear()
            _NAV_DRIFT_CACHE[cache_key] = (time.time(), counts)
            try:
                _drift_save_db(cache_key, counts)
                logger.info("基金收益漂移统计后台重建完成并落库（%d 只，净值日 %s）", len(counts), cache_key)
            except Exception:
                logger.warning("基金收益漂移统计落库失败（内存缓存已更新）", exc_info=True)
                logger.info("基金收益漂移统计后台重建完成（%d 只，净值日 %s）", len(counts), cache_key)
        except Exception as exc:
            logger.warning("基金收益漂移统计后台重建失败: %s", exc)
        finally:
            _NAV_DRIFT_REBUILD_LOCK.release()

    threading.Thread(target=_rebuild, daemon=True, name="nav-drift-rebuild").start()


def _nav_drift_counts(session) -> dict[str, dict[str, int]]:
    """近一年逐日「收益漂移」统计：|实际收益 − 持仓估算收益| > 阈值的天数。

    口径与 /nav-deviation 单日版一致：
    - 估算收益 = Σ 披露权重(小数) × 个股当日涨跌幅%（A 股 stock_daily、港股 hk_stock_daily）
    - 实际收益 = 复权净值环比（缺失退化单位净值）
    逐日滚动：每个交易日使用该日已披露的最新报告期持仓；仅统计当日净值已披露、
    行情覆盖率 ≥50% 的基金日。用 scipy 稀疏矩阵按日批量矩阵乘，避免逐基金×逐日双重循环。
    返回 {主代码: {"cnt": 漂移超阈值天数, "days": 参与统计天数}}。
    """
    import bisect

    import numpy as np
    from scipy.sparse import csr_matrix
    from sqlalchemy import text as _text

    latest_day = session.query(func.max(PublicFundNav.nav_date)).scalar()
    if latest_day is None:
        raise HTTPException(status_code=404, detail="public_fund_nav 表无数据，请先回填净值")
    start = (latest_day - timedelta(days=365)).strftime("%Y-%m-%d")
    latest_str = latest_day.strftime("%Y-%m-%d") if hasattr(latest_day, "strftime") else str(latest_day)

    # 份额合并映射（A/C 任一份额持仓按主代码归并，与 nav-deviation 同款）
    share_map: dict[str, str] = {}
    for ts_code, share_codes in session.query(PublicFund.ts_code, PublicFund.share_codes).all():
        main = str(ts_code).strip()
        share_map[main] = main
        try:
            import json as _json

            for c in (str(x).strip() for x in (_json.loads(share_codes) if share_codes else [])):
                if c:
                    share_map[c] = main
        except Exception:
            pass

    # 各报告期持仓：报告日回看 190 天（覆盖窗口期初仍适用的上一期季报）
    port_start = (latest_day - timedelta(days=365 + 190)).strftime("%Y-%m-%d")
    port_rows = session.query(
        PublicFundPortfolio.fund_ts_code,
        PublicFundPortfolio.report_date,
        PublicFundPortfolio.symbol,
        PublicFundPortfolio.stk_mkv_ratio,
    ).filter(PublicFundPortfolio.report_date >= port_start).all()
    period_holdings: dict[str, dict[str, dict[str, float]]] = {}
    for fund_code, rdate, symbol, ratio in port_rows:
        main = share_map.get(str(fund_code).strip())
        if main is None:
            continue
        w = float(ratio) if ratio is not None else 0.0
        if w <= 0:
            continue
        pkey = rdate.strftime("%Y-%m-%d") if hasattr(rdate, "strftime") else str(rdate)
        by_sym = period_holdings.setdefault(pkey, {}).setdefault(main, {})
        sym = str(symbol).strip()
        if w > by_sym.get(sym, 0.0):
            by_sym[sym] = w
    if not period_holdings:
        return {}
    periods = sorted(period_holdings)
    period_dates = [datetime.strptime(p, "%Y-%m-%d").date() for p in periods]

    # 基金/个股索引（列：先 A 股后港股），每报告期一张稀疏权重矩阵（w 存小数）
    fund_idx: dict[str, int] = {}
    a_idx: dict[str, int] = {}  # A 股 6 位代码 → 列号
    h_idx: dict[str, int] = {}  # 港股 5 位代码 → 列号
    for p in periods:
        for main, by_sym in period_holdings[p].items():
            fund_idx.setdefault(main, len(fund_idx))
            for sym in by_sym:
                code = sym.split(".")[0].strip()
                idx_map = h_idx if sym.endswith(".HK") else a_idx
                idx_map.setdefault(code, len(idx_map))
    n_fund, n_a = len(fund_idx), len(a_idx)

    period_mats: list[csr_matrix] = []
    period_wtot: list[np.ndarray] = []
    for p in periods:
        rows_, cols_, data_ = [], [], []
        wtot = np.zeros(n_fund)
        for main, by_sym in period_holdings[p].items():
            fi = fund_idx[main]
            for sym, w in by_sym.items():
                code = sym.split(".")[0].strip()
                if sym.endswith(".HK"):
                    ci = h_idx.get(code)
                    col = n_a + ci if ci is not None else None
                else:
                    ci = a_idx.get(code)
                    col = ci
                if col is None:
                    continue
                rows_.append(fi)
                cols_.append(col)
                data_.append(w / 100.0)
                wtot[fi] += w / 100.0
        period_mats.append(
            csr_matrix((data_, (rows_, cols_)), shape=(n_fund, n_a + len(h_idx)))
        )
        period_wtot.append(wtot)

    # 交易日（以 A 股日历为准）
    day_rows = session.execute(
        _text("SELECT DISTINCT date FROM stock_daily WHERE date >= :s AND date <= :e ORDER BY date"),
        {"s": start, "e": latest_str},
    ).all()
    days = [str(r[0]) for r in day_rows]
    if not days:
        return {}
    day_idx_of = {d: i for i, d in enumerate(days)}
    n_day = len(days)

    def _pct_rows(sql: str, params: dict, col_index: dict[str, int], is_hk: bool):
        """年度涨跌幅 LAG 查询 → 按日排序的 (day_idx, col, pct) 数组与每日切片边界。"""
        raw = session.execute(_text(sql), params).all()
        d_l, c_l, v_l = [], [], []
        for d, code, pct in raw:
            di = day_idx_of.get(
                (f"{str(d)[:4]}-{str(d)[4:6]}-{str(d)[6:]}" if is_hk else str(d))
            )
            ci = col_index.get(str(code).strip())
            if di is None or ci is None or pct is None:
                continue
            d_l.append(di)
            c_l.append(ci)
            v_l.append(float(pct))
        d_arr = np.asarray(d_l, dtype=np.int32)
        c_arr = np.asarray(c_l, dtype=np.int32)
        v_arr = np.asarray(v_l, dtype=np.float64)
        order = np.argsort(d_arr, kind="stable")
        d_arr, c_arr, v_arr = d_arr[order], c_arr[order], v_arr[order]
        bounds = np.searchsorted(d_arr, np.arange(n_day + 1))
        return c_arr, v_arr, bounds

    # LAG 窗口起点放宽 20 天，保证窗口首日有前收盘
    pct_start_a = (latest_day - timedelta(days=385)).strftime("%Y-%m-%d")
    a_col, a_pct, a_bounds = _pct_rows(
        "WITH w AS ("
        "  SELECT code, date, close, LAG(close) OVER (PARTITION BY code ORDER BY date) AS pc"
        "  FROM stock_daily WHERE date >= :s AND close > 0"
        ") SELECT date, code, (close / pc - 1) * 100 FROM w "
        "WHERE pc IS NOT NULL AND pc > 0 AND date >= :s0",
        {"s": pct_start_a, "s0": start},
        a_idx, is_hk=False,
    )
    pct_start_h = (latest_day - timedelta(days=385)).strftime("%Y%m%d")
    h_col, h_pct, h_bounds = _pct_rows(
        "WITH w AS ("
        "  SELECT hk_code, trade_date, close, LAG(close) OVER (PARTITION BY hk_code ORDER BY trade_date) AS pc"
        "  FROM hk_stock_daily WHERE trade_date >= :s AND close > 0"
        ") SELECT trade_date, hk_code, (close / pc - 1) * 100 FROM w "
        "WHERE pc IS NOT NULL AND pc > 0 AND trade_date >= :s0",
        {"s": pct_start_h, "s0": latest_str.replace("-", "")},
        h_idx, is_hk=True,
    )

    # 临时表：有持仓基金集合（避免逐日 IN 大参数列表）
    session.execute(_text("CREATE TEMP TABLE IF NOT EXISTS tmp_drift_funds (ts_code TEXT PRIMARY KEY)"))
    session.execute(_text("DELETE FROM tmp_drift_funds"))
    session.execute(
        _text("INSERT INTO tmp_drift_funds (ts_code) VALUES (:c)"),
        [{"c": c} for c in fund_idx],
    )

    # 窗口起点前各基金最后一条净值（复权退化单位净值口径），作为环比基准
    prev_start = (latest_day - timedelta(days=365 + 60)).strftime("%Y-%m-%d")
    prev_v: dict[str, float] = {}
    for ts_code, _nd, v in session.execute(
        _text(
            "SELECT n.ts_code, MAX(n.nav_date), "
            "CASE WHEN n.adj_nav IS NOT NULL AND n.adj_nav > 0 THEN n.adj_nav ELSE n.unit_nav END "
            "FROM public_fund_nav n JOIN tmp_drift_funds f ON f.ts_code = n.ts_code "
            "WHERE n.nav_date >= :s AND n.nav_date < :e GROUP BY n.ts_code"
        ),
        {"s": prev_start, "e": start},
    ).all():
        if v is not None and float(v) > 0:
            prev_v[str(ts_code).strip()] = float(v)

    cnt = np.zeros(n_fund, dtype=np.int32)
    days_n = np.zeros(n_fund, dtype=np.int32)
    n_stock = n_a + len(h_idx)
    for i, d in enumerate(days):
        p_i = bisect.bisect_right(period_dates, datetime.strptime(d, "%Y-%m-%d").date()) - 1
        if p_i < 0:
            continue
        vec = np.full(n_stock, np.nan)
        s0, e0 = int(a_bounds[i]), int(a_bounds[i + 1])
        if e0 > s0:
            vec[a_col[s0:e0]] = a_pct[s0:e0]
        s1, e1 = int(h_bounds[i]), int(h_bounds[i + 1])
        if e1 > s1:
            vec[h_col[s1:e1]] = h_pct[s1:e1]
        mask = ~np.isnan(vec)
        est_pct = period_mats[p_i] @ np.where(mask, vec, 0.0)
        matched = period_mats[p_i] @ mask.astype(np.float64)
        wtot = period_wtot[p_i]
        nav_rows = session.execute(
            _text(
                "SELECT n.ts_code, "
                "CASE WHEN n.adj_nav IS NOT NULL AND n.adj_nav > 0 THEN n.adj_nav ELSE n.unit_nav END "
                "FROM public_fund_nav n JOIN tmp_drift_funds f ON f.ts_code = n.ts_code "
                "WHERE n.nav_date = :d"
            ),
            {"d": d},
        ).all()
        for ts_code, v in nav_rows:
            code = str(ts_code).strip()
            fi = fund_idx.get(code)
            if fi is None or v is None or float(v) <= 0:
                continue
            pv = prev_v.get(code)
            prev_v[code] = float(v)
            if not pv or pv <= 0:
                continue
            wt = float(wtot[fi])
            if wt <= 0 or wt > _NAV_DRIFT_MAX_WTOTAL:
                continue
            if float(matched[fi]) / wt < _NAV_DRIFT_MIN_COVERAGE:
                continue
            actual = (float(v) / pv - 1) * 100
            if abs(actual) > _NAV_DRIFT_MAX_ACTUAL:
                continue
            est = float(est_pct[fi])
            if abs(est) > _NAV_DRIFT_MAX_EST:
                continue
            days_n[fi] += 1
            if abs(actual - est) > _NAV_DRIFT_THRESHOLD:
                cnt[fi] += 1

    return {
        code: {"cnt": int(cnt[fi]), "days": int(days_n[fi])}
        for code, fi in fund_idx.items()
        if days_n[fi] > 0
    }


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
                {"symbol": sym, "name": _resolve_stock_name(sym),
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
    keyword: Optional[str] = Query(None, max_length=40, description="模糊搜索：基金代码/名称（不区分大小写，包含匹配）"),
):
    """全量基金净值总览（服务端分页 + 服务端排序，含近 1 月/3 月/6 月/1 年/3 年/今年来涨跌幅）。"""
    sort_key = sort_by if sort_by is not None else "chg_ytd"
    if sort_key not in _NAV_SORT_FIELDS:
        raise HTTPException(status_code=400, detail=f"非法排序字段: {sort_key}，可选 {sorted(_NAV_SORT_FIELDS)}")

    snapshot = load_latest_public_fund_snapshot(PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW)
    if snapshot is not None:
        snapshot_payload = snapshot.get("payload") or {}
        snapshot_records = snapshot_payload.get("records")
        if isinstance(snapshot_records, list):
            return _nav_overview_response(
                snapshot_records,
                str(snapshot_payload.get("nav_date") or snapshot.get("as_of_date") or ""),
                page=page,
                page_size=page_size,
                sort_key=sort_key,
                sort_order=sort_order,
                keyword=keyword,
            )

    db = DatabaseManager()
    # 先取最新净值日期查缓存（未命中才做全量涨跌幅计算，计算耗时数十秒）
    with db.get_session() as session:
        latest_day = session.query(func.max(PublicFundNav.nav_date)).scalar()
    if latest_day is None:
        raise HTTPException(status_code=404, detail="public_fund_nav 表无数据，请先回填净值")

    # 新鲜度检查：净值落后最近交易日则自动补数（异常不影响本次返回）
    try:
        _maybe_auto_backfill_nav(latest_day)
        with db.get_session() as session:
            latest_day = session.query(func.max(PublicFundNav.nav_date)).scalar() or latest_day
    except Exception as exc:
        logger.warning("基金净值新鲜度检查失败（跳过补数）: %s", exc)

    latest_day_str = latest_day.strftime("%Y-%m-%d") if hasattr(latest_day, "strftime") else str(latest_day)

    cache_key = latest_day_str
    cached = _NAV_CACHE.get(cache_key)
    if cached is not None and time.time() - cached[0] < _NAV_CACHE_TTL:
        records = list(cached[1])
        serve_date = latest_day_str
    else:
        # 过期兜底：取最近一次全量结果立即返回（可能稍旧），后台重建供下次使用
        stale_entry = None
        if _NAV_STALE:
            best_key = max(_NAV_STALE, key=lambda k: _NAV_STALE[k]["nav_date"])
            stale_entry = _NAV_STALE[best_key]
        if stale_entry is not None:
            records = list(stale_entry["records"])
            serve_date = stale_entry["nav_date"]
            _nav_rebuild_async(cache_key)
        else:
            with db.get_session() as session:
                _, records = _nav_records(session)
            _NAV_CACHE.clear()
            _NAV_CACHE[cache_key] = (time.time(), records)
            _NAV_STALE[cache_key] = {"nav_date": latest_day_str, "records": records}
            serve_date = latest_day_str

    # 收益漂移统计（近一年 |实际−估算|>2% 天数）：L1 内存缓存 → L2 fund_drift_stat 落库兜底；
    # 都未命中时触发后台重建（完成后落库），本次该列暂空
    drift_map: dict[str, dict[str, int]] = {}
    drift_cached = _NAV_DRIFT_CACHE.get(cache_key)
    if drift_cached is not None and time.time() - drift_cached[0] < _NAV_DRIFT_CACHE_TTL:
        drift_map = drift_cached[1]
    else:
        if _NAV_DRIFT_CACHE:
            drift_map = _NAV_DRIFT_CACHE[max(_NAV_DRIFT_CACHE)][1]  # key 即净值日，取最新
        else:
            db_map = _drift_load_db(cache_key)
            if db_map is not None:
                drift_map = db_map
                # 回填 L1，避免每次请求都读表；后续由异步重建刷新
                _NAV_DRIFT_CACHE[cache_key] = (time.time(), db_map)
        _nav_drift_rebuild_async(cache_key)

    # 综合评分（0-100）：近 1 年收益分位 ×60% + (100 − 漂移次数分位) ×40%。
    # 分位在全量基金内计算，不受关键词过滤影响；漂移未统计或参与天数不足的基金不给分。
    score_map = _nav_score_map(records, drift_map)
    enriched_records = []
    for rec in records:
        d = drift_map.get(rec.get("ts_code")) or {}
        enriched_records.append({
            **rec,
            "drift2_cnt": d.get("cnt"),
            "drift_days": d.get("days"),
            "score": score_map.get(rec.get("ts_code")),
        })
    return _nav_overview_response(
        enriched_records,
        serve_date,
        page=page,
        page_size=page_size,
        sort_key=sort_key,
        sort_order=sort_order,
        keyword=keyword,
    )

# ── 单只基金净值走势（基金全量展开行图表） ──────────────────────────


class FundNavHistoryItem(BaseModel):
    nav_date: str
    unit_nav: Optional[float] = None  # 单位净值
    accum_nav: Optional[float] = None  # 累计净值
    adj_nav: Optional[float] = None  # 复权净值（分红再投资口径）
    pct: Optional[float] = None  # 当日涨跌 %（复权净值环比，口径异常置空）


class FundNavHistoryResponse(BaseModel):
    ts_code: str
    latest_nav_date: str  # 该基金最新净值日期
    total: int
    items: List[FundNavHistoryItem]  # nav_date 升序


@router.get("/fund-nav-history", response_model=FundNavHistoryResponse)
def get_fund_nav_history(
    ts_code: str = Query(..., max_length=20, description="基金代码，如 001618.OF"),
    days: int = Query(750, ge=30, le=2000, description="取最近 N 条净值记录"),
):
    """单只基金净值走势：复权/累计/单位净值序列 + 当日涨跌（复权净值环比）。

    当日涨跌优先用复权净值环比（分红口径连续）；复权值缺失退化单位净值；
    单日超 ±21% 视为净值口径异常（份额折算/大额分红未复权），置 None。
    """
    db = DatabaseManager()
    with db.get_session() as session:
        rows = (
            session.query(
                PublicFundNav.nav_date,
                PublicFundNav.unit_nav,
                PublicFundNav.accum_nav,
                PublicFundNav.adj_nav,
            )
            .filter(PublicFundNav.ts_code == ts_code)
            .order_by(PublicFundNav.nav_date.desc())
            .limit(days)
            .all()
        )
    if not rows:
        raise HTTPException(status_code=404, detail=f"{ts_code} 在 public_fund_nav 中无净值记录")
    rows.reverse()  # 转升序

    def _fmt(d) -> str:
        return d.strftime("%Y-%m-%d") if hasattr(d, "strftime") else str(d)

    items: List[FundNavHistoryItem] = []
    prev_base: Optional[float] = None
    for nav_date, unit, accum, adj in rows:
        base = adj if (adj is not None and adj > 0) else (unit if unit is not None and unit > 0 else None)
        pct = None
        if base is not None and prev_base is not None and prev_base > 0:
            pct = round((base / prev_base - 1) * 100, 4)
            if abs(pct) > 21:  # 净值口径异常护栏（与持仓偏移同款）
                pct = None
        if base is not None:
            prev_base = base
        items.append(FundNavHistoryItem(
            nav_date=_fmt(nav_date),
            unit_nav=unit,
            accum_nav=accum,
            adj_nav=adj,
            pct=pct,
        ))
    return FundNavHistoryResponse(ts_code=ts_code, latest_nav_date=_fmt(rows[-1][0]), total=len(items), items=items)


# ── 持仓偏移视图（最新披露持仓估算收益 vs 实际当日净值收益） ──────────────────


class PublicFundNavDevItem(BaseModel):
    rank: int
    ts_code: str
    name: Optional[str] = None
    fund_type: Optional[str] = None
    management: Optional[str] = None
    nav_date: Optional[str] = None
    est_ret: Optional[float] = None  # 持仓估算收益 %（披露权重 × 个股当日涨跌）
    actual_ret: Optional[float] = None  # 实际当日收益 %（复权净值环比）
    deviation: Optional[float] = None  # 偏移 = 实际 − 估算（%）
    coverage: Optional[float] = None  # 持仓行情覆盖率 %（有当日涨跌的披露持仓权重占比）


class PublicFundNavDevResponse(BaseModel):
    nav_date: str  # 全市场最新净值日
    report_date: str  # 使用的持仓报告期
    total: int
    page: int
    page_size: int
    sort_by: str
    sort_order: str
    keyword: Optional[str] = None
    fund_count: int  # 参与统计的基金数（偏移可计算）
    excluded_count: int  # 未参与（净值缺失/覆盖率不足）
    tight_pct: Optional[float] = None  # 贴合（|偏移|≤0.3%）占比 %
    mild_pct: Optional[float] = None  # 轻度偏离（0.3%~1%）占比 %
    large_pct: Optional[float] = None  # 明显偏离（>1%）占比 %
    coverage_median: Optional[float] = None  # 持仓覆盖率中位数 %
    items: List[PublicFundNavDevItem]


class PublicFundNavDevScatterPoint(BaseModel):
    c: str  # 基金代码
    n: Optional[str] = None  # 名称
    t: Optional[str] = None  # 基金类型
    e: Optional[float] = None  # 估算收益 %
    a: Optional[float] = None  # 实际收益 %
    d: Optional[float] = None  # 偏移 %
    cov: Optional[float] = None  # 持仓覆盖率 %


class PublicFundNavDevScatterResponse(BaseModel):
    nav_date: str
    report_date: str
    fund_count: int  # 参与统计的基金数
    excluded_count: int  # 未参与
    points: List[PublicFundNavDevScatterPoint]


_NAV_DEV_CACHE: dict = {}  # key: (最新净值日, 报告期) → (时间戳, records, summary)
_NAV_DEV_CACHE_TTL = 1800  # 秒
_NAV_DEV_SORT_FIELDS = {"deviation", "est_ret", "actual_ret", "coverage"}


def _nav_deviation_records(session) -> tuple[str, str, list[dict], dict]:
    """按最新披露持仓计算每只基金当日「估算收益 vs 实际收益」偏移。

    口径：
    - 持仓：最新报告期（A/C 份额合并，任一份额披露的持仓按股票去重取最大占比）
    - 估算收益 = Σ 披露权重(占股票市值比%) × 个股当日涨跌幅%（A 股 stock_daily、港股 hk_stock_daily）
    - 实际收益 = 复权净值环比（adj_nav，分红口径正确）；净值滞后或复权值缺失则退化单位净值
    - 偏移 = 实际 − 估算；正=调仓/未披露持仓贡献收益，负=持仓已偏离披露状态
    """
    from sqlalchemy import text

    from src.storage import HkStockDaily, StockDaily

    latest_day = session.query(func.max(PublicFundNav.nav_date)).scalar()
    if latest_day is None:
        raise HTTPException(status_code=404, detail="public_fund_nav 表无数据，请先回填净值")
    report_day = session.query(func.max(PublicFundPortfolio.report_date)).scalar()
    if report_day is None:
        raise HTTPException(status_code=404, detail="public_fund_portfolio 表无持仓数据")

    # 个股当日/前一日收盘（取 ≤ 最新净值日的最近两个交易日），环比现算（pct_chg 可能未回填）
    # 注意：text() 裸 SQL 返回的 date/trade_date 为 str（SQLite 不做类型转换）
    day_rows = session.execute(
        text("SELECT DISTINCT date FROM stock_daily WHERE date <= :d ORDER BY date DESC LIMIT 2"),
        {"d": latest_day.strftime("%Y-%m-%d") if hasattr(latest_day, "strftime") else str(latest_day)},
    ).all()
    stock_days = [str(r[0]) for r in day_rows]  # 'YYYY-MM-DD'
    day_rows_hk = session.execute(
        text("SELECT DISTINCT trade_date FROM hk_stock_daily WHERE trade_date <= :d ORDER BY trade_date DESC LIMIT 2"),
        {"d": latest_day.strftime("%Y%m%d") if hasattr(latest_day, "strftime") else str(latest_day).replace("-", "")},
    ).all()
    hk_days = [str(r[0]) for r in day_rows_hk]  # 'YYYYMMDD'

    def _pct_maps() -> tuple[dict[str, dict[str, float]], dict[str, dict[str, float]]]:
        """{日期iso: {code: pct%}}，A股按 6 位代码、港股按 5 位代码。"""
        a_map: dict[str, dict[str, float]] = {}
        if stock_days:
            prev_a = {r[0]: r[1] for r in session.execute(
                text("SELECT code, close FROM stock_daily WHERE date = :d AND close > 0"), {"d": stock_days[1]}
            ).all()} if len(stock_days) > 1 else {}
            cur_a = {r[0]: r[1] for r in session.execute(
                text("SELECT code, close FROM stock_daily WHERE date = :d AND close > 0"), {"d": stock_days[0]}
            ).all()}
            for c, cur in cur_a.items():
                prev = prev_a.get(c)
                if prev:
                    a_map.setdefault(stock_days[0], {})[c] = (cur / prev - 1) * 100
        h_map: dict[str, dict[str, float]] = {}
        if hk_days:
            prev_h = {r[0]: r[1] for r in session.execute(
                text("SELECT hk_code, close FROM hk_stock_daily WHERE trade_date = :d AND close > 0"), {"d": hk_days[1]}
            ).all()} if len(hk_days) > 1 else {}
            cur_h = {r[0]: r[1] for r in session.execute(
                text("SELECT hk_code, close FROM hk_stock_daily WHERE trade_date = :d AND close > 0"), {"d": hk_days[0]}
            ).all()}
            for c, cur in cur_h.items():
                prev = prev_h.get(c)
                if prev:
                    iso = f"{hk_days[0][:4]}-{hk_days[0][4:6]}-{hk_days[0][6:]}"
                    h_map.setdefault(iso, {})[c] = (cur / prev - 1) * 100
        return a_map, h_map

    a_pcts, h_pcts = _pct_maps()

    # 存续基金（份额合并）→ 份额代码映射
    name_expr = func.coalesce(PublicFund.pre_name, PublicFund.name)
    share_map: dict[str, tuple[str, dict]] = {}
    for ts_code, nm, ftype, mgmt, share_codes in session.query(
        PublicFund.ts_code, name_expr, PublicFund.fund_type, PublicFund.management, PublicFund.share_codes
    ).all():
        meta = {"name": nm, "fund_type": ftype, "management": mgmt}
        main = str(ts_code).strip()
        share_map[main] = (main, meta)
        try:
            import json as _json

            for c in (str(x).strip() for x in (_json.loads(share_codes) if share_codes else [])):
                if c:
                    share_map[c] = (main, meta)
        except Exception:
            pass

    # 最新报告期全量持仓 → 按主代码归并（同股票去重取最大占比）
    holdings: dict[str, dict[str, float]] = {}
    port_rows = session.query(
        PublicFundPortfolio.fund_ts_code, PublicFundPortfolio.symbol, PublicFundPortfolio.stk_mkv_ratio
    ).filter(PublicFundPortfolio.report_date == report_day).all()
    for fund_code, symbol, ratio in port_rows:
        mapped = share_map.get(str(fund_ts_code := str(fund_code).strip()))
        if mapped is None:
            continue
        main = mapped[0]
        sym = str(symbol).strip()
        w = float(ratio) if ratio is not None else 0.0
        prev = holdings.setdefault(main, {})
        if w > prev.get(sym, 0.0):
            prev[sym] = w

    # 各基金最新两条净值（复权优先）：支持净值滞后一天的基金用其自身净值日对应行情
    win_start = (latest_day - timedelta(days=10)).strftime("%Y-%m-%d")
    nav_rows = session.execute(
        text(
            "SELECT ts_code, nav_date, adj_nav, unit_nav FROM public_fund_nav "
            "WHERE nav_date > :s ORDER BY ts_code, nav_date"
        ),
        {"s": win_start},
    ).all()
    latest_navs: dict[str, list[tuple[str, float | None, float | None]]] = {}
    for ts_code, nd, adj, unit in nav_rows:
        latest_navs.setdefault(str(ts_code).strip(), []).append(
            (nd.strftime("%Y-%m-%d") if hasattr(nd, "strftime") else str(nd),
             float(adj) if adj is not None else None, float(unit) if unit is not None else None)
        )
    # 每只基金只保留最后两条
    latest_navs = {k: v[-2:] for k, v in latest_navs.items()}
    latest_day_str = latest_day.strftime("%Y-%m-%d")

    def _pct_of(sym: str, day_iso: str) -> float | None:
        c = sym.split(".")[0].strip()
        if sym.endswith(".HK"):
            return h_pcts.get(day_iso, {}).get(c)
        return a_pcts.get(day_iso, {}).get(c)

    records: list[dict] = []
    excluded = 0
    for main, weights in holdings.items():
        meta = share_map.get(main)
        if meta is None:
            continue
        meta = meta[1]
        navs = latest_navs.get(main)
        # 只统计净值已更新到全市场最新日的基金（滞后基金的实际收益与行情日错位，不可比）
        if not navs or len(navs) < 2 or navs[-1][0] != latest_day_str:
            excluded += 1
            continue
        cur_v, base_v = navs[-1], navs[-2]

        def _val(v: tuple[str, float | None, float | None]) -> float | None:
            # 复权净值优先（分红口径正确），缺失退化单位净值
            if v[1] is not None and v[1] > 0:
                return v[1]
            if v[2] is not None and v[2] > 0:
                return v[2]
            return None

        cur, base = _val(cur_v), _val(base_v)
        if not cur or not base:
            excluded += 1
            continue
        actual_ret = (cur / base - 1) * 100
        # 实际收益护栏：单日超 ±21% 为净值口径异常（份额折算/大额分红未复权等）
        if abs(actual_ret) > 21:
            excluded += 1
            continue
        day_key = stock_days[0] if stock_days else None
        est = 0.0
        w_matched = 0.0
        w_total = 0.0
        for sym, w in weights.items():
            w_total += w
            pct = _pct_of(sym, day_key) if day_key else None
            if pct is None:
                continue
            w_matched += w
            est += w / 100 * pct / 100
        est *= 100
        coverage = (w_matched / w_total * 100) if w_total > 0 else 0.0
        # 数据异常护栏：披露权重合计应 ≤100%（>105% 为联接基金穿透折算等坏数据）；
        # 单日估算收益超 ±25% 物理上不可能（各板块涨跌停最大 ±20%）
        if w_total > 105 or w_total <= 0 or abs(est) > 25:
            excluded += 1
            continue
        if coverage < 50:  # 行情覆盖不足（大量停牌/未上市/缺数据），估算不可信
            excluded += 1
            continue
        records.append({
            "ts_code": main,
            "name": meta.get("name"),
            "fund_type": meta.get("fund_type"),
            "management": meta.get("management"),
            "nav_date": navs[-1][0],
            "est_ret": round(est, 2),
            "actual_ret": round(actual_ret, 2),
            "deviation": round(actual_ret - est, 2),
            "coverage": round(coverage, 1),
        })

    devs = sorted(abs(r["deviation"]) for r in records)
    n = len(records)

    def _median(vals: list[float]) -> Optional[float]:
        if not vals:
            return None
        m = len(vals) // 2
        return round(vals[m] if len(vals) % 2 else (vals[m - 1] + vals[m]) / 2, 1)

    summary = {
        "fund_count": n,
        "excluded_count": excluded,
        "tight_pct": round(sum(1 for d in devs if d <= 0.3) / n * 100, 1) if n else None,
        "mild_pct": round(sum(1 for d in devs if 0.3 < d <= 1.0) / n * 100, 1) if n else None,
        "large_pct": round(sum(1 for d in devs if d > 1.0) / n * 100, 1) if n else None,
        "coverage_median": _median(sorted(r["coverage"] for r in records)),
    }
    report_str = report_day.strftime("%Y-%m-%d") if hasattr(report_day, "strftime") else str(report_day)
    return latest_day_str, report_str, records, summary


def _nav_deviation_response(
    records: list[dict],
    summary: dict,
    nav_date: str,
    report_date: str,
    *,
    page: int,
    page_size: int,
    sort_key: str,
    sort_order: str,
    keyword: Optional[str],
) -> PublicFundNavDevResponse:
    """对池化后的持仓偏移记录做筛选、排序和分页。"""
    records = list(records)
    kw = (keyword or "").strip().lower()
    if kw:
        records = [
            r for r in records
            if kw in (r.get("ts_code") or "").lower() or _kw_match_pinyin(kw, r.get("name"))
        ]
    reverse = sort_order != "asc"

    if sort_key == "deviation":
        records.sort(key=lambda r: abs(r.get("deviation") or 0.0), reverse=reverse)
    else:
        def _skey(v):
            if v is None:
                return float("-inf") if reverse else float("inf")
            return v
        records.sort(key=lambda r: _skey(r.get(sort_key)), reverse=reverse)

    start = (page - 1) * page_size
    allowed = set(PublicFundNavDevItem.model_fields) - {"rank"}
    items = [
        PublicFundNavDevItem(
            rank=start + i,
            **{k: v for k, v in rec.items() if k in allowed},
        )
        for i, rec in enumerate(records[start:start + page_size], 1)
    ]
    return PublicFundNavDevResponse(
        nav_date=nav_date,
        report_date=report_date,
        total=len(records),
        page=page,
        page_size=page_size,
        sort_by=sort_key,
        sort_order=sort_order,
        keyword=kw or None,
        **summary,
        items=items,
    )


def _nav_deviation_scatter_response(
    records: list[dict],
    summary: dict,
    nav_date: str,
    report_date: str,
) -> PublicFundNavDevScatterResponse:
    points = [
        PublicFundNavDevScatterPoint(
            c=r.get("ts_code"),
            n=r.get("name"),
            t=r.get("fund_type"),
            e=r.get("est_ret"),
            a=r.get("actual_ret"),
            d=r.get("deviation"),
            cov=r.get("coverage"),
        )
        for r in records
    ]
    return PublicFundNavDevScatterResponse(
        nav_date=nav_date,
        report_date=report_date,
        fund_count=summary.get("fund_count", 0),
        excluded_count=summary.get("excluded_count", 0),
        points=points,
    )


@router.get("/nav-deviation", response_model=PublicFundNavDevResponse)
def get_nav_deviation(
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(50, ge=1, le=200, description="每页条数"),
    sort_by: Optional[str] = Query(None, description=f"排序字段: {sorted(_NAV_DEV_SORT_FIELDS)}，默认 deviation（绝对值大在前）"),
    sort_order: str = Query("desc", pattern="^(asc|desc)$", description="排序方向"),
    keyword: Optional[str] = Query(None, max_length=40, description="模糊搜索：基金代码/名称（不区分大小写，包含匹配）"),
):
    """持仓偏移总览：最新披露持仓估算收益 vs 实际当日净值收益（服务端分页/排序/搜索）。"""
    sort_key = sort_by if sort_by is not None else "deviation"
    if sort_key not in _NAV_DEV_SORT_FIELDS:
        raise HTTPException(status_code=400, detail=f"非法排序字段: {sort_key}，可选 {sorted(_NAV_DEV_SORT_FIELDS)}")

    snapshot = load_latest_public_fund_snapshot(PUBLIC_FUND_SNAPSHOT_NAV_DEVIATION)
    if snapshot is not None:
        snapshot_payload = snapshot.get("payload") or {}
        snapshot_records = snapshot_payload.get("records")
        snapshot_summary = snapshot_payload.get("summary")
        if isinstance(snapshot_records, list) and isinstance(snapshot_summary, dict):
            return _nav_deviation_response(
                snapshot_records,
                snapshot_summary,
                str(snapshot_payload.get("nav_date") or snapshot.get("as_of_date") or ""),
                str(snapshot_payload.get("report_date") or ""),
                page=page,
                page_size=page_size,
                sort_key=sort_key,
                sort_order=sort_order,
                keyword=keyword,
            )

    db = DatabaseManager()
    with db.get_session() as session:
        latest_day = session.query(func.max(PublicFundNav.nav_date)).scalar()
        report_day = session.query(func.max(PublicFundPortfolio.report_date)).scalar()
    if latest_day is None or report_day is None:
        raise HTTPException(status_code=404, detail="净值或持仓表无数据")

    latest_str = latest_day.strftime("%Y-%m-%d")
    report_str = report_day.strftime("%Y-%m-%d") if hasattr(report_day, "strftime") else str(report_day)
    cache_key = (latest_str, report_str)
    cached = _NAV_DEV_CACHE.get(cache_key)
    if cached is not None and time.time() - cached[0] < _NAV_DEV_CACHE_TTL:
        records, summary = cached[1], cached[2]
    else:
        with db.get_session() as session:
            _, _, records, summary = _nav_deviation_records(session)
        _NAV_DEV_CACHE.clear()
        _NAV_DEV_CACHE[cache_key] = (time.time(), records, summary)

    return _nav_deviation_response(
        records,
        summary,
        latest_str,
        report_str,
        page=page,
        page_size=page_size,
        sort_key=sort_key,
        sort_order=sort_order,
        keyword=keyword,
    )


@router.get("/nav-deviation-scatter", response_model=PublicFundNavDevScatterResponse)
def get_nav_deviation_scatter():
    """持仓偏移散点全量点集（估算 vs 实际），供基金全量视图散点图。与 /nav-deviation 共用快照。"""
    snapshot = load_latest_public_fund_snapshot(PUBLIC_FUND_SNAPSHOT_NAV_DEVIATION)
    if snapshot is not None:
        snapshot_payload = snapshot.get("payload") or {}
        snapshot_records = snapshot_payload.get("records")
        snapshot_summary = snapshot_payload.get("summary")
        if isinstance(snapshot_records, list) and isinstance(snapshot_summary, dict):
            return _nav_deviation_scatter_response(
                snapshot_records,
                snapshot_summary,
                str(snapshot_payload.get("nav_date") or snapshot.get("as_of_date") or ""),
                str(snapshot_payload.get("report_date") or ""),
            )

    db = DatabaseManager()
    with db.get_session() as session:
        latest_day = session.query(func.max(PublicFundNav.nav_date)).scalar()
        report_day = session.query(func.max(PublicFundPortfolio.report_date)).scalar()
    if latest_day is None or report_day is None:
        raise HTTPException(status_code=404, detail="净值或持仓表无数据")

    latest_str = latest_day.strftime("%Y-%m-%d")
    report_str = report_day.strftime("%Y-%m-%d") if hasattr(report_day, "strftime") else str(report_day)
    cache_key = (latest_str, report_str)
    cached = _NAV_DEV_CACHE.get(cache_key)
    if cached is not None and time.time() - cached[0] < _NAV_DEV_CACHE_TTL:
        records, summary = cached[1], cached[2]
    else:
        with db.get_session() as session:
            _, _, records, summary = _nav_deviation_records(session)
        _NAV_DEV_CACHE.clear()
        _NAV_DEV_CACHE[cache_key] = (time.time(), records, summary)

    return _nav_deviation_scatter_response(records, summary, latest_str, report_str)
