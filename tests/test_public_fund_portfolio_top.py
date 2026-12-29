# -*- coding: utf-8 -*-
"""Regression tests: 公募「个股全量」仅展示 A 股，不返回港股。"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

import api.v1.endpoints.market as market_endpoint
import api.v1.endpoints.public_fund as public_fund
from src.storage import Base, PublicFundPortfolio, ThsIndustryMap

_CURRENT = date(2026, 9, 30)
_PREV = date(2026, 6, 30)


class _FakeDB:
    def __init__(self, engine):
        self._session_factory = sessionmaker(bind=engine)

    @contextmanager
    def get_session(self):
        with self._session_factory() as session:
            yield session


def _setup_db(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'portfolio_top.db'}")
    Base.metadata.create_all(
        engine,
        tables=[PublicFundPortfolio.__table__, ThsIndustryMap.__table__],
    )
    holding_rows = [
        # 当前期 A 股
        ("F1", "600519.SH", _CURRENT, 1000.0, 5.0),
        ("F2", "600519.SH", _CURRENT, 400.0, 4.0),
        ("F1", "000001.SZ", _CURRENT, 500.0, 2.5),
        ("F1", "000700.SZ", _CURRENT, 100.0, 1.0),
        # 当前期港股：.HK 后缀、HK 前缀、另一个 .HK 后缀
        ("F1", "00700.HK", _CURRENT, 5000.0, 10.0),
        ("F1", "HK00700", _CURRENT, 10.0, 1.0),
        ("F1", "09988.HK", _CURRENT, 3000.0, 8.0),
        # 上期同时包含 A 股和港股
        ("F1", "600519.SH", _PREV, 1000.0, 5.0),
        ("F1", "00700.HK", _PREV, 3000.0, 8.0),
        ("F2", "HK00700", _PREV, 10.0, 1.0),
    ]
    with engine.begin() as conn:
        for fund, symbol, report_day, mkv, ratio in holding_rows:
            conn.execute(
                text(
                    "INSERT INTO public_fund_portfolio "
                    "(fund_ts_code, symbol, report_date, mkv, stk_mkv_ratio) "
                    "VALUES (:fund, :symbol, :report_day, :mkv, :ratio)"
                ),
                {
                    "fund": fund,
                    "symbol": symbol,
                    "report_day": report_day,
                    "mkv": mkv,
                    "ratio": ratio,
                },
            )
        conn.execute(
            text("INSERT INTO ths_industry_map (stock_code, industry_name) VALUES (:code, :name)"),
            [
                {"code": "600519", "name": "食品饮料"},
                {"code": "000858", "name": "食品饮料"},
                {"code": "000001", "name": "银行"},
                {"code": "000700", "name": "汽车零部件"},
                {"code": "000002", "name": "房地产"},
            ],
        )

    kdj = {
        "600519": {"score": 80, "rating": "积极参与", "trend_score": 70, "opportunity_score": 85, "overheat_score": 10},
        "000001": {"score": 65, "rating": "逢低布局", "trend_score": 60, "opportunity_score": 70, "overheat_score": 20},
        "000700": {"score": 55, "rating": "观望", "trend_score": 50, "opportunity_score": 60, "overheat_score": 30},
        "000002": {"score": 45, "rating": "谨慎防御", "trend_score": 40, "opportunity_score": 50, "overheat_score": 40},
        # KDJ 表也有历史遗留的港股代码：裸 5 位与 HK 前缀两种形态
        "00700": {"score": 90, "rating": "积极参与", "trend_score": 90, "opportunity_score": 90, "overheat_score": 0},
        "HK00700": {"score": 90, "rating": "积极参与", "trend_score": 90, "opportunity_score": 90, "overheat_score": 0},
        "09988": {"score": 85, "rating": "积极参与", "trend_score": 80, "opportunity_score": 90, "overheat_score": 0},
        "HK09988": {"score": 85, "rating": "积极参与", "trend_score": 80, "opportunity_score": 90, "overheat_score": 0},
    }
    names = {
        "600519.SH": "贵州茅台",
        "000858": "五粮液",
        "000001.SZ": "平安银行",
        "000700.SZ": "模塑科技",
        "00700.HK": "腾讯控股",
        "HK00700": "腾讯控股",
        "09988.HK": "阿里巴巴-W",
        "000002": "万科A",
    }

    monkeypatch.setattr(public_fund, "DatabaseManager", lambda: _FakeDB(engine))
    monkeypatch.setattr(public_fund, "_latest_margin_maps", lambda session: (None, {}, {}))
    monkeypatch.setattr(public_fund, "_resolve_stock_name", lambda symbol: names.get(symbol))
    score_meta = {"date": "2026-09-30", "intraday": False, "as_of": None}
    monkeypatch.setattr(
        public_fund,
        "_latest_stock_kdj_snapshot",
        lambda include_intraday=False: (kdj, score_meta),
    )
    monkeypatch.setattr(public_fund, "_board_correlation_map", lambda: {})
    monkeypatch.setattr(public_fund, "_risk_tag_map", lambda: {})
    monkeypatch.setattr(market_endpoint, "load_stock_indicator_signals_batch", lambda db, codes: {})
    public_fund._TOP_CACHE.clear()
    public_fund._INDUSTRY_CACHE.clear()
    return engine


def _portfolio_top(**overrides):
    kwargs = {
        "page": 1,
        "page_size": 50,
        "period": _CURRENT.isoformat(),
        "sort_by": None,
        "sort_order": "desc",
        "keyword": None,
        "universe": "holdings",
        "risk_level": None,
    }
    kwargs.update(overrides)
    return public_fund.get_portfolio_top(**kwargs)


def _portfolio_industry(**overrides):
    kwargs = {
        "top_stocks": 0,
        "period": _CURRENT.isoformat(),
        "universe": "holdings",
    }
    kwargs.update(overrides)
    return public_fund.get_portfolio_industry(**kwargs)


def test_holdings_view_excludes_hk_but_keeps_counts_consistent(tmp_path, monkeypatch):
    _setup_db(tmp_path, monkeypatch)

    resp = _portfolio_top()

    # 4 条 A 股持仓明细（600519 两只基金）→ 3 只个股；3 条港股记录均不展示。
    assert resp.total_rows == 4
    assert resp.total_symbols == 3
    assert resp.stock_score_date == "2026-09-30"
    assert resp.stock_score_intraday is False
    assert [item.symbol for item in resp.items] == ["600519.SH", "000001.SZ", "000700.SZ"]
    assert all(not public_fund._is_hk_stock_symbol(item.symbol) for item in resp.items)

    # 个股环比只对比 A 股记录；占比仍以全部公募持仓（含港股）为分母。
    assert resp.items[0].mkv_change_pct == 40.0
    assert resp.items[0].share_pct == round(1400.0 / 10010.0 * 100, 3)


def test_all_market_adds_only_a_share_kdj_extras(tmp_path, monkeypatch):
    _setup_db(tmp_path, monkeypatch)

    resp = _portfolio_top(universe="all")

    assert resp.total_symbols == 4
    assert [item.symbol for item in resp.items] == ["600519.SH", "000001.SZ", "000700.SZ", "000002"]
    assert all(not public_fund._is_hk_stock_symbol(item.symbol) for item in resp.items)
    extra = next(item for item in resp.items if item.symbol == "000002")
    assert extra.fund_count == 0
    assert extra.kdj_score == 45


def test_keyword_search_does_not_reintroduce_hk(tmp_path, monkeypatch):
    _setup_db(tmp_path, monkeypatch)

    by_name = _portfolio_top(universe="all", keyword="腾讯")
    assert by_name.total_symbols == 0
    assert by_name.items == []

    by_code = _portfolio_top(universe="holdings", keyword="00700")
    assert by_code.total_symbols == 1
    assert [item.symbol for item in by_code.items] == ["000700.SZ"]


@pytest.mark.parametrize("symbol", ["00700", "0700", "HK00700", "hk00700", "00700.HK", "0700.hk"])
def test_hk_symbol_detection(symbol):
    assert public_fund._is_hk_stock_symbol(symbol)


@pytest.mark.parametrize("symbol", ["600519.SH", "000001", "920493.BJ", "159915.SZ", ""])
def test_non_hk_symbol_detection(symbol):
    assert not public_fund._is_hk_stock_symbol(symbol)


def test_industry_all_universe_includes_all_mapped_stocks(tmp_path, monkeypatch):
    _setup_db(tmp_path, monkeypatch)

    holdings = _portfolio_industry(universe="holdings")
    all_market = _portfolio_industry(universe="all")
    holdings_by_ind = {item.industry: item for item in holdings.industries}
    all_by_ind = {item.industry: item for item in all_market.industries}

    # 持仓视角维持原样：只含当前持仓个股
    assert [s.symbol for s in holdings_by_ind["食品饮料"].top_stocks] == ["600519.SH"]
    assert "房地产" not in holdings_by_ind

    # 全市场：已有行业补齐同行业未持仓个股；无持仓的行业也出现且包含其成分股
    food = all_by_ind["食品饮料"]
    assert [s.symbol for s in food.top_stocks] == ["600519.SH", "000858"]
    assert food.stock_count == 1  # 持仓个股数仍为基金持仓口径
    extra = next(s for s in food.top_stocks if s.symbol == "000858")
    assert extra.name == "五粮液"
    assert extra.fund_count == 0
    assert extra.total_mkv == 0.0
    assert extra.industry_share_pct == 0.0

    realestate = all_by_ind["房地产"]
    assert [s.symbol for s in realestate.top_stocks] == ["000002"]
    assert realestate.total_mkv == 0.0
    assert realestate.fund_count == 0
    assert realestate.stock_count == 0
    assert realestate.top_stocks[0].fund_count == 0
    assert realestate.top_stocks[0].total_mkv == 0.0
    assert realestate.top_stocks[0].industry_share_pct == 0.0

    # 行业级持仓口径和分类覆盖计数不随全市场展开改变
    assert all_market.total_mkv == holdings.total_mkv
    assert all_market.mapped_symbols == holdings.mapped_symbols == 3
    assert all_market.unmapped_symbols == holdings.unmapped_symbols == 3
    assert len(holdings.industries) == 4
    assert len(all_market.industries) == 5
    assert sum(len(item.top_stocks) for item in holdings.industries) == 6
    assert sum(len(item.top_stocks) for item in all_market.industries) == 8
