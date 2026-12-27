# -*- coding: utf-8 -*-
"""资金看板未完整交易日隐藏回归测试。

etf_share_size 分批入库时可能只有部分交易所/部分基金有 total_size；
宽基与行业主题看板（以及区间净流入排行）不得展示/使用该交易日。
"""
from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace

from sqlalchemy import create_engine, text

import api.v1.endpoints.market as market_endpoint
import src.storage as storage
from data_provider.tushare_fetcher import TushareFetcher

DATES = ["20261218", "20261221", "20261222", "20261223", "20261224", "20261225"]
INCOMPLETE_DAY = "20261225"
LAST_COMPLETE_DAY = "20261224"


class _Session:
    def __init__(self, conn):
        self._conn = conn

    def connection(self):
        return self._conn

    def commit(self):
        pass

    def close(self):
        pass


class _FakeDB:
    def __init__(self, engine):
        self.engine = engine

    @contextmanager
    def get_session(self):
        with self.engine.begin() as conn:
            yield _Session(conn)


def _clear_caches() -> None:
    market_endpoint._ETF_FLOW_CACHE.clear()
    market_endpoint._ETF_FLOW_RANK_CACHE.clear()
    market_endpoint._ETF_FLOW_INDICATOR_CACHE.clear()
    market_endpoint._ETF_TOP20_CACHE.clear()
    market_endpoint._ETF_THEME_BOARD_CACHE.clear()
    market_endpoint._ETF_THEME_RANK_CACHE.clear()


def _insert_fund(conn, code: str, name: str, date: str, size: float | None) -> None:
    conn.execute(text(
        "INSERT INTO etf_share_size_daily "
        "(ts_code, trade_date, etf_name, total_share, total_size, exchange) "
        "VALUES (:code, :date, :name, NULL, :size, 'SSE')"
    ), {"code": code, "name": name, "date": date, "size": size})


def _setup(monkeypatch, tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'etf_board.db'}")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE etf_share_size_daily("
            "ts_code TEXT NOT NULL, trade_date TEXT NOT NULL, etf_name TEXT, "
            "total_share REAL, total_size REAL, exchange TEXT, "
            "PRIMARY KEY (ts_code, trade_date))"
        ))
        conn.execute(text(
            "CREATE TABLE index_daily("
            "ts_code TEXT NOT NULL, trade_date TEXT NOT NULL, open REAL, high REAL, "
            "low REAL, close REAL, pre_close REAL, pct_chg REAL, vol REAL, amount REAL)"
        ))
        for i, d in enumerate(DATES):
            conn.execute(text(
                "INSERT INTO index_daily (ts_code, trade_date, close, pct_chg) "
                "VALUES ('000001.SH', :d, :c, 0.1)"
            ), {"d": d, "c": 3000.0 + i})
            for n in range(500):
                # 宽基与行业主题各 500 只；交易日总规模随日期递增便于区分
                base_size = 10000.0 + i * 10
                theme_size = 8000.0 + i * 10
                _insert_fund(conn, f"510{n:03d}.SH", f"300ETF{n}", d, base_size)
                # 最新交易日缺少 15 只行业主题基金规模（1.5%，低于旧的条数骤降阈值）
                missing = d == INCOMPLETE_DAY and n < 15
                _insert_fund(
                    conn, f"159{n:03d}.SZ", f"半导体ETF{n}", d,
                    None if missing else theme_size,
                )
    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))
    fake_fetcher = SimpleNamespace(_api=None)
    monkeypatch.setattr(
        TushareFetcher, "get_instance", classmethod(lambda cls: fake_fetcher)
    )
    _clear_caches()
    return engine


def _fill_incomplete_day(engine) -> None:
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE etf_share_size_daily SET total_size = 8050.0 "
            "WHERE trade_date = :d AND etf_name LIKE '半导体ETF%' AND total_size IS NULL"
        ), {"d": INCOMPLETE_DAY})


def test_theme_board_hides_incomplete_day_while_base_board_shows(monkeypatch, tmp_path):
    engine = _setup(monkeypatch, tmp_path)

    base = market_endpoint.get_etf_flow_board(days=5, indicator_date=None)
    theme = market_endpoint.get_etf_theme_board(days=5)

    base_dates = [r.date.replace("-", "") for r in base.rows]
    theme_dates = [r.date.replace("-", "") for r in theme.rows]
    # 缺失规模的是行业主题/QDII 基金，宽基自身数据完整，应继续展示 12-25
    assert INCOMPLETE_DAY in base_dates
    assert base_dates[0] == INCOMPLETE_DAY
    assert INCOMPLETE_DAY not in theme_dates
    assert theme_dates[0] == LAST_COMPLETE_DAY
    assert "数据未完整交易日已隐藏" not in base.note
    assert "数据未完整交易日已隐藏" in theme.note
    # 宽基指标日期正常到 12-25
    assert base.indicators is not None
    assert (base.indicators.latest_date or "").replace("-", "") == INCOMPLETE_DAY

    # QDII/行业主题规模补齐后，行业主题该交易日恢复展示（无需重启）
    _fill_incomplete_day(engine)
    _clear_caches()
    base_after = market_endpoint.get_etf_flow_board(days=5, indicator_date=None)
    theme_after = market_endpoint.get_etf_theme_board(days=5)
    assert INCOMPLETE_DAY in {r.date.replace("-", "") for r in base_after.rows}
    assert INCOMPLETE_DAY in {r.date.replace("-", "") for r in theme_after.rows}
    assert "数据未完整交易日已隐藏" not in base_after.note
    assert "数据未完整交易日已隐藏" not in theme_after.note


def test_ranks_fall_back_to_last_complete_day(monkeypatch, tmp_path):
    engine = _setup(monkeypatch, tmp_path)

    base_rank = market_endpoint.get_etf_flow_rank(period="5d")
    theme_rank = market_endpoint.get_etf_theme_rank(period="5d")

    assert base_rank.end_date == "2026-12-25"
    assert theme_rank.end_date == "2026-12-24"

    # QDII 补齐后行业主题排行也恢复到 12-25
    _fill_incomplete_day(engine)
    _clear_caches()
    assert market_endpoint.get_etf_flow_rank(period="5d").end_date == "2026-12-25"
    assert market_endpoint.get_etf_theme_rank(period="5d").end_date == "2026-12-25"


def test_incomplete_detection_flags_missing_exchange_and_ignores_tiny_missing():
    def row(date: str, code: str, size: float | None):
        return SimpleNamespace(trade_date=date, ts_code=code, total_size=size)

    # 正常日：1700 只基金完整；次日仅上交所 1000 只有规模 -> 必须判为未完整
    rows = [row("20261224", f"SH{i:04d}", 1000.0) for i in range(1000)]
    rows += [row("20261224", f"SZ{i:04d}", 1000.0) for i in range(700)]
    rows += [row("20261225", f"SH{i:04d}", 1000.0) for i in range(1000)]
    assert "20261225" in market_endpoint._etf_incomplete_dates(rows)

    # 少量零规模货币基金缺失（26/1700，规模占比极小）不应误判为未完整
    tiny = [row("20260828", f"SH{i:04d}", 10000.0) for i in range(1600)]
    tiny += [row("20260828", f"TZ{i:04d}", 1.0) for i in range(26)]
    tiny += [row("20260831", f"SH{i:04d}", 10000.0) for i in range(1600)]
    assert "20260831" not in market_endpoint._etf_incomplete_dates(tiny)

    # 数量占比约 2.4% 但缺失规模仅约 0.6%：零星小规模缺失，不隐藏整日
    minor = [row("20261224", f"SH{i:04d}", 2000.0) for i in range(1600)]
    minor += [row("20261224", f"SZ{i:04d}", 500.0) for i in range(40)]
    minor += [row("20261225", f"SH{i:04d}", 2000.0) for i in range(1600)]
    assert "20261225" not in market_endpoint._etf_incomplete_dates(minor)


def test_incomplete_detection_is_scoped_to_board_funds():
    def row(date: str, code: str, name: str, size: float | None):
        return SimpleNamespace(
            trade_date=date, ts_code=code, etf_name=name, total_size=size
        )

    def build(missing: str):
        rows = []
        for i in range(100):
            rows.append(row("20261224", f"510{i:03d}.SH", f"300ETF{i}", 1000.0))
            rows.append(row("20261224", f"159{i:03d}.SZ", f"半导体ETF{i}", 1000.0))
            base_size = None if missing == "base" and i < 20 else 1000.0
            theme_size = None if missing == "theme" and i < 20 else 1000.0
            rows.append(row("20261225", f"510{i:03d}.SH", f"300ETF{i}", base_size))
            rows.append(row("20261225", f"159{i:03d}.SZ", f"半导体ETF{i}", theme_size))
        return rows

    theme_missing = build("theme")
    assert "20261225" not in market_endpoint._etf_incomplete_dates(
        theme_missing, classifier=market_endpoint._etf_flow_classify
    )
    assert "20261225" in market_endpoint._etf_incomplete_dates(
        theme_missing, classifier=market_endpoint._etf_theme_classify
    )

    base_missing = build("base")
    assert "20261225" in market_endpoint._etf_incomplete_dates(
        base_missing, classifier=market_endpoint._etf_flow_classify
    )
    assert "20261225" not in market_endpoint._etf_incomplete_dates(
        base_missing, classifier=market_endpoint._etf_theme_classify
    )
