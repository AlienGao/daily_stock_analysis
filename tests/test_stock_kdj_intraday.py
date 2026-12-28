# -*- coding: utf-8 -*-
"""A 股技术评分盘中临时口径回归测试。"""

from __future__ import annotations

import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

import api.v1.endpoints.market as market_endpoint
import src.storage as storage

_TODAY = "2026-12-28"
_OFFICIAL_DAY = "2026-12-25"
_AS_OF = "2026-12-28 13:09:34"
_REALTIME_PRICES = {"600519": 18.0, "000001": 34.0}


class _Session:
    def __init__(self, conn):
        self._conn = conn

    def connection(self):
        return self._conn

    def commit(self):
        pass


class _FakeDB:
    def __init__(self, engine):
        self.engine = engine

    @contextmanager
    def get_session(self):
        with self.engine.begin() as conn:
            yield _Session(conn)


def _clear_score_caches():
    market_endpoint._STOCK_KDJ_CACHE.clear()
    market_endpoint._STOCK_KDJ_LATEST_CACHE.clear()
    market_endpoint._STOCK_KDJ_LATEST_INTRADAY_CACHE.clear()
    market_endpoint._STOCK_KDJ_UNIVERSE_CACHE.clear()
    market_endpoint._STOCK_KDJ_LATEST_LOCKS.clear()
    market_endpoint._STOCK_KDJ_PREWARMED_SIGNATURE = None
    market_endpoint._STOCK_KDJ_PREWARMED_INTRADAY_SIGNATURE = None
    market_endpoint._STOCK_SCORE_INPUTS_CACHE.clear()


def _setup_db(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'intraday_score.db'}")
    dates = pd.bdate_range(end=_OFFICIAL_DAY, periods=300).strftime("%Y-%m-%d").tolist()
    closes: dict[str, float] = {}
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE stock_daily(code TEXT, date TEXT, close REAL, high REAL, low REAL, volume REAL)"
        ))
        conn.execute(text(
            "CREATE TABLE realtime_spot("
            "code TEXT PRIMARY KEY, price REAL, high REAL, low REAL, open_price REAL, volume REAL,"
            " trade_date TEXT, updated_at TEXT)"
        ))
        for idx, code in enumerate(("600519", "000001", "000002")):
            for i, d in enumerate(dates):
                px = 20.0 + idx * 4.0 + math.sin(i / 9.0) * 2.0 + i * 0.01
                closes[code] = px
                conn.execute(
                    text(
                        "INSERT INTO stock_daily(code, date, close, high, low, volume) "
                        "VALUES (:c, :d, :cl, :h, :l, :v)"
                    ),
                    {"c": code, "d": d, "cl": px, "h": px + 0.3, "l": px - 0.3, "v": 1_000_000.0 + i},
                )
        for code, price in _REALTIME_PRICES.items():
            prev_close = closes[code]
            conn.execute(
                text(
                    "INSERT INTO realtime_spot("
                    "code, price, high, low, open_price, volume, trade_date, updated_at"
                    ") VALUES (:c, :p, :h, :l, :o, :v, :d, :ts)"
                ),
                {
                    "c": code,
                    "p": price,
                    "h": max(prev_close, price) * 1.01,
                    "l": min(prev_close, price) * 0.99,
                    "o": prev_close,
                    "v": 2_000_000.0,
                    "d": _TODAY,
                    "ts": _AS_OF,
                },
            )
    return engine


def _install(monkeypatch, engine, today: str = _TODAY):
    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))
    monkeypatch.setattr(market_endpoint, "_a_share_today_iso", lambda: today)
    _clear_score_caches()


def test_intraday_snapshot_switches_off_when_day_changes_or_daily_catches_up(tmp_path, monkeypatch):
    engine = _setup_db(tmp_path)
    db = _FakeDB(engine)
    _install(monkeypatch, engine)

    snapshot = market_endpoint._a_share_intraday_snapshot(db)
    assert snapshot is not None
    assert snapshot.trade_date == _TODAY
    assert snapshot.official_date == _OFFICIAL_DAY
    assert snapshot.as_of == _AS_OF
    assert set(snapshot.bars["code"]) == set(_REALTIME_PRICES)

    monkeypatch.setattr(market_endpoint, "_a_share_today_iso", lambda: "2026-12-29")
    assert market_endpoint._a_share_intraday_snapshot(db) is None

    monkeypatch.setattr(market_endpoint, "_a_share_today_iso", lambda: _TODAY)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO stock_daily(code, date, close, high, low, volume) "
            "VALUES ('600519', :d, 18.0, 18.2, 17.8, 2000000)"
        ), {"d": _TODAY})

    # 当日只落了一部分日线：评分日不能提前切换，继续使用最后一份实时快照。
    partial = market_endpoint._a_share_intraday_snapshot(db)
    assert partial is not None
    assert partial.official_date == _OFFICIAL_DAY
    partial_scores = market_endpoint.get_stock_kdj_scores_latest(include_intraday=True)
    assert partial_scores.latest_date == _TODAY
    assert partial_scores.is_intraday is True
    card = market_endpoint.get_stock_kdj_score(code="600519", days=750, include_intraday=True)
    partial_by_code = {item.code: item for item in partial_scores.items}
    assert card.latest_date == _TODAY
    assert card.is_intraday is True
    assert card.score == partial_by_code["600519"].score

    # 当日有效 A 股日线覆盖达标后，才切到正式日线口径。
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO stock_daily(code, date, close, high, low, volume) "
            "VALUES (:c, :d, :cl, :h, :l, 2000000)"
        ), [
            {"c": "000001", "d": _TODAY, "cl": 34.0, "h": 34.2, "l": 33.8},
            {"c": "000002", "d": _TODAY, "cl": 12.0, "h": 12.2, "l": 11.8},
        ])
    assert market_endpoint._a_share_intraday_snapshot(db) is None
    switched = market_endpoint.get_stock_kdj_scores_latest(include_intraday=True)
    assert switched.latest_date == _TODAY
    assert switched.is_intraday is False


def test_latest_scores_use_intraday_bars_and_keep_unscored_codes(tmp_path, monkeypatch):
    engine = _setup_db(tmp_path)
    _install(monkeypatch, engine)

    official = market_endpoint.get_stock_kdj_scores_latest(include_intraday=False)
    assert official.latest_date == _OFFICIAL_DAY
    assert official.is_intraday is False
    official_by_code = {item.code: item for item in official.items}
    assert set(_REALTIME_PRICES) | {"000002"} <= set(official_by_code)

    intraday = market_endpoint.get_stock_kdj_scores_latest(include_intraday=True)
    assert intraday.latest_date == _TODAY
    assert intraday.is_intraday is True
    assert intraday.as_of == _AS_OF
    by_code = {item.code: item for item in intraday.items}

    for code in _REALTIME_PRICES:
        item = by_code[code]
        assert item.score is not None
        assert item.trend_score is not None
        assert item.opportunity_score is not None
        assert item.overheat_score is not None
    assert by_code["000002"].score is None
    assert by_code["000002"].rating is None

    snap = market_endpoint._a_share_intraday_snapshot(_FakeDB(engine))
    signals, inputs = market_endpoint._compute_intraday_signal_inputs(_FakeDB(engine), snap)
    assert set(signals["code"]) == set(_REALTIME_PRICES)
    assert signals["date"].eq(_TODAY).all()
    assert set(inputs) == set(_REALTIME_PRICES)
    assert all(inputs[code]["trend_score"] is not None for code in _REALTIME_PRICES)
    assert intraday.total == 2
    assert official_by_code["600519"].score != by_code["600519"].score


def test_single_stock_score_appends_same_intraday_point_as_latest_list(tmp_path, monkeypatch):
    engine = _setup_db(tmp_path)
    _install(monkeypatch, engine)
    monkeypatch.setattr(market_endpoint, "_load_stock_indicator_signals", lambda db, code, end: None)

    official = market_endpoint.get_stock_kdj_score(code="600519", days=750, include_intraday=False)
    assert official.latest_date == _OFFICIAL_DAY
    assert official.is_intraday is False

    intraday = market_endpoint.get_stock_kdj_score(code="600519", days=750, include_intraday=True)
    assert intraday.latest_date == _TODAY
    assert intraday.is_intraday is True
    assert intraday.as_of == _AS_OF
    assert len(intraday.points) == len(official.points) + 1
    last = intraday.points[-1]
    assert last.date == _TODAY
    assert last.close == pytest.approx(_REALTIME_PRICES["600519"], abs=0.01)
    assert last.score is not None
    assert intraday.score == last.score

    latest = market_endpoint.get_stock_kdj_scores_latest(include_intraday=True)
    same = next(item for item in latest.items if item.code == "600519")
    assert (intraday.score, intraday.trend_score, intraday.opportunity_score, intraday.overheat_score) == (
        same.score, same.trend_score, same.opportunity_score, same.overheat_score
    )


def test_daily_coverage_requires_98_percent_of_recent_full_day(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'coverage.db'}")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE stock_daily(code TEXT, date TEXT)"))
        conn.execute(text("INSERT INTO stock_daily(code, date) VALUES (:c, :d)"), [
            {"c": f"{i:06d}", "d": _OFFICIAL_DAY} for i in range(100)
        ])
        conn.execute(text("INSERT INTO stock_daily(code, date) VALUES (:c, :d)"), [
            {"c": f"{i:06d}", "d": _TODAY} for i in range(97)
        ])
    with engine.connect() as conn:
        coverage = market_endpoint._a_share_daily_coverage(conn)
    assert coverage.latest_date == _TODAY
    assert coverage.is_complete is False
    assert coverage.latest_complete_date == _OFFICIAL_DAY
    assert coverage.current_count == 97

    with engine.begin() as conn:
        conn.execute(text("INSERT INTO stock_daily(code, date) VALUES ('000097', :d)"), {"d": _TODAY})
    with engine.connect() as conn:
        coverage = market_endpoint._a_share_daily_coverage(conn)
    assert coverage.is_complete is True
    assert coverage.latest_complete_date == _TODAY


def test_intraday_latest_does_not_rebuild_official_scores(tmp_path, monkeypatch):
    engine = _setup_db(tmp_path)
    _install(monkeypatch, engine)

    def fail_official(*args, **kwargs):
        raise AssertionError("intraday path must not rebuild full-market official scores")

    monkeypatch.setattr(market_endpoint, "_get_stock_kdj_scores_latest_official", fail_official)
    result = market_endpoint.get_stock_kdj_scores_latest(include_intraday=True)
    assert result.latest_date == _TODAY
    assert result.is_intraday is True


def test_latest_official_cold_calculation_is_single_flight(tmp_path, monkeypatch):
    engine = _setup_db(tmp_path)
    _install(monkeypatch, engine)
    market_endpoint._stock_kdj_incremental(_FakeDB(engine))
    _clear_score_caches()

    real_items = market_endpoint._stock_kdj_latest_items
    calls = []

    def slow_items(tail, score_inputs):
        calls.append(threading.get_ident())
        time.sleep(0.3)
        return real_items(tail, score_inputs)

    monkeypatch.setattr(market_endpoint, "_stock_kdj_latest_items", slow_items)
    barrier = threading.Barrier(3)

    def fetch():
        barrier.wait(timeout=5)
        return market_endpoint.get_stock_kdj_scores_latest(include_intraday=False)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(fetch) for _ in range(2)]
        barrier.wait(timeout=5)
        results = [future.result(timeout=10) for future in futures]

    assert len(calls) == 1
    assert all(result.latest_date == _OFFICIAL_DAY for result in results)


def test_prewarm_only_after_today_daily_coverage_is_complete(tmp_path, monkeypatch):
    engine = _setup_db(tmp_path)
    _install(monkeypatch, engine)
    monkeypatch.setattr(market_endpoint, "_a_share_is_after_close", lambda: False)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO stock_daily(code, date, close, high, low, volume) "
            "VALUES ('600519', :d, 18.0, 18.2, 17.8, 2000000)"
        ), {"d": _TODAY})

    assert market_endpoint.prewarm_stock_kdj_scores_cache() is False
    assert market_endpoint._STOCK_KDJ_LATEST_CACHE == {}

    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO stock_daily(code, date, close, high, low, volume) "
            "VALUES (:c, :d, :cl, :h, :l, 2000000)"
        ), [
            {"c": "000001", "d": _TODAY, "cl": 34.0, "h": 34.2, "l": 33.8},
            {"c": "000002", "d": _TODAY, "cl": 12.0, "h": 12.2, "l": 11.8},
        ])

    assert market_endpoint.prewarm_stock_kdj_scores_cache() is True
    cached = market_endpoint._STOCK_KDJ_LATEST_CACHE.get(_TODAY)
    assert cached is not None
    assert cached[1].latest_date == _TODAY
    assert cached[1].is_intraday is False
    assert market_endpoint.prewarm_stock_kdj_scores_cache() is False


def test_prewarm_last_snapshot_when_today_daily_is_incomplete(tmp_path, monkeypatch):
    engine = _setup_db(tmp_path)
    _install(monkeypatch, engine)
    monkeypatch.setattr(market_endpoint, "_a_share_is_after_close", lambda: True)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO stock_daily(code, date, close, high, low, volume) "
            "VALUES ('600519', :d, 18.0, 18.2, 17.8, 2000000)"
        ), {"d": _TODAY})

    assert market_endpoint.prewarm_stock_kdj_scores_cache() is True
    cached = market_endpoint._STOCK_KDJ_LATEST_INTRADAY_CACHE
    assert len(cached) == 1
    resp = next(iter(cached.values()))[1]
    assert resp.is_intraday is True
    assert resp.latest_date == _TODAY
    assert resp.as_of == _AS_OF
    assert market_endpoint.prewarm_stock_kdj_scores_cache() is False
