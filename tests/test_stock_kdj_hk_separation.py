# -*- coding: utf-8 -*-
"""A 股 / 港股 KDJ 分表读取与推荐合并回归。"""
from __future__ import annotations

from contextlib import contextmanager

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

import api.v1.endpoints.market as market_endpoint
import src.storage as storage
from src.stock_kdj import (
    compute_stock_kdj_signals,
    ensure_recommend_table,
    ensure_stock_kdj_table,
    load_recommend_snapshot,
    save_recommend_snapshot,
    write_stock_kdj_rows,
)

_LAST_DAY = "2026-12-29"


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


def _clear_caches() -> None:
    market_endpoint._STOCK_KDJ_CACHE.clear()
    market_endpoint._STOCK_KDJ_LATEST_CACHE.clear()
    market_endpoint._STOCK_KDJ_LATEST_INTRADAY_CACHE.clear()
    market_endpoint._STOCK_KDJ_UNIVERSE_CACHE.clear()
    market_endpoint._STOCK_SCORE_INPUTS_CACHE.clear()
    market_endpoint._STOCK_KDJ_RECOMMEND_CACHE.clear()


@pytest.fixture(autouse=True)
def _isolate_caches():
    _clear_caches()
    yield
    _clear_caches()


def _price_frame(days: int = 200) -> pd.DataFrame:
    dates = pd.bdate_range(end=_LAST_DAY, periods=days).strftime("%Y-%m-%d")
    base = 10.0 + np.arange(days) * 0.04 + np.sin(np.arange(days) / 5.0) * 0.25
    close = np.round(base, 2)
    return pd.DataFrame({
        "date": dates,
        "open": np.round(close - 0.05, 2),
        "high": np.round(close + 0.25, 2),
        "low": np.round(close - 0.25, 2),
        "close": close,
        "volume": np.full(days, 1_000_000.0) + np.arange(days),
    })


def _seed_a(conn, code: str, bars: pd.DataFrame) -> None:
    for row in bars.itertuples(index=False):
        conn.execute(text(
            "INSERT INTO stock_daily(code, date, open, high, low, close, volume) "
            "VALUES (:c, :d, :o, :h, :l, :cl, :v)"
        ), {
            "c": code, "d": row.date, "o": row.open, "h": row.high,
            "l": row.low, "cl": row.close, "v": row.volume,
        })


def _seed_hk(conn, code: str, bars: pd.DataFrame, name: str = "腾讯控股") -> None:
    for row in bars.itertuples(index=False):
        conn.execute(text(
            "INSERT INTO hk_stock_daily(hk_code, trade_date, open, close, high, low, volume) "
            "VALUES (:c, :d, :o, :cl, :h, :l, :v)"
        ), {
            "c": code, "d": row.date.replace("-", ""), "o": row.open,
            "cl": row.close, "h": row.high, "l": row.low, "v": row.volume,
        })
    conn.execute(text(
        "INSERT INTO hk_ggt_component(trade_date, hk_code, name) VALUES (:d, :c, :n)"
    ), {"d": _LAST_DAY.replace("-", ""), "c": code, "n": name})


def _create_hk_tables(conn) -> None:
    conn.execute(text(
        "CREATE TABLE hk_stock_daily("
        "hk_code TEXT, trade_date TEXT, open REAL, close REAL, high REAL, low REAL, volume REAL)"
    ))
    conn.execute(text(
        "CREATE TABLE hk_ggt_component(trade_date TEXT, hk_code TEXT, name TEXT)"
    ))


def test_a_share_kdj_compute_and_writer_exclude_hk(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'a_only.db'}")
    bars = _price_frame(40)
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE stock_daily("
            "code TEXT, date TEXT, open REAL, high REAL, low REAL, close REAL, volume REAL)"
        ))
        for code in ("600000", "920001", "HK00700", "00700.HK"):
            _seed_a(conn, code, bars)
        ensure_stock_kdj_table(conn)
        signals = compute_stock_kdj_signals(conn, bars["date"].iloc[0], bars["date"].iloc[-1])
        assert set(signals["code"]) == {"600000", "920001"}

        hk_copy = signals[signals["code"] == "600000"].copy()
        hk_copy["code"] = "HK00700"
        write_stock_kdj_rows(conn, pd.concat([signals, hk_copy], ignore_index=True))
        stored = {
            str(row[0]) for row in conn.execute(text("SELECT DISTINCT code FROM stock_kdj_daily"))
        }
        assert stored == {"600000", "920001"}


def test_single_hk_score_reads_hk_daily(monkeypatch, tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'hk_single.db'}")
    bars = _price_frame()
    with engine.begin() as conn:
        _create_hk_tables(conn)
        _seed_hk(conn, "00700", bars)
    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))

    resp = market_endpoint._get_stock_kdj_score_official("HK00700", 30)
    assert resp.code == "HK00700"
    assert resp.latest_date == _LAST_DAY
    assert len(resp.points) == 30
    assert resp.points[-1].date == _LAST_DAY


def test_latest_scores_append_hk_from_hk_daily(monkeypatch, tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'latest_hk.db'}")
    bars = _price_frame()
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE stock_daily("
            "code TEXT, date TEXT, open REAL, high REAL, low REAL, close REAL, volume REAL)"
        ))
        _seed_a(conn, "600000", bars)
        ensure_stock_kdj_table(conn)
        signals = compute_stock_kdj_signals(conn, bars["date"].iloc[0], bars["date"].iloc[-1])
        write_stock_kdj_rows(conn, signals)
        # 模拟历史遗留在 A 股表中的港股行：新读取逻辑应忽略它，只认 hk_stock_daily。
        conn.execute(text(
            "INSERT INTO stock_kdj_daily(code, date, close, k, d, j, over, under, "
            "bias20, dist_high60, dist_low60, up_streak, down_streak) "
            "VALUES ('HK99999', :d, 10, 50, 50, 50, 0, 0, 0, 0, 0, 0, 0)"
        ), {"d": _LAST_DAY})
        _create_hk_tables(conn)
        _seed_hk(conn, "00700", bars)
    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))

    resp = market_endpoint._get_stock_kdj_scores_latest_official(_FakeDB(engine), _LAST_DAY)
    codes = {item.code for item in resp.items}
    assert "600000" in codes
    assert "HK00700" in codes
    assert "HK99999" not in codes
    assert resp.total == len(resp.items)


def test_hk_recommendation_reads_hk_daily(monkeypatch, tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'hk_recommend.db'}")
    bars = _price_frame()
    with engine.begin() as conn:
        _create_hk_tables(conn)
        _seed_hk(conn, "00700", bars)
    monkeypatch.setattr(market_endpoint, "_recommend_rule_passes", lambda *args, **kwargs: True)

    items = market_endpoint._compute_hk_stock_kdj_recommend(
        _FakeDB(engine), _LAST_DAY, _LAST_DAY,
    )
    assert any(
        item.code == "HK00700" and item.name == "腾讯控股" and item.industry is None
        for item in items
    )


def test_recommendation_snapshot_keeps_only_a_shares(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'snapshot_a_only.db'}")
    with engine.begin() as conn:
        ensure_recommend_table(conn)
        saved = save_recommend_snapshot(conn, _LAST_DAY, [
            {
                "code": "600000", "name": "浦发银行", "industry": "银行",
                "score": 75, "rating": "积极参与", "risk_pct": 30.0, "opp_pct": 70.0,
                "risk_chg": 1.0, "opp_chg": -1.0, "close_rec": None,
            },
            {
                "code": "HK00700", "name": "腾讯控股", "industry": None,
                "score": 80, "rating": "积极参与", "risk_pct": 20.0, "opp_pct": 80.0,
                "risk_chg": 1.0, "opp_chg": -1.0, "close_rec": None,
            },
        ])
        assert saved == 1
        # 即使历史上已存在港股快照，读取也应只返回 A 股。
        conn.execute(text(
            "INSERT INTO stock_kdj_recommend_daily"
            "(trade_date, code, score, rating, risk_pct, opp_pct, risk_chg, opp_chg, created_at) "
            "VALUES (:d, 'HK00700', 80, '积极参与', 20, 80, 1, -1, '2026-12-29 20:00:00')"
        ), {"d": _LAST_DAY})
        rows = load_recommend_snapshot(conn, _LAST_DAY)
        assert [str(row["code"]) for row in rows] == ["600000"]


def test_recommend_endpoint_merges_dynamic_hk(monkeypatch, tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'recommend_merge.db'}")
    with engine.begin() as conn:
        ensure_recommend_table(conn)
    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))
    monkeypatch.setattr(market_endpoint, "_stock_kdj_incremental", lambda db: _LAST_DAY)
    monkeypatch.setattr(market_endpoint, "_fund_held_codes", lambda db: set())
    monkeypatch.setattr(market_endpoint, "_volume_ratio_map", lambda *args, **kwargs: {})
    a_item = market_endpoint.StockKdjRecommendItem(
        code="600000", name="浦发银行", industry="银行", score=55, rating="逢低布局",
        trend_score=62, opportunity_score=60, overheat_score=20,
        risk_pct=50.0, opp_pct=60.0, risk_chg=1.0, opp_chg=-1.0,
    )
    hk_item = market_endpoint.StockKdjRecommendItem(
        code="HK00700", name="腾讯控股", industry=None, score=80, rating="积极参与",
        trend_score=70, opportunity_score=80, overheat_score=10,
        risk_pct=30.0, opp_pct=75.0, risk_chg=2.0, opp_chg=-2.0,
    )
    monkeypatch.setattr(
        market_endpoint, "_compute_stock_kdj_recommend",
        lambda *args, **kwargs: (_LAST_DAY, _LAST_DAY, [a_item]),
    )
    monkeypatch.setattr(
        market_endpoint, "_compute_hk_stock_kdj_recommend",
        lambda *args, **kwargs: [hk_item],
    )

    resp = market_endpoint.get_stock_kdj_recommend(date=_LAST_DAY, limit=10)
    assert [item.code for item in resp.items] == ["HK00700", "600000"]
    with engine.begin() as conn:
        snap_codes = [
            str(row[0])
            for row in conn.execute(text("SELECT code FROM stock_kdj_recommend_daily"))
        ]
    assert snap_codes == ["600000"]


def test_volume_ratio_map_supports_a_and_hk(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'volume.db'}")
    dates = pd.bdate_range(end=_LAST_DAY, periods=8).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE stock_daily(code TEXT, date TEXT, volume REAL)"))
        conn.execute(text(
            "CREATE TABLE hk_stock_daily(hk_code TEXT, trade_date TEXT, volume REAL)"
        ))
        for i, d in enumerate(dates):
            conn.execute(text(
                "INSERT INTO stock_daily(code, date, volume) VALUES ('600000', :d, :v)"
            ), {"d": d, "v": 20.0 if i == len(dates) - 1 else 10.0})
            conn.execute(text(
                "INSERT INTO hk_stock_daily(hk_code, trade_date, volume) "
                "VALUES ('00700', :d, :v)"
            ), {"d": d.replace("-", ""), "v": 30.0 if i == len(dates) - 1 else 10.0})

    out = market_endpoint._volume_ratio_map(
        _FakeDB(engine), _LAST_DAY, ["600000", "HK00700"],
    )
    assert out["600000"] == 2.0
    assert out["HK00700"] == 3.0
