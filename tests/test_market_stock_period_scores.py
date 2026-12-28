# -*- coding: utf-8 -*-
"""机会风险叠加行情附带逐日技术评分（A 股 / 港股）。"""
from __future__ import annotations

from contextlib import contextmanager

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text

import api.v1.endpoints.market as market_endpoint
import src.storage as storage
from src.stock_kdj import (
    add_pctiles_and_score,
    compute_stock_kdj_signals_from_frame,
    write_stock_kdj_rows,
)
from src.technical_score import (
    SCORE_INDICATOR_KEYS,
    compute_technical_metrics,
    weighted_technical_score,
)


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


def _fake_db(monkeypatch, engine):
    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))


def _bars(days: int = 180) -> pd.DataFrame:
    dates = pd.bdate_range("2026-01-02", periods=days)
    base = 10 + np.arange(days) * 0.04 + np.sin(np.arange(days) / 4) * 0.35
    close = np.round(base, 2)
    return pd.DataFrame({
        "date": dates.strftime("%Y-%m-%d"),
        "close": close,
        "high": np.round(close + 0.25, 2),
        "low": np.round(close - 0.25, 2),
        "volume": np.full(days, 1_000_000.0),
    })


def _inputs_by_date(metrics: pd.DataFrame) -> dict[str, dict]:
    return {
        str(row.date)[:10]: {
            "flags": {key: bool(getattr(row, key)) for key in SCORE_INDICATOR_KEYS},
            "trend_score": int(row.trend_score),
            "overheat_score": int(row.overheat_score),
        }
        for row in metrics.itertuples(index=False)
    }


def _expected_score(signals: pd.DataFrame, metrics_frame: pd.DataFrame, day: str) -> int:
    scored = add_pctiles_and_score(signals, window=250)
    row = scored[scored["date"].astype(str).str[:10] == day].iloc[-1]
    metrics = compute_technical_metrics(metrics_frame)
    return weighted_technical_score(
        row["score"],
        _inputs_by_date(metrics).get(day),
    )


def test_a_stock_score_periods_uses_stored_kdj_and_daily_metrics(monkeypatch, tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'scores_a.db'}")
    bars = _bars()
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE stock_daily(code TEXT, date TEXT, close REAL, volume REAL)"
        ))
        for row in bars.itertuples(index=False):
            conn.execute(
                text("INSERT INTO stock_daily(code, date, close, volume) VALUES (:c, :d, :cl, :v)"),
                {"c": "600000", "d": row.date, "cl": row.close, "v": row.volume},
            )
        signals = compute_stock_kdj_signals_from_frame(
            bars.assign(code="600000")[["code", "date", "close", "high", "low"]]
        )
        write_stock_kdj_rows(conn, signals)
    _fake_db(monkeypatch, engine)

    scores = market_endpoint._stock_score_periods("A", "600000", bars["date"].iloc[-1])
    last_day = bars["date"].iloc[-1]
    assert scores
    assert all(0 <= v <= 100 for v in scores.values())
    expected = _expected_score(
        signals,
        bars[["date", "close", "volume"]],
        last_day,
    )
    assert scores[last_day] == expected


def test_hk_stock_score_periods_computes_daily_scores(monkeypatch, tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'scores_hk.db'}")
    bars = _bars()
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE hk_stock_daily("
            "hk_code TEXT, trade_date TEXT, close REAL, high REAL, low REAL, volume REAL)"
        ))
        for row in bars.itertuples(index=False):
            conn.execute(
                text(
                    "INSERT INTO hk_stock_daily(hk_code, trade_date, close, high, low, volume) "
                    "VALUES (:c, :d, :cl, :h, :l, :v)"
                ),
                {
                    "c": "00700", "d": row.date.replace("-", ""), "cl": row.close,
                    "h": row.high, "l": row.low, "v": row.volume,
                },
            )
    _fake_db(monkeypatch, engine)

    scores = market_endpoint._stock_score_periods("HK", "00700", bars["date"].iloc[-1])
    last_day = bars["date"].iloc[-1]
    assert scores
    assert all(0 <= v <= 100 for v in scores.values())
    price_frame = bars.assign(code="HK")
    signals = compute_stock_kdj_signals_from_frame(
        price_frame[["code", "date", "close", "high", "low"]]
    )
    assert scores[last_day] == _expected_score(
        signals,
        bars[["date", "close", "volume"]],
        last_day,
    )


def test_stock_period_series_only_computes_scores_when_requested(monkeypatch, tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'series.db'}")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE index_daily(ts_code TEXT, trade_date TEXT)"))
        conn.execute(text("CREATE TABLE stock_daily(code TEXT, date TEXT, close REAL)"))
        conn.execute(text("CREATE TABLE stock_adj_factor(code TEXT, trade_date TEXT, adj_factor REAL)"))
        for day in ("20260105", "20260106"):
            conn.execute(
                text("INSERT INTO index_daily(ts_code, trade_date) VALUES ('000001.SH', :d)"),
                {"d": day},
            )
        conn.execute(
            text("INSERT INTO stock_daily(code, date, close) VALUES ('600000', '2026-01-05', 10), ('600000', '2026-01-06', 11)")
        )
        conn.execute(
            text("INSERT INTO stock_adj_factor(code, trade_date, adj_factor) VALUES ('600000', '20260105', 1.0), ('600000', '20260106', 1.0)")
        )
    _fake_db(monkeypatch, engine)
    monkeypatch.setattr(
        market_endpoint, "_resolve_overlay_symbol",
        lambda code, market: ("A", str(code), "测试股份"),
    )
    calls: list[tuple[str, str, str]] = []

    def _scores(mkt: str, code: str, end: str):
        calls.append((mkt, code, end))
        return {"2026-01-05": 77}

    monkeypatch.setattr(market_endpoint, "_stock_score_periods", _scores)

    with_scores = market_endpoint.get_stock_period_series(
        code="600000", start="2026-01-05", end="2026-01-06", market="A", include_score=True,
    )
    assert [p.score for p in with_scores.points] == [77, None]
    assert calls == [("A", "600000", "2026-01-06")]

    without_scores = market_endpoint.get_stock_period_series(
        code="600000", start="2026-01-05", end="2026-01-06", market="A", include_score=False,
    )
    assert [p.score for p in without_scores.points] == [None, None]
    assert calls == [("A", "600000", "2026-01-06")]
