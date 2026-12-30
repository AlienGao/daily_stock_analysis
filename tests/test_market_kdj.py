# -*- coding: utf-8 -*-
"""全市场 KDJ / 市场风控曲线 / Top 榜：排除北交所与残缺日保护回归测试。"""
from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace

import pandas as pd
from sqlalchemy import create_engine, text

import api.v1.endpoints.market as market_endpoint
import src.storage as storage
from data_provider.tushare_fetcher import TushareFetcher
from src.market_kdj import (
    complete_market_kdj_dates,
    compute_industry_kdj_daily,
    compute_kdj_breadth,
    find_incomplete_kdj_dates,
    hs_a_share_filter,
    load_market_stock_counts,
    valid_ohlc_filter,
    write_kdj_rows,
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


def _setup_db(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'market.db'}")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE stock_daily("
            "code TEXT, date TEXT, open REAL, high REAL, low REAL, close REAL)"
        ))
    return engine


def _insert_daily(conn, dates, *, codes=None, price_fn=None, skip_last_for=()):
    codes = codes or [
        "600000", "000001", "300001",
        "920001", "830001", "600000.SH", "000001.SH", "HK0001",
    ]
    for code in codes:
        for i, d in enumerate(dates):
            if d == dates[-1] and code in skip_last_for:
                continue
            px = price_fn(code, i) if price_fn else float(10 + i * 0.5)
            conn.execute(text(
                "INSERT INTO stock_daily (code, date, open, high, low, close) "
                "VALUES (:c, :d, :o, :h, :l, :cl)"
            ), {"c": code, "d": d, "o": px, "h": px + 0.2, "l": px - 0.2, "cl": px})


def _install_fake_api(monkeypatch, dates):
    class _API:
        def index_daily(self, ts_code=None, **kwargs):
            return pd.DataFrame({
                "trade_date": [d.replace("-", "") for d in dates],
                "close": [3000.0 + i for i in range(len(dates))],
            })

    fake = SimpleNamespace(_api=_API())
    monkeypatch.setattr(TushareFetcher, "get_instance", classmethod(lambda cls: fake))


def _clear_market_caches():
    market_endpoint._KDJ_CACHE.clear()
    market_endpoint._IRC_CACHE.clear()
    market_endpoint._IRC_STOCK_M.clear()
    market_endpoint._IRC_MACD_KS.clear()


def test_hs_a_share_filter_excludes_bse_hk_index_and_suffix_duplicates(tmp_path):
    assert "NOT LIKE '92%'" in hs_a_share_filter()
    assert "s.code NOT LIKE '92%'" in hs_a_share_filter("s")

    engine = _setup_db(tmp_path)
    dates = pd.bdate_range("2025-01-01", periods=12).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        _insert_daily(conn, dates)

    with engine.begin() as conn:
        counts = load_market_stock_counts(conn, "2025-01-01")
        assert counts[dates[-1]] == 3  # 600000 / 000001 / 300001
        agg = compute_kdj_breadth(conn, "2024-11-01", dates[-1])

    assert agg["stock_n"].iloc[-1] == 3
    assert set(agg["stock_n"].unique()) == {3}


def test_valid_ohlc_filter_excludes_nonpositive_and_null_rows():
    assert valid_ohlc_filter() == "open > 0 AND high > 0 AND low > 0 AND close > 0"
    assert valid_ohlc_filter("d") == "d.open > 0 AND d.high > 0 AND d.low > 0 AND d.close > 0"


def test_compute_kdj_breadth_skips_suspended_dirty_rows(tmp_path):
    engine = _setup_db(tmp_path)
    dates = pd.bdate_range("2025-01-01", periods=12).strftime("%Y-%m-%d").tolist()

    def _stable_price(code, i):
        return 10.0 + 0.1 * (i % 2)

    with engine.begin() as conn:
        _insert_daily(conn, dates, codes=["600000", "000001"], price_fn=_stable_price)
        # 300001 前 11 日正常，最后一日落库停牌脏数据（OHLC=0，收盘价沿用前值）
        _insert_daily(conn, dates[:-1], codes=["300001"], price_fn=_stable_price)
        conn.execute(text(
            "INSERT INTO stock_daily (code, date, open, high, low, close) "
            "VALUES ('300001', :d, 0, 0, 0, 10.1)"
        ), {"d": dates[-1]})
        agg = compute_kdj_breadth(conn, "2024-11-01", dates[-1])

    assert agg.index[-1].strftime("%Y-%m-%d") == dates[-1]
    assert agg["stock_n"].iloc[-2] == 3
    # 停牌脏数据行被整行跳过，不进入当日有效样本
    assert agg["stock_n"].iloc[-1] == 2


def test_compute_industry_kdj_daily_skips_suspended_dirty_rows(tmp_path):
    engine = _setup_db(tmp_path)
    dates = pd.bdate_range("2025-01-01", periods=12).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE ths_industry_map(stock_code TEXT, industry_name TEXT)"
        ))
        for code in ("600000", "000001", "300001"):
            conn.execute(text(
                "INSERT INTO ths_industry_map VALUES (:c, '银行')"
            ), {"c": code})
        _insert_daily(conn, dates, codes=["600000", "000001"])
        _insert_daily(conn, dates[:-1], codes=["300001"])
        conn.execute(text(
            "INSERT INTO stock_daily (code, date, open, high, low, close) "
            "VALUES ('300001', :d, 0, 0, 0, 10.5)"
        ), {"d": dates[-1]})
        agg = compute_industry_kdj_daily(conn, "2024-11-01", dates[-1])

    bank = agg.loc["银行"]
    assert bank.index[-1].strftime("%Y-%m-%d") == dates[-1]
    assert bank["stock_n"].iloc[-2] == 3
    assert bank["stock_n"].iloc[-1] == 2


def test_complete_market_kdj_dates_rejects_partial_date_and_keeps_warmup_dates():
    counts = {
        "2026-12-23": 5213,
        "2026-12-24": 5215,
        "2026-12-25": 233,
    }
    assert complete_market_kdj_dates(["2026-12-24", "2026-12-25"], counts) == {"2026-12-24"}

    # 2023-01 初 KDJ 有效样本仅 587（9 日预热），原始股票数稳定，不应判为残缺
    early_counts = {"2023-01-03": 4930, "2023-01-04": 4931}
    assert complete_market_kdj_dates(["2023-01-03", "2023-01-04"], early_counts) == {
        "2023-01-03", "2023-01-04",
    }


def test_find_incomplete_kdj_dates_heals_low_sample_rows_only_when_raw_is_complete():
    rows = [
        ("2023-01-03", 587),
        ("2023-01-04", 587),
        ("2026-12-21", 5573),
        ("2026-12-22", 75),
        ("2026-12-24", 5571),
        ("2026-12-25", 233),
    ]
    raw = {
        "2023-01-03": 4930,
        "2023-01-04": 4931,
        "2026-12-21": 5212,
        "2026-12-22": 5213,
        "2026-12-24": 5215,
        "2026-12-25": 5217,
    }
    assert find_incomplete_kdj_dates(rows, raw) == {"2026-12-22", "2026-12-25"}

    # 原始行情本身还没补齐时，不触发无效重算
    raw_partial = dict(raw, **{"2026-12-25": 200})
    assert find_incomplete_kdj_dates(rows, raw_partial) == {"2026-12-22"}


def test_write_kdj_rows_skips_partial_date(tmp_path):
    engine = _setup_db(tmp_path)
    dates = pd.bdate_range("2025-01-01", periods=12).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        # 最后一日只落库 600000 一只（3 只沪深 A 股中的 1 只）
        _insert_daily(conn, dates, skip_last_for=("000001", "300001"))
    with engine.begin() as conn:
        agg = compute_kdj_breadth(conn, "2024-11-01", dates[-1])
        written = write_kdj_rows(conn, agg)
        saved_dates = {r[0] for r in conn.execute(text("SELECT date FROM market_kdj_daily")).fetchall()}
    assert written == 3
    assert dates[-1] not in saved_dates
    assert dates[-2] in saved_dates


def test_kdj_breadth_repairs_stale_partial_row(tmp_path, monkeypatch):
    engine = _setup_db(tmp_path)
    dates = pd.bdate_range("2026-12-01", periods=12).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        _insert_daily(conn, dates)
        agg = compute_kdj_breadth(conn, "2026-09-01", dates[-1])
        complete_rows = agg[agg.index < pd.Timestamp(dates[-1])]
        write_kdj_rows(conn, complete_rows, validate_complete=False)
        # 模拟盘中仅 1 只股票时写入的残缺 12/25 行
        conn.execute(text(
            "INSERT OR REPLACE INTO market_kdj_daily VALUES (:d, 99.0, 1.0, 1, 1, 1)"
        ), {"d": dates[-1]})

    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))
    _install_fake_api(monkeypatch, dates)
    _clear_market_caches()
    try:
        resp = market_endpoint.get_kdj_breadth(board="all")
    finally:
        _clear_market_caches()

    assert resp.latest_date == dates[-1]
    assert resp.stock_n == 3
    assert "不含北交所" in resp.note
    with engine.begin() as conn:
        row = conn.execute(text(
            "SELECT over_pct, stock_n FROM market_kdj_daily WHERE date = :d"
        ), {"d": dates[-1]}).fetchone()
    assert row[1] == 3
    assert row[0] != 99.0


def test_kdj_breadth_does_not_persist_incomplete_latest_date(tmp_path, monkeypatch):
    engine = _setup_db(tmp_path)
    dates = pd.bdate_range("2026-12-01", periods=12).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        _insert_daily(conn, dates[:-1])
        # 最新交易日 stock_daily 仅有一批不完整数据
        conn.execute(text(
            "INSERT INTO stock_daily (code, date, open, high, low, close) "
            "VALUES ('600000', :d, 99, 100, 98, 99)"
        ), {"d": dates[-1]})
        agg = compute_kdj_breadth(conn, "2026-09-01", dates[-2])
        write_kdj_rows(conn, agg, validate_complete=False)

    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))
    _install_fake_api(monkeypatch, dates)
    _clear_market_caches()
    try:
        resp = market_endpoint.get_kdj_breadth(board="all")
    finally:
        _clear_market_caches()

    assert resp.latest_date == dates[-2]
    with engine.begin() as conn:
        saved = {r[0] for r in conn.execute(text("SELECT date FROM market_kdj_daily")).fetchall()}
    assert dates[-1] not in saved


def test_top_movers_excludes_bse_and_suffix_duplicates(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'top.db'}")
    dates = pd.bdate_range("2026-11-02", periods=6).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE market_kdj_daily(date TEXT PRIMARY KEY, over_pct REAL, under_pct REAL,"
            " over_n INTEGER, under_n INTEGER, stock_n INTEGER)"
        ))
        conn.execute(text(
            "CREATE TABLE stock_daily(code TEXT, date TEXT, close REAL, high REAL, low REAL)"
        ))
        for i, d in enumerate(dates):
            conn.execute(text("INSERT INTO market_kdj_daily VALUES (:d, :o, 0, 1, 0, 1)"), {
                "d": d, "o": float(1 + i),
            })
            for code, last in (
                ("600000", 20.0), ("000001", 11.0),
                ("920001", 100.0), ("600000.SH", 90.0),
            ):
                conn.execute(text("INSERT INTO stock_daily VALUES (:c, :d, :cl, 0, 0)"), {
                    "c": code, "d": d, "cl": 10.0 + (last - 10.0) * i / (len(dates) - 1),
                })
        conn.execute(text("CREATE TABLE stock_adj_factor(code TEXT, trade_date TEXT, adj_factor REAL)"))
        conn.execute(text("CREATE TABLE realtime_spot(code TEXT, name TEXT, updated_at TEXT)"))
        conn.execute(text("CREATE TABLE hk_ggt_component(trade_date TEXT, hk_code TEXT, name TEXT)"))
        conn.execute(text("CREATE TABLE hk_stock_daily(hk_code TEXT, trade_date TEXT, close REAL)"))

    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))
    resp = market_endpoint.get_top_movers(
        start=dates[0], end=dates[-1], market="A", board="all", limit=10, hk_limit=0,
        min_seg_ratio=0.0,
    )
    codes = [it.code for it in resp.items]
    assert codes == ["600000", "000001"]
    assert all(c not in {"920001", "600000.SH"} for c in codes)


def test_index_risk_curve_excludes_bse_suffix_and_partial_latest_date(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'irc.db'}")
    dates = pd.bdate_range("2023-06-01", periods=30).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE index_daily(ts_code TEXT, trade_date TEXT, high REAL, low REAL, close REAL)"
        ))
        conn.execute(text(
            "INSERT INTO index_daily VALUES ('000001.SH', '20190101', 3000, 2900, 2950)"
        ))
        for i, d in enumerate(dates):
            conn.execute(text(
                "INSERT INTO index_daily VALUES ('000001.SH', :d, 3000, 2900, :cl)"
            ), {"d": d.replace("-", ""), "cl": 3000.0 + i})
        conn.execute(text(
            "CREATE TABLE stock_adj_factor(code TEXT, trade_date TEXT, adj_factor REAL, created_at TEXT)"
        ))
        conn.execute(text(
            "CREATE TABLE stock_daily(code TEXT, date TEXT, close REAL, high REAL, low REAL, updated_at TEXT)"
        ))
        for code, start_px, end_px in (
            ("600000", 10.0, 30.0),       # 沪深 A 股，上涨
            ("000001", 30.0, 10.0),       # 沪深 A 股，下跌
            ("920001", 10.0, 100.0),      # 北交所，不应计入
            ("600000.SH", 10.0, 30.0),    # 后缀重复行，不应计入
        ):
            for i, d in enumerate(dates):
                px = start_px + (end_px - start_px) * i / (len(dates) - 1)
                # 最后一交易日仅为盘中残缺数据：只保留一只上涨的沪深 A 股与北交所
                if d == dates[-1] and code not in ("600000", "920001"):
                    continue
                conn.execute(text(
                    "INSERT INTO stock_daily(code, date, close, high, low, updated_at) "
                    "VALUES (:c, :d, :cl, 0, 0, :u)"
                ), {
                    "c": code, "d": d, "cl": px, "u": "2023-07-14 18:00:00",
                })

    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))
    _clear_market_caches()
    try:
        resp = market_endpoint.get_index_risk_curve()
    finally:
        _clear_market_caches()

    assert "不含北交所" in resp.risk_note
    assert "不含北交所" in resp.out_note
    last = resp.points[-1]
    prev = resp.points[-2]
    assert last.date == dates[-1]
    # 残缺末日不应按单只上涨股算出 100%，应沿用前一完整交易日
    assert last.risk == prev.risk
    assert last.risk != 100.0


def test_index_risk_curve_invalidates_cache_when_adj_factors_arrive(tmp_path, monkeypatch):
    """日线已落库但当日复权因子晚到时，不能沿用缺少复权因子的中间结果。"""
    engine = create_engine(f"sqlite:///{tmp_path / 'irc-adj-cache.db'}")
    dates = pd.bdate_range("2023-06-01", periods=30).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE index_daily(ts_code TEXT, trade_date TEXT, high REAL, low REAL, close REAL)"
        ))
        conn.execute(text(
            "INSERT INTO index_daily VALUES ('000001.SH', '20190101', 3000, 2900, 2950)"
        ))
        for i, d in enumerate(dates):
            conn.execute(text(
                "INSERT INTO index_daily VALUES ('000001.SH', :d, 3000, 2900, :cl)"
            ), {"d": d.replace("-", ""), "cl": 3000.0 + i})
        conn.execute(text(
            "CREATE TABLE stock_adj_factor(code TEXT, trade_date TEXT, adj_factor REAL, created_at TEXT)"
        ))
        conn.execute(text(
            "CREATE TABLE stock_daily(code TEXT, date TEXT, close REAL, high REAL, low REAL, updated_at TEXT)"
        ))
        for code in ("600000", "000001", "300001"):
            for d in dates:
                conn.execute(text(
                    "INSERT INTO stock_daily(code, date, close, high, low, updated_at) "
                    "VALUES (:c, :d, 10, 0, 0, :u)"
                ), {"c": code, "d": d, "u": "2023-07-14 18:00:00"})
                if d != dates[-1]:
                    conn.execute(text(
                        "INSERT INTO stock_adj_factor VALUES (:c, :d, 1.0, :u)"
                    ), {"c": code, "d": d, "u": "2023-07-14 18:00:00"})

    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))
    monkeypatch.setattr(market_endpoint, "_IRC_OUT_MIN_SAMPLE", 3)
    _clear_market_caches()
    try:
        before = market_endpoint.get_index_risk_curve()
        assert before.points[-1].outperform == 0.0

        # 模拟盘后先落个股日线、随后才补齐当日复权因子；股票数与更新时间均未变化
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO stock_adj_factor VALUES "
                "('600000', :d, 1.5, :u), ('000001', :d, 1.5, :u), ('300001', :d, 1.5, :u)"
            ), {"d": dates[-1], "u": "2023-07-14 20:00:00"})
        arrived = market_endpoint.get_index_risk_curve()
        assert arrived.points[-1].outperform == 100.0

        # 同数量、仅修订复权因子值和时间戳时，也必须失效重算
        with engine.begin() as conn:
            conn.execute(text(
                "UPDATE stock_adj_factor SET adj_factor=1.0, created_at=:u "
                "WHERE trade_date=:d"
            ), {"d": dates[-1], "u": "2023-07-14 22:00:00"})
        revised = market_endpoint.get_index_risk_curve()
        assert revised.points[-1].outperform == 0.0
    finally:
        _clear_market_caches()


def test_kdj_history_start_covers_2020():
    """机会风险 KDJ 曲线从 2020-01-02 起展示（2019-08 起为 KDJ 预热）。"""
    assert market_endpoint._KDJ_HISTORY_START == "2020-01-02"


def test_stock_kdj_incremental_fills_resumed_stock_missing_latest_day(tmp_path):
    """复牌股上一 KDJ 交易日无记录时，也应补齐其最新交易日的 KDJ。"""
    from src.stock_kdj import (
        compute_stock_kdj_signals,
        ensure_stock_kdj_table,
        write_stock_kdj_rows,
    )

    engine = _setup_db(tmp_path)
    dates = pd.bdate_range("2026-11-02", periods=20).strftime("%Y-%m-%d").tolist()
    with engine.begin() as conn:
        for i, d in enumerate(dates):
            for code in ("600000", "600001", "600002"):
                # 600001 在最后两个交易日前停牌，最新交易日复牌
                if code == "600001" and d in dates[-3:-1]:
                    continue
                px = 10.0 + i * 0.2 + {"600000": 0.0, "600001": 1.0, "600002": 2.0}[code]
                conn.execute(text(
                    "INSERT INTO stock_daily (code, date, open, high, low, close) "
                    "VALUES (:c, :d, :o, :h, :l, :cl)"
                ), {"c": code, "d": d, "o": px, "h": px + 0.2, "l": px - 0.2, "cl": px})
            # 混入 stock_daily 的港股代码不得进入 A 股 KDJ 增量表
            conn.execute(text(
                "INSERT INTO stock_daily (code, date, open, high, low, close) "
                "VALUES ('HK00700', :d, 10, 10.2, 9.8, 10)"
            ), {"d": d})
            if i >= len(dates) - 3:
                # 新股只有 3 根日线，尚不足以产出 KDJ，不应写入
                conn.execute(text(
                    "INSERT INTO stock_daily (code, date, open, high, low, close) "
                    "VALUES ('301639', :d, 10, 10.2, 9.8, 10)"
                ), {"d": d})

        ensure_stock_kdj_table(conn)
        signals = compute_stock_kdj_signals(conn, dates[0], dates[-1])
        # 600000 已完整到最新日；600001 只保留停牌前历史（上一 KDJ 交易日无记录）；
        # 600002 从未生成 KDJ（历史足够）；301639 为历史不足的新股
        cutoff = pd.Timestamp(dates[-4])
        base = pd.concat([
            signals[signals["code"] == "600000"],
            signals[(signals["code"] == "600001") & (signals["date"] <= cutoff)],
        ])
        write_stock_kdj_rows(conn, base)
        before = conn.execute(text(
            "SELECT MAX(date) FROM stock_kdj_daily WHERE code = '600001'"
        )).scalar()
        assert str(before)[:10] == dates[-4]

    assert market_endpoint._stock_kdj_incremental(_FakeDB(engine)) == dates[-1]
    with engine.begin() as conn:
        codes = {
            str(r[0])
            for r in conn.execute(text(
                "SELECT code FROM stock_kdj_daily WHERE date = :d"
            ), {"d": dates[-1]}).fetchall()
        }
    assert codes == {"600000", "600001", "600002"}
