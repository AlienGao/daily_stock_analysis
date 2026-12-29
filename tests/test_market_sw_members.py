# -*- coding: utf-8 -*-
"""申万行业展开成分股：距上月末涨幅口径测试。"""

from __future__ import annotations

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

import api.v1.endpoints.market as market_endpoint
import src.storage as storage
from src.storage import Base, SwIndexBasic, SwIndexMember


class _FakeDB:
    def __init__(self, engine):
        self._session_factory = sessionmaker(bind=engine)

    def get_session(self):
        return self._session_factory()


def _setup_db(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'sw_members.db'}")
    Base.metadata.create_all(
        engine,
        tables=[SwIndexBasic.__table__, SwIndexMember.__table__],
    )
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE stock_daily (code TEXT, date TEXT, close REAL, pct_chg REAL)"
        ))
        conn.execute(text(
            "INSERT INTO sw_index_basic (ts_code, name, level, parent_name) "
            "VALUES ('801081.SI', '半导体', 'L2', '电子')"
        ))
        for ts_code, name in (
            ("600171.SH", "上海贝岭"),
            ("688001.SH", "华兴源创"),
            ("000001.SZ", "平安银行"),
            ("600000.SH", "浦发银行"),
        ):
            conn.execute(text(
                "INSERT INTO sw_index_member (l2_code, ts_code, name) "
                "VALUES ('801081.SI', :ts_code, :name)"
            ), {"ts_code": ts_code, "name": name})
        # 最新交易日 2026-12-28，上一自然月末 2026-11-30
        rows = [
            ("600171", "2026-11-30", 20.0, 1.0),
            ("600171", "2026-12-28", 22.0, 1.5),
            ("688001", "2026-11-30", 50.0, -1.0),
            ("688001", "2026-12-28", 45.0, -2.0),
            ("000001", "2026-11-27", 10.0, 0.5),   # 月末前最近一条也可用
            ("000001", "2026-12-28", 12.0, 2.0),
            ("600000", "2026-12-28", 8.0, 0.0),    # 无上月末价格
        ]
        for code, day, close, pct_chg in rows:
            conn.execute(text(
                "INSERT INTO stock_daily (code, date, close, pct_chg) "
                "VALUES (:code, :day, :close, :pct)"
            ), {"code": code, "day": day, "close": close, "pct": pct_chg})

    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB(engine))
    market_endpoint._SW_MEMBER_CACHE.clear()
    return engine


def test_sw_members_include_code_and_month_end_change(tmp_path, monkeypatch):
    _setup_db(tmp_path, monkeypatch)

    resp = market_endpoint.get_sw_quadrant_members(code="801081.SI")

    assert resp.industry_name == "半导体"
    assert resp.total == 4
    by_code = {s.code: s for s in resp.stocks}
    assert by_code["600171.SH"].name == "上海贝岭"
    assert by_code["600171.SH"].close == 22.0
    assert by_code["600171.SH"].pct_chg == 1.5
    assert by_code["600171.SH"].month_end_pct == 10.0
    assert by_code["688001.SH"].month_end_pct == -10.0
    assert by_code["000001.SZ"].month_end_pct == 20.0
    assert by_code["600000.SH"].month_end_pct is None
