# -*- coding: utf-8 -*-
"""个股推荐快照表 v2 分项字段迁移回归。"""
from __future__ import annotations

from sqlalchemy import create_engine, text

from src.stock_kdj import (
    ensure_recommend_table,
    load_recommend_snapshot,
    save_recommend_snapshot,
)


def test_recommend_snapshot_adds_component_columns_without_rewriting_old_rows(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'recommend.db'}")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE stock_kdj_recommend_daily(
                trade_date TEXT NOT NULL, code TEXT NOT NULL, name TEXT, industry TEXT,
                score INTEGER NOT NULL, rating TEXT, risk_pct REAL, opp_pct REAL,
                risk_chg REAL, opp_chg REAL, close_rec REAL, created_at TEXT,
                PRIMARY KEY (trade_date, code)
            )
        """))
        conn.execute(text("""
            INSERT INTO stock_kdj_recommend_daily
                (trade_date, code, score, rating, risk_pct, opp_pct, risk_chg, opp_chg, created_at)
            VALUES ('2026-12-24', '000001', 75, '积极参与', 30, 70, 2, -1, '2026-12-24 20:00:00')
        """))

        ensure_recommend_table(conn)
        columns = {
            str(row[1])
            for row in conn.execute(text("PRAGMA table_info(stock_kdj_recommend_daily)")).fetchall()
        }
        assert {"trend_score", "opportunity_score", "overheat_score"} <= columns

        old = load_recommend_snapshot(conn, "2026-12-24")
        assert old[0]["score"] == 75
        assert old[0]["trend_score"] is None
        assert old[0]["opportunity_score"] is None
        assert old[0]["overheat_score"] is None
        assert old[0]["rule_version"] is None

        saved = save_recommend_snapshot(conn, "2026-12-25", [{
            "code": "600000",
            "name": "浦发银行",
            "industry": "银行",
            "score": 74,
            "rating": "积极参与",
            "risk_pct": 20.0,
            "opp_pct": 80.0,
            "risk_chg": 1.0,
            "opp_chg": -1.0,
            "close_rec": None,
            "trend_score": 62,
            "opportunity_score": 75,
            "overheat_score": 12,
        }])
        assert saved == 1
        new = load_recommend_snapshot(conn, "2026-12-25")
        assert (
            new[0]["trend_score"],
            new[0]["opportunity_score"],
            new[0]["overheat_score"],
        ) == (62, 75, 12)
        assert new[0]["rule_version"] == 2
