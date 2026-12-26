# -*- coding: utf-8 -*-
"""factor_score_snapshots 超 5 年清理规则测试。"""

from unittest.mock import MagicMock, patch

from src.discovery import scanner
from src.storage import DatabaseManager, FactorScoreSnapshot


def _make_memory_db() -> DatabaseManager:
    DatabaseManager.reset_instance()
    return DatabaseManager(db_url="sqlite:///:memory:")


def _add_snapshot(db: DatabaseManager, trade_date: str, mode: str = "postmarket") -> None:
    with db.session_scope() as session:
        session.add(
            FactorScoreSnapshot(
                trade_date=trade_date,
                ts_code="000001.SZ",
                mode=mode,
                factor_name="technical",
                score=50.0,
            )
        )


def test_delete_factor_score_snapshots_before_keeps_cutoff_and_newer_rows():
    db = _make_memory_db()
    try:
        _add_snapshot(db, "20211225")
        _add_snapshot(db, "20211226")
        _add_snapshot(db, "20261225", mode="intraday")

        assert db.delete_factor_score_snapshots_before("20211226") == 1

        with db.session_scope() as session:
            dates = sorted(
                row.trade_date for row in session.query(FactorScoreSnapshot).all()
            )
        assert dates == ["20211226", "20261225"]
    finally:
        DatabaseManager.reset_instance()


def test_cleanup_factor_score_snapshots_keeps_rows_since_2019():
    db = _make_memory_db()
    try:
        _add_snapshot(db, "20181231")
        _add_snapshot(db, "20190101")
        _add_snapshot(db, "20261225")

        with patch("src.storage.DatabaseManager", return_value=db):
            deleted = scanner.cleanup_factor_score_snapshots(today="20261226")

        assert deleted == 1
        with db.session_scope() as session:
            remaining = [row.trade_date for row in session.query(FactorScoreSnapshot).all()]
        assert sorted(remaining) == ["20190101", "20261225"]
    finally:
        DatabaseManager.reset_instance()


def test_refresh_postmarket_data_runs_snapshot_cleanup(monkeypatch):
    fake_db = MagicMock()
    fake_db.get_limit_pool.return_value = None
    cleanup = MagicMock(return_value=0)
    ranking_refresh = MagicMock(return_value=True)

    for name in dir(scanner):
        if name.startswith("refresh_") and name.endswith("_postmarket"):
            monkeypatch.setattr(scanner, name, lambda: 1)

    with patch("src.storage.DatabaseManager", return_value=fake_db), \
            patch.object(scanner, "cleanup_factor_score_snapshots", cleanup), \
            patch("src.discovery.hm_tracker.HmTracker"), \
            patch("api.v1.endpoints.market.refresh_oprisk_rise_rank_snapshot", ranking_refresh):
        scanner.refresh_postmarket_data(MagicMock(), today="20261226")

    cleanup.assert_called_once_with("20261226")
    ranking_refresh.assert_called_once_with()
