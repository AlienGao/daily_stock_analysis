# -*- coding: utf-8 -*-
"""历史数据清理保留下限（2019-01-01）测试。"""

from datetime import date

from src.history_retention import (
    HISTORY_RETENTION_FLOOR,
    HISTORY_RETENTION_FLOOR_COMPACT,
    HISTORY_RETENTION_FLOOR_ISO,
    clamp_cleanup_cutoff,
)
from src.storage import DatabaseManager, StockDaily


def test_floor_constants_align():
    assert HISTORY_RETENTION_FLOOR == date(2019, 1, 1)
    assert HISTORY_RETENTION_FLOOR_ISO == "2019-01-01"
    assert HISTORY_RETENTION_FLOOR_COMPACT == "20190101"


def test_clamp_cleanup_cutoff_supports_three_formats():
    assert clamp_cleanup_cutoff("20211225") == "20190101"
    assert clamp_cleanup_cutoff("20211225") == "20190101"
    assert clamp_cleanup_cutoff("20181231") == "20181231"
    assert clamp_cleanup_cutoff("2021-12-25") == "2019-01-01"
    assert clamp_cleanup_cutoff("2018-12-31") == "2018-12-31"
    assert clamp_cleanup_cutoff(date(2021, 12, 25)) == date(2019, 1, 1)
    assert clamp_cleanup_cutoff(date(2018, 12, 31)) == date(2018, 12, 31)


def test_prune_historical_data_keeps_2019_and_later_rows():
    DatabaseManager.reset_instance()
    db = DatabaseManager(db_url="sqlite:///:memory:")
    try:
        with db.session_scope() as session:
            session.add(StockDaily(code="600519", date=date(2018, 12, 28), close=1.0))
            session.add(StockDaily(code="600519", date=date(2019, 1, 2), close=1.0))
            session.add(StockDaily(code="600519", date=date(2020, 1, 2), close=1.0))

        # retention_years=0 的截止日会被保留下限夹到 2019-01-01
        result = db.prune_historical_data(retention_years=0)

        assert result["stock_daily_deleted"] == 1
        with db.session_scope() as session:
            remaining = sorted(row.date for row in session.query(StockDaily).all())
        assert remaining == [date(2019, 1, 2), date(2020, 1, 2)]
    finally:
        DatabaseManager.reset_instance()
