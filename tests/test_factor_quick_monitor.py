# -*- coding: utf-8 -*-
"""回归测试：因子监控 quick_monitor 计算 Rank IC 时需传入远期收益。"""

from __future__ import annotations

import pandas as pd
import pytest

from src.config import Config
from src.discovery.factor_backtest_engine import FactorBacktestEngine
from src.storage import DatabaseManager, FactorScoreSnapshot


@pytest.fixture
def temp_db(tmp_path, monkeypatch):
    db_path = tmp_path / "factor_quick_monitor.db"
    monkeypatch.setenv("DATABASE_PATH", str(db_path))
    Config.reset_instance()
    DatabaseManager.reset_instance()
    db = DatabaseManager(db_url=f"sqlite:///{db_path}")
    yield db
    DatabaseManager.reset_instance()
    Config.reset_instance()


class _MonitorEngine(FactorBacktestEngine):
    def __init__(self):
        super().__init__(None)
        self.precompute_calls = []

    def _load_snapshots(self, factor_names, mode, dates, progress_cb=None):
        scores = pd.Series({f"{i:06d}": float(i) for i in range(40)})
        return {d: {fn: scores.copy() for fn in factor_names} for d in dates}

    def _get_trading_days(self, snap_dates):
        return [
            "20260105", "20260106", "20260107", "20260108", "20260109",
            "20260112", "20260113", "20260114", "20260115", "20260116",
        ]

    def _prefetch_prices(self, codes, tds):
        return None

    def _precompute_forward_returns(self, all_codes, trading_days, snap_dates, hold_days, mode):
        self.precompute_calls.append((mode, list(hold_days)))
        codes = sorted(all_codes)
        fw_returns = {}
        for hd in hold_days:
            for sd in snap_dates:
                ti = trading_days.index(sd)
                fw_returns[(trading_days[ti + 1], trading_days[ti + 1 + hd])] = {
                    code: idx / 1000.0 for idx, code in enumerate(codes)
                }
        return fw_returns


def test_quick_monitor_passes_forward_returns_to_rank_ic(temp_db):
    with temp_db.get_session() as session:
        for trade_date in ("20260105", "20260106", "20260107"):
            session.add(FactorScoreSnapshot(
                trade_date=trade_date,
                ts_code="000000.SZ",
                mode="postmarket",
                factor_name="technical",
                score=1.0,
            ))
        session.commit()

    engine = _MonitorEngine()
    report = engine.quick_monitor(mode="postmarket", window=20, hold_days=[1, 5])

    assert report is not None
    assert engine.precompute_calls == [("postmarket", [1, 5])]
    assert report["factors"]["technical"]["ic_1"] == 1.0
    assert report["factors"]["technical"]["ic_5"] == 1.0
