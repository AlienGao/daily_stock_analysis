# -*- coding: utf-8 -*-
"""基金全量入库快照：读写、接口优先读取与晨间脚本回归测试。"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date

from sqlalchemy import create_engine, func
from sqlalchemy.orm import sessionmaker

import api.v1.endpoints.public_fund as public_fund
import scripts.update_public_fund_snapshot as snapshot_updater
import src.services.public_fund_snapshot_service as snapshot_service
from src.storage import Base, PublicFundNav, PublicFundSnapshot


class _FakeDB:
    def __init__(self, engine):
        self._session_factory = sessionmaker(bind=engine)

    @contextmanager
    def get_session(self):
        with self._session_factory() as session:
            yield session


def _setup_snapshot_db(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'fund_snapshot.db'}")
    Base.metadata.create_all(engine, tables=[PublicFundSnapshot.__table__])
    fake = _FakeDB(engine)
    monkeypatch.setattr(snapshot_service, "DatabaseManager", lambda: fake)
    return engine


def _nav_record(ts_code, name, *, chg_ytd, score, dispersion):
    return {
        "ts_code": ts_code,
        "name": name,
        "fund_type": "股票型",
        "management": "测试基金",
        "nav_date": "2026-12-28",
        "unit_nav": 1.2,
        "accum_nav": 2.3,
        "chg_1w": 1.0,
        "chg_1m": 2.0,
        "chg_3m": 3.0,
        "chg_6m": 4.0,
        "chg_1y": 12.0,
        "chg_ytd": chg_ytd,
        "drift2_cnt": dispersion,
        "drift_days": 200,
        "score": score,
    }


def _seed_nav_overview():
    records = [
        _nav_record("000001.OF", "甲基金", chg_ytd=10.0, score=80.0, dispersion=3),
        _nav_record("000002.OF", "乙基金", chg_ytd=20.0, score=60.0, dispersion=8),
        _nav_record("000003.OF", "丙基金", chg_ytd=5.0, score=90.0, dispersion=1),
    ]
    snapshot_service.save_public_fund_snapshot(
        snapshot_service.PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW,
        "2026-12-28",
        {"schema_version": 1, "nav_date": "2026-12-28", "records": records},
    )


def _seed_nav_deviation():
    records = [
        {
            "ts_code": "000001.OF", "name": "甲基金", "fund_type": "股票型",
            "management": "测试基金", "nav_date": "2026-12-28",
            "est_ret": 1.2, "actual_ret": 1.6, "deviation": 0.4, "coverage": 90.0,
        },
        {
            "ts_code": "000002.OF", "name": "乙基金", "fund_type": "混合型",
            "management": "测试基金", "nav_date": "2026-12-28",
            "est_ret": 0.2, "actual_ret": -1.0, "deviation": -1.2, "coverage": 80.0,
        },
    ]
    summary = {
        "fund_count": 2,
        "excluded_count": 1,
        "tight_pct": 0.0,
        "mild_pct": 50.0,
        "large_pct": 50.0,
        "coverage_median": 85.0,
    }
    snapshot_service.save_public_fund_snapshot(
        snapshot_service.PUBLIC_FUND_SNAPSHOT_NAV_DEVIATION,
        "2026-12-28",
        {
            "schema_version": 1,
            "nav_date": "2026-12-28",
            "report_date": "2026-09-30",
            "summary": summary,
            "records": records,
        },
    )


def test_snapshot_store_roundtrip_and_prune(tmp_path, monkeypatch):
    engine = _setup_snapshot_db(tmp_path, monkeypatch)

    for day in range(1, 10):
        snapshot_service.save_public_fund_snapshot(
            snapshot_service.PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW,
            f"2026-12-{day:02d}",
            {"nav_date": f"2026-12-{day:02d}", "records": []},
            keep=3,
        )
    # 同一类型+日期覆盖，不增加行数
    snapshot_service.save_public_fund_snapshot(
        snapshot_service.PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW,
        "2026-12-09",
        {"nav_date": "2026-12-09", "records": [{"ts_code": "X"}]},
        keep=3,
    )

    latest = snapshot_service.load_latest_public_fund_snapshot(
        snapshot_service.PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW
    )
    assert latest is not None
    assert latest["as_of_date"] == "2026-12-09"
    assert latest["payload"]["records"] == [{"ts_code": "X"}]
    with engine.connect() as conn:
        assert conn.execute(func.count(PublicFundSnapshot.id)).scalar() == 3


def test_nav_overview_uses_snapshot_without_heavy_fallback(tmp_path, monkeypatch):
    _setup_snapshot_db(tmp_path, monkeypatch)
    _seed_nav_overview()

    def _must_not_run(*args, **kwargs):
        raise AssertionError("heavy fallback must not run when snapshot exists")

    monkeypatch.setattr(public_fund, "DatabaseManager", _must_not_run)
    monkeypatch.setattr(public_fund, "_maybe_auto_backfill_nav", _must_not_run)
    monkeypatch.setattr(public_fund, "_nav_records", _must_not_run)
    monkeypatch.setattr(public_fund, "_nav_rebuild_async", _must_not_run)
    monkeypatch.setattr(public_fund, "_nav_drift_rebuild_async", _must_not_run)

    resp = public_fund.get_nav_overview(
        page=1, page_size=2, sort_by="score", sort_order="desc", keyword=None,
    )
    assert resp.nav_date == "2026-12-28"
    assert resp.total == 3
    assert resp.page == 1
    assert [item.ts_code for item in resp.items] == ["000003.OF", "000001.OF"]
    assert [item.rank for item in resp.items] == [1, 2]
    assert [item.score for item in resp.items] == [90.0, 80.0]
    assert [item.drift2_cnt for item in resp.items] == [1, 3]

    filtered = public_fund.get_nav_overview(
        page=1, page_size=50, sort_by="chg_ytd", sort_order="asc",
        keyword="丙基金",
    )
    assert filtered.total == 1
    assert filtered.items[0].ts_code == "000003.OF"


def test_nav_overview_falls_back_when_snapshot_missing(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'fallback.db'}")
    Base.metadata.create_all(engine, tables=[PublicFundNav.__table__])
    with engine.begin() as conn:
        conn.execute(PublicFundNav.__table__.insert().values(
            ts_code="000001.OF", nav_date=date(2026, 12, 28), unit_nav=1.2,
        ))
    monkeypatch.setattr(public_fund, "DatabaseManager", lambda: _FakeDB(engine))
    monkeypatch.setattr(public_fund, "load_latest_public_fund_snapshot", lambda _: None)
    monkeypatch.setattr(public_fund, "_maybe_auto_backfill_nav", lambda _: None)
    records = [
        {k: v for k, v in _nav_record(
            "000001.OF", "甲基金", chg_ytd=10.0, score=0, dispersion=0,
        ).items() if k not in ("drift2_cnt", "drift_days", "score")}
    ]
    monkeypatch.setattr(
        public_fund, "_nav_records", lambda session: ("2026-12-28", records),
    )
    monkeypatch.setattr(
        public_fund, "_drift_load_db",
        lambda nav_date: {"000001.OF": {"cnt": 4, "days": 200}},
    )
    monkeypatch.setattr(public_fund, "_nav_drift_rebuild_async", lambda _: None)
    public_fund._NAV_CACHE.clear()
    public_fund._NAV_STALE.clear()
    public_fund._NAV_DRIFT_CACHE.clear()

    resp = public_fund.get_nav_overview(
        page=1, page_size=50, sort_by=None, sort_order="desc", keyword=None,
    )
    assert resp.nav_date == "2026-12-28"
    assert resp.total == 1
    assert resp.items[0].drift2_cnt == 4
    assert resp.items[0].score is not None


def test_nav_deviation_endpoints_use_snapshot(tmp_path, monkeypatch):
    _setup_snapshot_db(tmp_path, monkeypatch)
    _seed_nav_deviation()

    def _must_not_run(*args, **kwargs):
        raise AssertionError("heavy fallback must not run when snapshot exists")

    monkeypatch.setattr(public_fund, "DatabaseManager", _must_not_run)
    monkeypatch.setattr(public_fund, "_nav_deviation_records", _must_not_run)

    scatter = public_fund.get_nav_deviation_scatter()
    assert scatter.nav_date == "2026-12-28"
    assert scatter.report_date == "2026-09-30"
    assert scatter.fund_count == 2
    assert scatter.excluded_count == 1
    assert [p.c for p in scatter.points] == ["000001.OF", "000002.OF"]

    listing = public_fund.get_nav_deviation(
        page=1, page_size=1, sort_by="deviation", sort_order="desc", keyword=None,
    )
    assert listing.total == 2
    assert listing.fund_count == 2
    assert listing.items[0].ts_code == "000002.OF"
    assert listing.items[0].deviation == -1.2
    assert listing.items[0].rank == 1
    assert listing.large_pct == 50.0


def test_refresh_script_updates_inputs_and_persists_snapshots(tmp_path, monkeypatch):
    _setup_snapshot_db(tmp_path, monkeypatch)
    calls = []
    monkeypatch.setattr(
        snapshot_updater, "_run_backfill",
        lambda module_name, argv, label: calls.append((module_name, argv)) or True,
    )
    monkeypatch.setattr(public_fund, "_drift_save_db", lambda nav_date, drift_map: None)

    overview_records = [_nav_record("000001.OF", "甲基金", chg_ytd=10.0, score=80.0, dispersion=3)]
    deviation_records = [{
        "ts_code": "000001.OF", "name": "甲基金", "fund_type": "股票型",
        "management": "测试基金", "nav_date": "2026-12-28",
        "est_ret": 1.2, "actual_ret": 1.6, "deviation": 0.4, "coverage": 90.0,
    }]
    summary = {
        "fund_count": 1, "excluded_count": 0, "tight_pct": 0.0,
        "mild_pct": 100.0, "large_pct": 0.0, "coverage_median": 90.0,
    }
    monkeypatch.setattr(
        snapshot_updater, "_build_nav_overview_snapshot",
        lambda: (
            "2026-12-28",
            {"nav_date": "2026-12-28", "records": overview_records},
            {"000001.OF": {"cnt": 3, "days": 200}},
        ),
    )
    monkeypatch.setattr(
        snapshot_updater, "_build_nav_deviation_snapshot",
        lambda: (
            "2026-12-28",
            {
                "nav_date": "2026-12-28",
                "report_date": "2026-09-30",
                "summary": summary,
                "records": deviation_records,
            },
        ),
    )

    assert snapshot_updater.refresh_public_fund_snapshots(update_inputs=True) == 0
    assert calls == [
        ("scripts.backfill_public_fund", []),
        ("scripts.backfill_public_fund_portfolio", ["--if-missing"]),
        ("scripts.backfill_public_fund_nav", ["--recent-days", "10"]),
    ]
    overview = snapshot_service.load_latest_public_fund_snapshot(
        snapshot_service.PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW
    )
    deviation = snapshot_service.load_latest_public_fund_snapshot(
        snapshot_service.PUBLIC_FUND_SNAPSHOT_NAV_DEVIATION
    )
    assert overview and overview["payload"]["records"] == overview_records
    assert deviation and deviation["payload"]["summary"]["fund_count"] == 1
    assert deviation["payload"]["records"] == deviation_records
