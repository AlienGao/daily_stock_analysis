# -*- coding: utf-8 -*-
"""Regression tests for the stock risk announcement modal endpoint."""

from __future__ import annotations

import api.v1.endpoints.public_fund as public_fund
import src.storage as storage


class _FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows


class _FakeSession:
    def __init__(self, rows):
        self._rows = rows

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, *args, **kwargs):
        return _FakeResult(self._rows)


class _FakeDatabase:
    def __init__(self, rows):
        self._rows = rows

    def get_session(self):
        return _FakeSession(self._rows)


_ROWS = [
    # Newest announcement already carries the new name, but is not a risk event.
    ("2026-01-23", "江钨装备2026年第一季度报告", None, "cninfo", "江钨装备"),
    ("2025-07-26", "安源煤业关于重大资产置换暨关联交易草案信息披露问询函的回复公告", "http://example.com", "cninfo", "安源煤业"),
]


def _install_fake_db(monkeypatch):
    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDatabase(_ROWS))


def test_risk_announcements_uses_current_stock_name(monkeypatch):
    _install_fake_db(monkeypatch)
    monkeypatch.setattr(public_fund, "_resolve_stock_name", lambda code: "江钨装备")

    resp = public_fund.get_risk_announcements(code="600397.SH", limit=200)

    assert resp.code == "600397"
    assert resp.name == "江钨装备"
    assert resp.total == 1
    assert resp.items[0].ann_date == "2025-07-26"


def test_risk_announcements_falls_back_to_latest_announcement_name(monkeypatch):
    _install_fake_db(monkeypatch)
    monkeypatch.setattr(public_fund, "_resolve_stock_name", lambda code: None)

    resp = public_fund.get_risk_announcements(code="600397", limit=200)

    # Should not end up with the oldest matched announcement's legacy name.
    assert resp.name == "江钨装备"
