# -*- coding: utf-8 -*-
"""回归测试：同花顺概念映射刷新需容忍上游重复的概念名与成分股。"""

from __future__ import annotations

import pandas as pd
import pytest

from src.config import Config
from src.discovery.scanner import refresh_ths_concept_map_postmarket
from src.storage import DatabaseManager
from scripts.build_ths_concept_map import _fetch_members


@pytest.fixture
def temp_db(tmp_path, monkeypatch):
    db_path = tmp_path / "ths_concept_map.db"
    monkeypatch.setenv("DATABASE_PATH", str(db_path))
    Config.reset_instance()
    DatabaseManager.reset_instance()
    db = DatabaseManager(db_url=f"sqlite:///{db_path}")
    yield db
    DatabaseManager.reset_instance()
    Config.reset_instance()


def test_upsert_ths_concept_map_deduplicates_stock_concept_pairs(temp_db):
    rows = [
        {"stock_code": "600519", "concept_name": "白酒"},
        {"stock_code": "600519", "concept_name": "白酒"},
        {"stock_code": "000001", "concept_name": "AI应用"},
        {"stock_code": "1", "concept_name": "AI应用"},
        {"stock_code": "000001", "concept_name": "银行"},
    ]
    df = pd.DataFrame(rows)

    assert temp_db.upsert_ths_concept_map(df) == 3
    mapping = temp_db.get_ths_concept_map()
    assert mapping == {
        "600519": ["白酒"],
        "000001": ["AI应用", "银行"],
    }

    # 再次全量刷新仍应成功且结果不变（幂等）
    assert temp_db.upsert_ths_concept_map(df) == 3
    assert temp_db.get_ths_concept_map() == mapping


class _FakeTushareApi:
    def ths_index(self):
        return pd.DataFrame(
            [
                {"ts_code": "885001.TI", "name": "人工智能", "type": "N"},
                {"ts_code": "885002.TI", "name": "人工智能", "type": "N"},
                {"ts_code": "885003.TI", "name": "信创", "type": "N"},
                {"ts_code": "875040.TI", "name": "人工智能", "type": "N"},
            ]
        )

    def ths_member(self, ts_code, fields=None):
        members = {
            "885001.TI": ["600519.SH", "600519.SH", "000001.SZ"],
            "885002.TI": ["600519.SH", "300750.SZ"],
            "885003.TI": ["000001.SZ", "000001.SZ"],
            "875040.TI": ["00700.HK", "09988.HK"],
        }
        return pd.DataFrame({"ts_code": ts_code, "con_code": members[ts_code]})


class _FakeTushareFetcher:
    _api = _FakeTushareApi()


def test_refresh_ths_concept_map_handles_duplicate_boards_and_members(temp_db, monkeypatch):
    monkeypatch.setattr("time.sleep", lambda *_args: None)

    saved = refresh_ths_concept_map_postmarket(_FakeTushareFetcher())

    assert saved == 4
    assert temp_db.get_ths_concept_map() == {
        "600519": ["人工智能"],
        "000001": ["人工智能", "信创"],
        "300750": ["人工智能"],
    }


def test_fetch_members_keeps_only_deduplicated_a_share_codes():
    assert _fetch_members(_FakeTushareFetcher(), "885001.TI") == ["600519", "000001"]
    assert _fetch_members(_FakeTushareFetcher(), "875040.TI") == []
