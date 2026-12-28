# -*- coding: utf-8 -*-
"""机会风险·上升段累计收益排行（3 板块 × 6 时段）计算回归。"""

import pandas as pd

import api.v1.endpoints.market as market_endpoint


def _matrix() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "000001": [10.0, 11.0, 12.0, 13.0],
            "600000": [20.0, 22.0, None, 25.0],
            "300001": [5.0, 5.0, 5.0, 5.0],
        },
        index=["2020-01-02", "2020-01-03", "2020-01-06", "2020-01-07"],
    )


def test_ranking_windows_cover_six_ranges():
    assert [w[0] for w in market_endpoint._OPRISK_RANK_WINDOWS] == [
        "1m", "3m", "1y", "3y", "5y", "all",
    ]
    assert [w[0] for w in market_endpoint._OPRISK_RANK_BOARDS] == ["all", "cyb", "star"]
    assert market_endpoint._OPRISK_RANK_LIMIT_A == 10
    assert market_endpoint._OPRISK_RANK_LIMIT_HK == 5


def test_rank_top_compounds_segment_returns_and_orders_desc():
    segs = [("2020-01-02", "2020-01-03"), ("2020-01-06", "2020-01-07")]
    top = market_endpoint._oprisk_rank_top(_matrix(), segs, 10)

    # (11/10)*(13/12)-1=19.17%；600000 首段 22/20，第二段缺 1/6 时沿用 25/25（与 top-movers 口径一致）
    assert [x[0] for x in top] == ["000001", "600000", "300001"]
    assert top[0][1:] == (19.17, 2, 100.0)
    assert top[1][1] == 10.0
    assert top[2] == ("300001", 0.0, 2, 100.0)


def test_rank_top_requires_80pct_segment_coverage():
    matrix = _matrix()
    matrix.loc["2020-01-02":"2020-01-03", "000001"] = None  # 第一段整段无值
    matrix.loc["2020-01-06":"2020-01-07", "600000"] = None  # 第二段整段无值
    segs = [("2020-01-02", "2020-01-03"), ("2020-01-06", "2020-01-07")]
    top = market_endpoint._oprisk_rank_top(matrix, segs, 10)
    assert {x[0] for x in top} == {"300001"}


def test_rank_win_top_sorts_by_win_rate_then_tiebreaks_by_pct():
    matrix = pd.DataFrame(
        {
            "000001": [10.0, 20.0, 19.0, 18.0],  # +100% 后 -5.26% → 胜率 50%
            "600000": [20.0, 21.0, 22.0, 23.0],  # 两段均盈利 → 胜率 100%，累计 +9.77%
            "300001": [5.0, 5.0, 5.0, 5.0],      # 零收益段按盈利计 → 胜率 100%，累计 0%
        },
        index=["2020-01-02", "2020-01-03", "2020-01-06", "2020-01-07"],
    )
    segs = [("2020-01-02", "2020-01-03"), ("2020-01-06", "2020-01-07")]
    top = market_endpoint._oprisk_rank_win_top(matrix, segs, 10)
    assert [(x[0], x[1]) for x in top] == [("600000", 100.0), ("300001", 100.0), ("000001", 50.0)]
    assert top[0] == ("600000", 100.0, 9.77, 2)
    assert top[2] == ("000001", 50.0, 89.47, 2)


def test_rank_segment_details_return_per_segment_pct():
    segs = [("2020-01-02", "2020-01-03"), ("2020-01-06", "2020-01-07")]
    detail = market_endpoint._oprisk_rank_segments_detail(_matrix(), segs, "000001")
    assert [(d.start, d.end, d.pct) for d in detail] == [
        ("2020-01-02", "2020-01-03", 10.0),
        ("2020-01-06", "2020-01-07", 8.33),
    ]


def test_rank_rise_segments_detect_zigzag_rise():
    rise = market_endpoint._oprisk_rank_rise_segments([1, 1, 1, 4, 4, 4])
    assert rise == [(0, 5)]


def test_rankings_endpoint_caches_by_latest_date(monkeypatch):
    import src.storage as storage
    from api.v1.schemas.market import OpriskRiseRankingsResponse

    class _Result:
        def scalar(self):
            return "2026-12-25"

        def fetchone(self):
            return None

        def fetchall(self):
            return []

    class _FakeDB:
        def get_session(self):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def connection(self):
            return self

        def execute(self, *args, **kwargs):
            return _Result()

        def commit(self):
            pass

    response = OpriskRiseRankingsResponse(latest_date="2026-12-25")
    calls = []

    monkeypatch.setattr(storage, "DatabaseManager", lambda: _FakeDB())
    monkeypatch.setattr(
        market_endpoint,
        "_build_oprisk_rise_rankings",
        lambda latest, histories_out=None: calls.append(latest) or response,
    )
    market_endpoint._OPRISK_RANK_CACHE.clear()
    try:
        first = market_endpoint.get_oprisk_rise_rankings()
        second = market_endpoint.get_oprisk_rise_rankings()
        assert first is response and second is response
        assert calls == ["2026-12-25"]
    finally:
        market_endpoint._OPRISK_RANK_CACHE.clear()


def test_rank_snapshot_roundtrip_and_replaces_old_snapshot(monkeypatch):
    import src.storage as storage
    from src.storage import DatabaseManager
    from api.v1.schemas.market import OpriskRiseRankingsResponse

    DatabaseManager.reset_instance()
    db = DatabaseManager(db_url="sqlite:///:memory:")
    try:
        monkeypatch.setattr(storage, "DatabaseManager", lambda: db)
        resp = OpriskRiseRankingsResponse(latest_date="2026-12-25", snapshot_version=7)
        market_endpoint._save_oprisk_rise_rank_snapshot(resp)
        assert market_endpoint._load_oprisk_rise_rank_snapshot("2026-12-25") == resp
        assert market_endpoint._load_oprisk_rise_rank_snapshot("2026-12-24") is None

        newer = OpriskRiseRankingsResponse(latest_date="2026-12-26", snapshot_version=7)
        market_endpoint._save_oprisk_rise_rank_snapshot(newer)
        assert market_endpoint._load_oprisk_rise_rank_snapshot("2026-12-25") is None
        assert market_endpoint._load_oprisk_rise_rank_snapshot("2026-12-26") == newer
    finally:
        DatabaseManager.reset_instance()


def test_board_snapshot_roundtrip_and_delete(monkeypatch):
    import src.storage as storage
    from src.storage import DatabaseManager
    from api.v1.schemas.market import KdjBreadthResponse

    DatabaseManager.reset_instance()
    db = DatabaseManager(db_url="sqlite:///:memory:")
    try:
        monkeypatch.setattr(storage, "DatabaseManager", lambda: db)
        resp = KdjBreadthResponse(
            latest_date="2026-12-25", stock_n=1, market_state="中性",
            rating="逢低布局", score=50, note="", points=[],
        )
        market_endpoint._save_oprisk_board_snapshot("all", resp)
        assert market_endpoint._load_oprisk_board_snapshot("all", "2026-12-25") == resp
        assert market_endpoint._load_oprisk_board_snapshot("cyb", "2026-12-25") is None
        assert market_endpoint._load_oprisk_board_snapshot("all", "2026-12-24") is None

        market_endpoint._delete_oprisk_board_snapshots()
        assert market_endpoint._load_oprisk_board_snapshot("all", "2026-12-25") is None
    finally:
        DatabaseManager.reset_instance()


def test_top_movers_reuses_standard_window_snapshot(monkeypatch):
    from api.v1.schemas.market import (
        OpriskRankBoard,
        OpriskRankItem,
        OpriskRankWindow,
        OpriskRiseRankingsResponse,
    )

    items = [
        OpriskRankItem(code=f"00000{i}", name=f"A{i}", market="A", pct=100.0 - i, days=2, segs_total=2)
        for i in range(12)
    ] + [
        OpriskRankItem(code=f"00{i:03d}", name=f"HK{i}", market="HK", pct=90.0 - i, days=2, segs_total=2)
        for i in range(5)
    ]
    snapshot = OpriskRiseRankingsResponse(
        latest_date="2026-12-25",
        boards=[OpriskRankBoard(
            board="all", label="全市场",
            windows=[OpriskRankWindow(
                key="1y", label="1年", start="2025-12-24", end="2026-12-25", items=items,
            )],
        )],
    )
    monkeypatch.setattr(market_endpoint, "_load_latest_oprisk_rise_rank_snapshot", lambda: snapshot)

    resp = market_endpoint.get_top_movers(
        start="2025-12-24", end="2026-12-25", market="A", board="all",
        limit=7, hk_limit=3, min_seg_ratio=0.8,
    )

    assert [it.code for it in resp.items] == [f"00000{i}" for i in range(7)]
    assert [it.code for it in resp.hk_items] == ["00000", "00001", "00002"]
    assert resp.items[0].pct == 100.0 and resp.items[0].days == 2


def test_score_ranking_candidate_union_takes_top5_a_and_top3_hk_with_sources():
    from api.v1.schemas.market import OpriskRankBoard, OpriskRankItem, OpriskRankWindow

    def item(code: str, market: str, name: str = "") -> OpriskRankItem:
        return OpriskRankItem(code=code, name=name or code, market=market, pct=0.0, win_rate=0.0)

    boards = [OpriskRankBoard(board="all", label="全市场", windows=[OpriskRankWindow(
        key="1y", label="1年", start="2025-01-01", end="2026-01-01",
        items=[item("A1", "A"), item("A2", "A"), item("HK1", "HK"), item("HK2", "HK")],
        win_rate_items=[
            item("A3", "A"), item("A1", "A"), item("A4", "A"), item("A5", "A"), item("A6", "A"),
            item("HK3", "HK"), item("HK4", "HK"),
        ],
    )])]
    got = market_endpoint._oprisk_pick_score_ranking(
        boards,
        {"A1": 90, "A2": 80, "A3": 95, "A4": 85, "A5": 70, "A6": 60},
        {"HK1": 80, "HK2": 70, "HK3": 90, "HK4": 85},
        {"A3": {"trend_score": 62, "opportunity_score": 74, "overheat_score": 10}},
        {"HK3": {"trend_score": 31, "opportunity_score": 80, "overheat_score": 40}},
    )
    assert [x.code for x in got] == ["A3", "A1", "HK3", "A4", "HK4", "A2", "HK1", "A5"]
    assert [(x.code, x.return_rank, x.win_rate_rank) for x in got if x.code in ("A1", "A3")] == [
        ("A3", False, True), ("A1", True, True),
    ]
    assert all(x.code != "A6" for x in got)  # 第6名 A 股被截断
    assert all(x.code != "HK2" for x in got)  # 第4名港股被截断
    by_code = {x.code: x for x in got}
    assert (
        by_code["A3"].trend_score,
        by_code["A3"].opportunity_score,
        by_code["A3"].overheat_score,
    ) == (62, 74, 10)
    assert (
        by_code["HK3"].trend_score,
        by_code["HK3"].opportunity_score,
        by_code["HK3"].overheat_score,
    ) == (31, 80, 40)


def test_score_ranking_all_contains_previous_score_and_change():
    from api.v1.schemas.market import OpriskRankBoard, OpriskRankItem, OpriskRankWindow

    def item(code: str, market: str) -> OpriskRankItem:
        return OpriskRankItem(code=code, name=code, market=market, pct=0.0, win_rate=0.0)

    boards = [OpriskRankBoard(board="all", label="全市场", windows=[OpriskRankWindow(
        key="1y", label="1年", start="2025-01-01", end="2026-01-01",
        items=[item("A1", "A"), item("A2", "A")],
        win_rate_items=[item("A2", "A"), item("HK1", "HK")],
    )])]
    candidates = market_endpoint._oprisk_score_candidates(boards)
    items = market_endpoint._oprisk_score_ranking_items(
        candidates,
        {"A1": 80.0, "A2": 80.0},
        {"HK1": 70.0},
        a_previous_scores={"A1": 75, "A2": 80},
        hk_previous_scores={"HK1": 72},
    )
    assert [x.code for x in items] == ["A1", "A2", "HK1"]
    assert [(x.previous_score, x.score_change) for x in items] == [(75, 5), (80, 0), (72, -2)]
    assert all(x.return_rank and x.win_rate_rank for x in items if x.code == "A2")


def test_previous_scores_use_second_last_daily_score(monkeypatch):
    candidates = {
        "A:A1": {"code": "A1", "market": "A"},
        "HK:HK1": {"code": "HK1", "market": "HK"},
    }
    monkeypatch.setattr(
        market_endpoint,
        "_stock_score_periods",
        lambda market, code, end: (
            {"2026-12-23": 60, "2026-12-24": 70, "2026-12-25": 80}
            if code == "A1" else {"2026-12-24": 50, "2026-12-28": 55}
        ),
    )
    a_histories = {}
    hk_histories = {}
    a_prev = market_endpoint._oprisk_previous_scores(
        "A", candidates, {"A1": 80.0}, "2026-12-25", histories_out=a_histories,
    )
    hk_prev = market_endpoint._oprisk_previous_scores(
        "HK", candidates, {"HK1": 55.0}, "20261228", histories_out=hk_histories,
    )
    assert a_prev == {"A1": 70}
    assert hk_prev == {"HK1": 50}
    assert a_histories == {"A1": {"2026-12-23": 60, "2026-12-24": 70, "2026-12-25": 80}}
    assert hk_histories == {"HK1": {"2026-12-24": 50, "2026-12-28": 55}}


def test_midrank_percentile_matches_tooltip_formula():
    assert market_endpoint._oprisk_midrank_percentile([50, 60, 70, 80], 70) == 62.5
    assert market_endpoint._oprisk_midrank_percentile([70, 70, 80], 70) == 33.3
    assert market_endpoint._oprisk_midrank_percentile([30, 40], 80) == 100.0
    assert market_endpoint._oprisk_midrank_percentile([], 80) is None


def test_oprisk_score_history_sidecar_roundtrip(monkeypatch):
    import src.storage as storage
    from api.v1.schemas.market import OpriskRiseRankingsResponse
    from src.storage import DatabaseManager

    DatabaseManager.reset_instance()
    db = DatabaseManager(db_url="sqlite:///:memory:")
    try:
        monkeypatch.setattr(storage, "DatabaseManager", lambda: db)
        histories = {
            "A": {"600519": {"2026-12-24": 70, "2026-12-25": 80}},
            "HK": {"00700": {"2026-12-28": 60}},
        }
        market_endpoint._save_oprisk_rise_rank_snapshot(
            OpriskRiseRankingsResponse(latest_date="2026-12-25", snapshot_version=7),
            histories=histories,
        )
        assert market_endpoint._load_oprisk_score_histories("2026-12-25") == histories

        newer = {"A": {"600519": {"2026-12-26": 85}}, "HK": {}}
        market_endpoint._save_oprisk_score_histories("2026-12-26", newer)
        assert market_endpoint._load_oprisk_score_histories("2026-12-25") is None
        assert market_endpoint._load_oprisk_score_histories("2026-12-26") == newer

        # 空历史不覆盖已有缓存；已落库的空缓存按缺失处理，触发下次补算
        market_endpoint._save_oprisk_score_histories("2026-12-27", {"A": {}, "HK": {}})
        assert market_endpoint._load_oprisk_score_histories("2026-12-26") == newer
        from sqlalchemy import text

        with db.get_session() as session:
            conn = session.connection()
            market_endpoint._ensure_oprisk_score_history_table(conn)
            conn.execute(text(
                f"INSERT OR REPLACE INTO {market_endpoint._OPRISK_SCORE_HISTORY_TABLE}"
                "(latest_date, payload_json, updated_at) VALUES (:d, :p, :u)"
            ), {"d": "2026-12-27", "p": '{"A":{},"HK":{}}', "u": "2026-12-28T00:00:00"})
            session.commit()
        assert market_endpoint._load_oprisk_score_histories("2026-12-27") is None
    finally:
        DatabaseManager.reset_instance()


def test_score_percentiles_endpoint_uses_external_date_range(monkeypatch):
    from api.v1.schemas.market import (
        OpriskRiseRankingsResponse,
        OpriskScoreRankItem,
    )

    snapshot = OpriskRiseRankingsResponse(
        latest_date="2026-12-25",
        score_ranking_all=[
            OpriskScoreRankItem(code="001309", market="A", score=75, return_rank=True),
            OpriskScoreRankItem(code="00700", market="HK", score=80, return_rank=True),
        ],
    )
    histories = {
        "A": {"001309": {"2026-09-01": 10, "2026-11-01": 70, "2026-12-01": 80}},
        "HK": {"00700": {"2026-12-20": 70, "2026-12-24": 80, "2026-12-28": 80}},
    }
    monkeypatch.setattr(market_endpoint, "_load_latest_oprisk_rise_rank_snapshot", lambda: snapshot)
    monkeypatch.setattr(market_endpoint, "_load_oprisk_score_histories", lambda date: histories)

    resp = market_endpoint.get_oprisk_score_percentiles(start="2026-11-01", end="2026-12-31")

    by_code = {item.code: item.score_percentile for item in resp.items}
    assert by_code == {"001309": 50.0, "00700": 66.7}
    assert resp.latest_date == "2026-12-25"
    assert resp.start == "2026-11-01"
    assert resp.end == "2026-12-31"


def test_score_percentiles_endpoint_builds_missing_history_once(monkeypatch):
    from api.v1.schemas.market import (
        OpriskRiseRankingsResponse,
        OpriskScoreRankItem,
    )

    snapshot = OpriskRiseRankingsResponse(
        latest_date="2026-12-25",
        score_ranking_all=[
            OpriskScoreRankItem(code="001309", market="A", score=75, return_rank=True),
        ],
    )
    histories = {"A": {"001309": {"2026-12-25": 75}}, "HK": {}}
    saved = []
    monkeypatch.setattr(market_endpoint, "_load_latest_oprisk_rise_rank_snapshot", lambda: snapshot)
    monkeypatch.setattr(market_endpoint, "_load_oprisk_score_histories", lambda date: None)
    monkeypatch.setattr(
        market_endpoint,
        "_oprisk_score_histories_from_snapshot",
        lambda resp: histories,
    )
    monkeypatch.setattr(
        market_endpoint,
        "_save_oprisk_score_histories",
        lambda date, payload: saved.append((date, payload)),
    )

    resp = market_endpoint.get_oprisk_score_percentiles(start="2026-12-01", end="2026-12-31")

    assert resp.items[0].score_percentile == 50.0
    assert saved == [("2026-12-25", histories)]


def test_score_histories_from_snapshot_covers_a_and_hk_candidates(monkeypatch):
    from api.v1.schemas.market import (
        OpriskRiseRankingsResponse,
        OpriskScoreRankItem,
    )

    snapshot = OpriskRiseRankingsResponse(
        latest_date="2026-12-25",
        score_ranking_all=[
            OpriskScoreRankItem(code="001309", market="A", score=75, return_rank=True),
            OpriskScoreRankItem(code="00700", market="HK", score=80, return_rank=True),
        ],
        score_date_a="2026-12-25",
        score_date_hk="20261228",
    )

    def fake_scores(market: str, code: str, end_date: str):
        return (
            {"2026-12-24": 60, "2026-12-25": 75}
            if market == "A" else {"2026-12-24": 70, "2026-12-28": 80}
        )

    monkeypatch.setattr(market_endpoint, "_stock_score_periods", fake_scores)
    histories = market_endpoint._oprisk_score_histories_from_snapshot(snapshot)

    assert histories == {
        "A": {"001309": {"2026-12-24": 60, "2026-12-25": 75}},
        "HK": {"00700": {"2026-12-24": 70, "2026-12-28": 80}},
    }


def test_attach_rank_scores_sets_current_score_for_all_rank_items():
    from api.v1.schemas.market import OpriskRankBoard, OpriskRankItem, OpriskRankWindow

    def item(code: str, market: str) -> OpriskRankItem:
        return OpriskRankItem(code=code, market=market, pct=0.0, win_rate=0.0)

    boards = [OpriskRankBoard(board="all", label="全市场", windows=[OpriskRankWindow(
        key="1y", label="1年", start="2025-01-01", end="2026-01-01",
        items=[item("A1", "A"), item("A2", "A"), item("HK1", "HK")],
        win_rate_items=[item("A3", "A"), item("MISSING", "HK")],
    )])]
    market_endpoint._attach_oprisk_rank_scores(
        boards,
        {"A1": 86, "A2": 42, "A3": 59},
        {"HK1": 47},
        {"A1": {"trend_score": 62, "opportunity_score": 80, "overheat_score": 10}},
        {"HK1": {"trend_score": 31, "opportunity_score": 65, "overheat_score": 20}},
    )
    window = boards[0].windows[0]
    scores = {x.code: x.score for x in (*window.items, *window.win_rate_items)}
    assert scores == {"A1": 86.0, "A2": 42.0, "HK1": 47.0, "A3": 59.0, "MISSING": None}
    first, hk = window.items[0], window.items[2]
    assert (first.trend_score, first.opportunity_score, first.overheat_score) == (62, 80, 10)
    assert (hk.trend_score, hk.opportunity_score, hk.overheat_score) == (31, 65, 20)
