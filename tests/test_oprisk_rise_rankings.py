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


def test_causal_rank_score_matches_frontend_rounding():
    assert market_endpoint._oprisk_causal_score(20.8, 90.2) == 85
    assert market_endpoint._oprisk_causal_score(20.0, 33.0) == 57  # JS Math.round(56.5) = 57
    assert market_endpoint._oprisk_causal_score(None, 50.0) is None
    assert market_endpoint._oprisk_causal_score(50.0, None) is None


def test_causal_rank_rise_segments_match_frontend_rule():
    # 评分未上升（含持平）+ 每个下降日风险值严格上升；50分以下1日档、50~79分3日档
    assert market_endpoint._oprisk_causal_rank_rise_segments(
        [80, 70, 60, 50, 40, 30, 50],
        [1, 2, 3, 4, 5, 6, 7],
    ) == [(3, 5)]
    # 低于50分：1个未上升日即可触发；风险值持平不触发
    assert market_endpoint._oprisk_causal_rank_rise_segments([49, 49], [1, 2]) == [(1, 1)]
    assert market_endpoint._oprisk_causal_rank_rise_segments([49, 49], [1, 1]) == []
    # 低于50分不被排除（低于20分同样按1日档）
    assert market_endpoint._oprisk_causal_rank_rise_segments([15, 14, 13], [1, 2, 3]) == [(1, 2)]
    # 50~79分：评分连续持平也算未上升，但风险值中途持平会打断
    assert market_endpoint._oprisk_causal_rank_rise_segments(
        [60, 60, 60, 60],
        [1, 2, 3, 4],
    ) == [(3, 3)]
    assert market_endpoint._oprisk_causal_rank_rise_segments(
        [60, 60, 60, 60],
        [1, 2, 2, 4],
    ) == []
    # 80分及以上不触发
    assert market_endpoint._oprisk_causal_rank_rise_segments(
        [85, 84, 83, 82],
        [1, 2, 3, 4],
    ) == []
    # 缺失数据不满足
    assert market_endpoint._oprisk_causal_rank_rise_segments(
        [60, 60, 60, 60],
        [1, 2, None, 4],
    ) == []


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
        resp = OpriskRiseRankingsResponse(
            latest_date="2026-12-25",
            snapshot_version=market_endpoint._OPRISK_RANK_SNAPSHOT_VERSION,
        )
        market_endpoint._save_oprisk_rise_rank_snapshot(resp)
        assert market_endpoint._load_oprisk_rise_rank_snapshot("2026-12-25") == resp
        assert market_endpoint._load_oprisk_rise_rank_snapshot("2026-12-24") is None

        newer = OpriskRiseRankingsResponse(
            latest_date="2026-12-26",
            snapshot_version=market_endpoint._OPRISK_RANK_SNAPSHOT_VERSION,
        )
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


def test_build_score_rankings_merges_and_reuses_candidate_histories(monkeypatch):
    from api.v1.schemas.market import OpriskRankBoard, OpriskRankItem, OpriskRankWindow

    calls = []

    def fake_periods(market: str, code: str, end_date: str):
        calls.append((market, code, end_date))
        base = {"A1": 60, "A2": 75, "A3": 55}[code]
        return {"2026-12-24": base, "2026-12-25": base + 10}

    def item(code: str) -> OpriskRankItem:
        return OpriskRankItem(code=code, name=code, market="A", pct=0.0, win_rate=0.0)

    def boards(items: list[OpriskRankItem]) -> list[OpriskRankBoard]:
        return [OpriskRankBoard(board="all", label="全市场", windows=[OpriskRankWindow(
            key="1y", label="1年", start="2025-01-01", end="2026-01-01", items=items,
        )])]

    monkeypatch.setattr(market_endpoint, "_stock_score_periods", fake_periods)
    histories: dict = {}
    scores = {"A1": 70.0, "A2": 80.0, "A3": 60.0}

    top_history, all_history = market_endpoint._oprisk_build_score_rankings(
        boards([item("A1"), item("A2")]),
        scores, {}, {}, {}, "2026-12-25", None, histories=histories,
    )
    top_causal, all_causal = market_endpoint._oprisk_build_score_rankings(
        boards([item("A2"), item("A3")]),
        scores, {}, {}, {}, "2026-12-25", None, histories=histories,
    )

    assert [x.code for x in top_history] == ["A2", "A1"]
    assert [x.code for x in top_causal] == ["A2", "A3"]
    assert [(x.code, x.previous_score, x.score_change) for x in all_history] == [
        ("A2", 75, 5), ("A1", 60, 10),
    ]
    assert [(x.code, x.previous_score, x.score_change) for x in all_causal] == [
        ("A2", 75, 5), ("A3", 55, 5),
    ]
    assert histories["A"] == {
        "A1": {"2026-12-24": 60, "2026-12-25": 70},
        "A2": {"2026-12-24": 75, "2026-12-25": 85},
        "A3": {"2026-12-24": 55, "2026-12-25": 65},
    }
    # 第二次（因果候选）复用已算过的 A2 历史，只补新候选 A3
    assert calls == [
        ("A", "A1", "2026-12-25"),
        ("A", "A2", "2026-12-25"),
        ("A", "A3", "2026-12-25"),
    ]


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
            OpriskRiseRankingsResponse(
                latest_date="2026-12-25",
                snapshot_version=market_endpoint._OPRISK_RANK_SNAPSHOT_VERSION,
            ),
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


def test_score_histories_from_snapshot_also_covers_causal_candidates(monkeypatch):
    from api.v1.schemas.market import (
        OpriskRiseRankingsResponse,
        OpriskScoreRankItem,
    )

    snapshot = OpriskRiseRankingsResponse(
        latest_date="2026-12-25",
        score_ranking_all=[
            OpriskScoreRankItem(code="001309", market="A", score=75, return_rank=True),
        ],
        causal_score_ranking_all=[
            OpriskScoreRankItem(code="300750", market="A", score=80, return_rank=True),
        ],
        score_date_a="2026-12-25",
    )

    def fake_scores(market: str, code: str, end_date: str):
        value = 75 if code == "001309" else 80
        return {"2026-12-24": value - 10, "2026-12-25": value}

    monkeypatch.setattr(market_endpoint, "_stock_score_periods", fake_scores)
    histories = market_endpoint._oprisk_score_histories_from_snapshot(snapshot)

    assert set(histories["A"]) == {"001309", "300750"}
    assert histories["A"]["300750"] == {"2026-12-24": 70, "2026-12-25": 80}


def test_score_percentiles_endpoint_selects_candidates_by_segment_mode(monkeypatch):
    from api.v1.schemas.market import (
        OpriskRiseRankingsResponse,
        OpriskScoreRankItem,
    )

    snapshot = OpriskRiseRankingsResponse(
        latest_date="2026-12-25",
        score_ranking_all=[
            OpriskScoreRankItem(code="600519", market="A", score=70, return_rank=True),
        ],
        causal_score_ranking_all=[
            OpriskScoreRankItem(code="300750", market="A", score=80, return_rank=True),
        ],
    )
    histories = {
        "A": {
            "600519": {"2026-12-01": 60, "2026-12-25": 70},
            "300750": {"2026-12-01": 70, "2026-12-25": 80},
        },
        "HK": {},
    }
    monkeypatch.setattr(market_endpoint, "_load_latest_oprisk_rise_rank_snapshot", lambda: snapshot)
    monkeypatch.setattr(market_endpoint, "_load_oprisk_score_histories", lambda date: histories)

    causal = market_endpoint.get_oprisk_score_percentiles(
        start="2026-12-01", end="2026-12-25", segment_mode="causal",
    )
    assert [(it.code, it.score_percentile) for it in causal.items] == [("300750", 75.0)]

    history = market_endpoint.get_oprisk_score_percentiles(
        start="2026-12-01", end="2026-12-25",
    )
    assert [(it.code, it.score_percentile) for it in history.items] == [("600519", 75.0)]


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


def test_strategy_summaries_replay_segments_and_pick_highest_scored_top5(monkeypatch):
    from types import SimpleNamespace

    dates = [
        "2024-12-02", "2024-12-03", "2024-12-04", "2024-12-05", "2024-12-06",
        "2024-12-09", "2024-12-10", "2025-12-29", "2025-12-30", "2025-12-31",
        "2026-01-02", "2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08",
        "2026-01-09", "2026-01-12", "2026-01-13", "2026-01-14",
    ]
    # 创业板近一年上升段：2025-12-30→2026-01-05、2026-01-08→2026-01-14；
    # 科创板只包含其中第一段，用于验证四套策略 rank / 分位与并列取中位秩。
    cyb_points = [1, 1, 1, 4, 4, 4, 1, 1, 1, 1, 4, 4, 4, 1, 1, 1, 4, 4, 4]
    star_points = [1, 1, 1, 4, 4, 4, 1, 1, 1, 1, 4, 4, 4, 1, 1, 1, 1, 1, 1]
    stock_returns = {
        "000001": (0.10, 0.10, 0.10),
        "000002": (0.05, 0.05, 0.05),
        "000003": (-0.01, 0.10, 0.10),
        "000004": (-0.05, -0.02, -0.02),
        "000005": (0.02, 0.01, 0.01),
        "000006": (0.20, 0.20, 0.20),
    }
    scores = {
        "000001": 70, "000002": 60, "000003": 50,
        "000004": 99,  # 评分最高但不在当日 TOP5，不能被选中
        "000005": 80, "000006": 40,
    }
    names = {
        "000001": "甲", "000002": "乙", "000003": "丙",
        "000004": "丁", "000005": "戊", "000006": "己",
    }
    price_columns = {}
    for code, (prior_ret, first_ret, second_ret) in stock_returns.items():
        prior_end = 100.0 * (1 + prior_ret)
        first_end = prior_end * (1 + first_ret)
        second_end = first_end * (1 + second_ret)
        price_columns[code] = [
            100.0 if day <= "2024-12-05"
            else prior_end if day <= "2025-12-30"
            else first_end if day <= "2026-01-08"
            else second_end
            for day in dates
        ]
    matrix = pd.DataFrame(price_columns, index=dates)
    histories = {
        "A": {
            code: {
                "2025-12-30": scores[code],
                "2026-01-02": scores[code],
                "2026-01-08": scores[code],
                "2026-01-12": scores[code],
            }
            for code in scores
        },
        "HK": {},
    }

    def fake_breadth(board: str):
        values = star_points if board == "star" else cyb_points
        return SimpleNamespace(points=[
            SimpleNamespace(
                date=day,
                over_pct=value,
                sh_close=100.0,
                over_pctile_1y=100.0 if i in (10, 16) else 0.0,
                under_pctile_1y=0.0 if i in (10, 16) else 100.0,
            )
            for i, (day, value) in enumerate(zip(dates, values))
        ])

    loaded = {}

    def fake_matrices(start_date: str, end_date: str):
        loaded["args"] = (start_date, end_date)
        return matrix, pd.DataFrame(), names, {}

    monkeypatch.setattr(market_endpoint, "_board_kdj_breadth", fake_breadth)
    monkeypatch.setattr(market_endpoint, "_load_oprisk_rank_matrices", fake_matrices)
    monkeypatch.setattr(
        market_endpoint, "_load_oprisk_score_histories", lambda latest: histories,
    )
    monkeypatch.setattr(
        market_endpoint,
        "_stock_score_periods",
        lambda *args: (_ for _ in ()).throw(AssertionError("sidecar 已覆盖评分")),
    )
    top5_modes: list[str] = []
    original_top5 = market_endpoint._oprisk_strategy_top5

    def spy_top5(*args, **kwargs):
        top5_modes.append(kwargs.get("segment_mode", "history"))
        return original_top5(*args, **kwargs)

    monkeypatch.setattr(market_endpoint, "_oprisk_strategy_top5", spy_top5)

    resp = market_endpoint._build_oprisk_strategy_summaries("2026-01-14")

    assert loaded["args"] == ("2024-12-02", "2026-01-14")
    assert resp.latest_date == "2026-01-14"
    assert resp.window_start == "2025-12-29"
    by_key = {item.key: item for item in resp.strategies}
    assert [item.key for item in resp.strategies] == [
        "cyb-return", "cyb-win", "star-return", "star-win",
    ]

    cyb_return = by_key["cyb-return"]
    assert [
        (seg.start, seg.end, seg.code, seg.name, seg.score, seg.top5_rank, seg.stage_return_pct)
        for seg in cyb_return.segments
    ] == [
        ("2025-12-30", "2026-01-05", "000005", "戊", 80.0, 4, 1.0),
        ("2026-01-08", "2026-01-14", "000005", "戊", 80.0, 4, 1.0),
    ]
    # 000004 评分 99 但不在 TOP5，四套策略都只能从 TOP5 中选最高分 000005。
    assert all(
        seg.code == "000005"
        for item in resp.strategies
        for seg in item.segments
    )
    assert all(
        seg.code != "000004"
        for item in resp.strategies
        for seg in item.segments
    )

    assert cyb_return.year.model_dump() == {
        "return_pct": 2.01,
        "win_rate": 100.0,
        "product": 2.01,
        "segments_count": 2,
        "valid_segments_count": 2,
        "rank": 1,
        "weight_pct": 33.4,
    }
    assert by_key["cyb-win"].year.rank == 2
    assert by_key["cyb-win"].year.weight_pct == 33.4
    assert by_key["star-return"].year.model_dump() == {
        "return_pct": 1.0,
        "win_rate": 100.0,
        "product": 1.0,
        "segments_count": 1,
        "valid_segments_count": 1,
        "rank": 3,
        "weight_pct": 16.6,
    }
    assert by_key["star-win"].year.rank == 4
    assert by_key["star-win"].year.weight_pct == 16.6

    # 因果口径：仅 2026-01-02 / 2026-01-12 两个单日段（科创板 01-12 风险值未上升）
    causal = market_endpoint._build_oprisk_strategy_summaries(
        "2026-01-14", segment_mode="causal",
    )
    assert causal.segment_mode == "causal"
    causal_by_key = {item.key: item for item in causal.strategies}
    assert [
        (seg.start, seg.end) for seg in causal_by_key["cyb-return"].segments
    ] == [
        ("2026-01-02", "2026-01-02"),
        ("2026-01-12", "2026-01-12"),
    ]
    assert [
        (seg.start, seg.end) for seg in causal_by_key["star-return"].segments
    ] == [("2026-01-02", "2026-01-02")]
    assert causal_by_key["cyb-return"].year.segments_count == 2
    assert causal_by_key["star-return"].year.segments_count == 1
    assert top5_modes.count("causal") == 6


def test_strategy_score_computes_missing_sidecar_score_once(monkeypatch):
    calls = []

    def fake_periods(market: str, code: str, end_date: str):
        calls.append((market, code, end_date))
        return {"2026-01-08": 88}

    monkeypatch.setattr(market_endpoint, "_stock_score_periods", fake_periods)
    cache: dict = {}
    assert market_endpoint._oprisk_strategy_score(
        "A", "000005", "2026-01-08", {}, cache, "2026-01-14",
    ) == 88.0
    assert market_endpoint._oprisk_strategy_score(
        "A", "000005", "2026-01-08", {}, cache, "2026-01-14",
    ) == 88.0
    assert calls == [("A", "000005", "2026-01-14")]
    assert market_endpoint._oprisk_strategy_score(
        "A", "000005", "2026-01-09", {}, cache, "2026-01-14",
    ) is None


def test_strategy_weight_excludes_negative_return_and_sets_zero():
    from api.v1.schemas.market import OpriskStrategySummary, OpriskStrategyYearMetric

    def summary(key: str, return_pct: float, product):
        return OpriskStrategySummary(
            key=key,
            board="cyb",
            board_label="创业板",
            mode="return",
            mode_label="收益榜",
            year=OpriskStrategyYearMetric(return_pct=return_pct, product=product),
        )

    summaries = [
        summary("positive-a", 100.0, 50.0),
        summary("negative", -50.0, -20.0),
        summary("zero-return", 0.0, 0.0),
        summary("positive-b", 200.0, 150.0),
        summary("no-product", 30.0, None),
    ]
    products = {
        "positive-a": 50.0,
        "negative": -20.0,
        "zero-return": 0.0,
        "positive-b": 150.0,
        "no-product": None,
    }
    returns = {
        "positive-a": 100.0,
        "negative": -50.0,
        "zero-return": 0.0,
        "positive-b": 200.0,
        "no-product": 30.0,
    }

    market_endpoint._apply_oprisk_strategy_weights(summaries, products, returns)

    assert [item.year.weight_pct for item in summaries] == [25.0, 0.0, 0.0, 75.0, 0.0]


def test_strategy_snapshot_roundtrip_and_replaces_old_snapshot(monkeypatch):
    import src.storage as storage
    from src.storage import DatabaseManager
    from api.v1.schemas.market import OpriskStrategySummariesResponse

    DatabaseManager.reset_instance()
    db = DatabaseManager(db_url="sqlite:///:memory:")
    try:
        monkeypatch.setattr(storage, "DatabaseManager", lambda: db)
        resp = OpriskStrategySummariesResponse(
            latest_date="2026-01-14",
            snapshot_version=market_endpoint._OPRISK_STRATEGY_SNAPSHOT_VERSION,
        )
        market_endpoint._save_oprisk_strategy_snapshot(resp)
        assert market_endpoint._load_oprisk_strategy_snapshot("2026-01-14") == resp
        assert market_endpoint._load_oprisk_strategy_snapshot("2026-01-13") is None

        causal = OpriskStrategySummariesResponse(
            latest_date="2026-01-14",
            snapshot_version=market_endpoint._OPRISK_STRATEGY_SNAPSHOT_VERSION,
            segment_mode="causal",
        )
        market_endpoint._save_oprisk_strategy_snapshot(causal, segment_mode="causal")
        assert market_endpoint._load_oprisk_strategy_snapshot("2026-01-14", "causal") == causal
        assert market_endpoint._load_oprisk_strategy_snapshot("2026-01-14", "history") == resp

        newer = OpriskStrategySummariesResponse(
            latest_date="2026-01-15",
            snapshot_version=market_endpoint._OPRISK_STRATEGY_SNAPSHOT_VERSION,
        )
        market_endpoint._save_oprisk_strategy_snapshot(newer)
        assert market_endpoint._load_oprisk_strategy_snapshot("2026-01-14") is None
        assert market_endpoint._load_oprisk_strategy_snapshot("2026-01-15") == newer
        # 历史口径换日不影响因果口径缓存
        assert market_endpoint._load_oprisk_strategy_snapshot("2026-01-14", "causal") == causal
    finally:
        DatabaseManager.reset_instance()


def test_rise_state_reports_current_trend_and_rising_boards():
    cycling = [1, 1, 1, 4, 4, 4, 1, 1, 1, 4, 4, 4]
    rise, trend = market_endpoint._oprisk_rank_rise_state([float(v) for v in cycling])
    assert rise == [(0, 4), (7, 11)]
    assert trend == 1
    _rise, falling_trend = market_endpoint._oprisk_rank_rise_state(
        [float(v) for v in [1, 1, 1, 4, 4, 4, 1, 1, 1]]
    )
    assert falling_trend == -1

    days = [f"2026-01-{i + 1:02d}" for i in range(len(cycling))]
    board_points = {
        "cyb": list(zip(days, [float(v) for v in cycling])),
        "star": list(zip(days, [float(v) for v in [1, 1, 1, 4, 4, 4, 1, 1, 1, 1, 1, 1]])),
    }
    assert market_endpoint._oprisk_rising_boards_from_points(board_points) == ["cyb"]


def test_strategy_snapshot_response_adds_current_rising_state(monkeypatch):
    from types import SimpleNamespace
    from api.v1.schemas.market import OpriskStrategySummariesResponse

    rising_points = [1, 1, 1, 4, 4, 4]
    falling_points = [1, 1, 1, 4, 4, 4, 1, 1, 1]

    def fake_breadth(board: str):
        values = rising_points if board == "cyb" else falling_points
        return SimpleNamespace(points=[
            SimpleNamespace(date=f"2026-01-{i + 1:02d}", over_pct=float(v))
            for i, v in enumerate(values)
        ])

    monkeypatch.setattr(market_endpoint, "_board_kdj_breadth", fake_breadth)
    resp = OpriskStrategySummariesResponse(latest_date="2026-01-06", snapshot_version=2)
    out = market_endpoint._with_current_oprisk_rising(resp)
    assert out.any_board_rising is True
    assert out.rising_boards == ["cyb"]


def test_causal_rising_state_is_causal_and_keeps_zigzag_history():
    # 科创板 2026-10-19~10-28 实际超买占比：10-19 见低 0.16，10-26 回升至 1.62，10-28 回落至 0.49
    star_oct = [0.49, 0.32, 0.16, 0.32, 0.49, 0.65, 1.13, 1.62, 1.62, 0.49]
    assert market_endpoint._oprisk_causal_rising(star_oct[:-3]) is True  # 10-23
    assert market_endpoint._oprisk_causal_rising(star_oct[:-2]) is True  # 10-26
    assert market_endpoint._oprisk_causal_rising(star_oct[:-1]) is True  # 10-27
    assert market_endpoint._oprisk_causal_rising(star_oct) is False      # 10-28 回撤 1.13 ≥ 1

    # 持续创新低不应被判成上升
    assert market_endpoint._oprisk_causal_rising([5.0, 4.0, 3.0, 2.0, 1.0]) is False
    assert market_endpoint._oprisk_causal_rising([]) is False

    # 历史 zigzag 分段统计口径保持不变：该段仅回升 1.46 pct < 2 pct，仍不确认上升段
    rise, trend = market_endpoint._oprisk_rank_rise_state([float(v) for v in star_oct])
    assert rise == []
    assert trend == 0
