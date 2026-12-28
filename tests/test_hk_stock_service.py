# -*- coding: utf-8 -*-
import math
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from src.services.hk_stock_service import HkStockService


def _component(code: str, name: str):
    return SimpleNamespace(
        hk_code=code,
        to_dict=lambda: {
            "trade_date": "20260630",
            "hk_code": code,
            "name": name,
            "latest_price": 0.0,
            "pct_change": 0.0,
        }
    )


def _bar(
    trade_date: str,
    close: float,
    pct_chg: float | None = None,
    high: float | None = None,
    low: float | None = None,
    open_: float | None = None,
    volume: float | None = None,
):
    return SimpleNamespace(
        hk_code="",
        trade_date=trade_date,
        open=open_,
        high=close if high is None else high,
        low=close if low is None else low,
        close=close,
        volume=volume,
        pct_chg=pct_chg,
    )


def _kdj_bars(count: int, latest: str = "20260510"):
    latest_dt = datetime.strptime(latest, "%Y%m%d").date()
    start = latest_dt - timedelta(days=count - 1)
    bars = []
    for i in range(count):
        trade_date = (start + timedelta(days=i)).strftime("%Y%m%d")
        close = round(100 + 12 * math.sin(i / 7.0) + i * 0.25, 2)
        bars.append(
            _bar(
                trade_date,
                close,
                high=round(close + 1.5, 2),
                low=round(close - 1.5, 2),
                open_=round(close - 0.5, 2),
                volume=1000.0 + i,
            )
        )
    return bars


def test_list_components_uses_latest_market_trade_date_pct_change():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260630"
    db.list_hk_ggt_components.return_value = [
        _component("00700", "腾讯控股"),
        _component("09988", "阿里巴巴"),
    ]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {
        "00700": "20260630",
        "09988": "20260629",
    }
    db.batch_get_hk_stock_all_time_high.return_value = {
        "00700": 500.0,
        "09988": 180.0,
    }

    db.list_hk_stock_daily_bars_batch.return_value = {
        "00700": [
            _bar("20260629", 400.0, None),
            _bar("20260630", 410.0, 2.5),
        ],
        "09988": [_bar("20260629", 120.0, -3.0)],
    }

    result = HkStockService(db=db).list_components()

    assert result["trade_date"] == "20260630"
    by_code = {item["hk_code"]: item for item in result["items"]}
    assert by_code["00700"]["latest_price"] == 410.0
    assert by_code["00700"]["pct_change"] == 2.5
    assert by_code["00700"]["high_n_price"] == 500.0
    assert by_code["00700"]["drawdown_pct"] == -18.0
    assert by_code["09988"]["latest_price"] is None
    assert by_code["09988"]["pct_change"] is None
    assert by_code["09988"]["high_n_price"] is None
    assert by_code["09988"]["drawdown_pct"] is None


def test_list_components_recomputes_pct_change_from_latest_two_closes():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260706"
    db.list_hk_ggt_components.return_value = [
        _component("02650", "挚达科技"),
    ]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {
        "02650": "20260706",
    }
    db.list_hk_stock_daily_bars_batch.return_value = {
        "02650": [
            _bar("20260703", 20.48, None),
            _bar("20260706", 29.90, -4.75),
        ],
    }

    result = HkStockService(db=db).list_components()

    item = result["items"][0]
    assert item["latest_price"] == 29.90
    assert item["pct_change"] == 46.0


def test_list_components_includes_latest_boll_distances():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260706"
    db.list_hk_ggt_components.return_value = [
        _component("00700", "腾讯控股"),
    ]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {
        "00700": "20260706",
    }
    db.list_hk_stock_daily_bars_batch.return_value = {
        "00700": [
            _bar(f"202606{day:02d}", 100.0 + idx)
            for idx, day in enumerate(range(11, 31), start=1)
        ][:-6] + [
            _bar(f"202607{day:02d}", 114.0 + day)
            for day in range(1, 7)
        ],
    }

    result = HkStockService(db=db).list_components()

    item = result["items"][0]
    assert item["boll_mid"] == 110.5
    assert item["boll_upper"] == 122.0326
    assert item["boll_lower"] == 98.9674
    assert item["boll_mid_dist_pct"] == 8.6
    assert item["boll_upper_dist_pct"] == -1.67
    assert item["boll_lower_dist_pct"] == 21.25


def test_list_components_includes_latest_indicator_signals():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260630"
    db.list_hk_ggt_components.return_value = [
        _component("00700", "腾讯控股"),
        _component("09988", "阿里巴巴"),
    ]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {
        "00700": "20260630",
        "09988": "20260629",
    }
    rising_bars = [
        _bar(f"202606{day:02d}", 100.0 + day, volume=1000.0 + day * 10)
        for day in range(1, 31)
    ]
    db.list_hk_stock_daily_bars_batch.return_value = {
        "00700": rising_bars,
        "09988": rising_bars[:-1],
    }

    result = HkStockService(db=db).list_components()

    by_code = {item["hk_code"]: item for item in result["items"]}
    signals = by_code["00700"]["indicator_signals"]
    assert signals["date"] == "2026-06-30"
    assert [s["key"] for s in signals["items"]] == ["macd", "obv", "kdj", "rsi", "ma"]
    assert all(s["passed"] is True for s in signals["items"])
    assert by_code["09988"]["indicator_signals"] is None


def test_list_components_includes_latest_kdj_score_and_rating():
    db = MagicMock()
    latest = "20260510"
    db.get_latest_hk_ggt_trade_date.return_value = latest
    db.list_hk_ggt_components.return_value = [
        _component("00700", "腾讯控股"),
        _component("09988", "阿里巴巴"),
        _component("00005", "汇丰控股"),
    ]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {
        "00700": latest,
        "09988": "20260509",
        "00005": latest,
    }
    db.batch_get_hk_stock_all_time_high.return_value = {}
    full_bars = _kdj_bars(130, latest)
    db.list_hk_stock_daily_bars_batch.return_value = {
        "00700": full_bars,
        "09988": full_bars[:-1],
        "00005": _kdj_bars(30, latest),
    }

    result = HkStockService(db=db).list_components()

    by_code = {item["hk_code"]: item for item in result["items"]}
    assert by_code["00700"]["kdj_score"] == 43
    assert by_code["00700"]["kdj_rating"] == "观望"
    assert by_code["00700"]["trend_score"] == 69
    assert by_code["00700"]["opportunity_score"] == 36
    assert by_code["00700"]["overheat_score"] == 0
    assert by_code["09988"]["kdj_score"] is None
    assert by_code["09988"]["kdj_rating"] is None
    assert by_code["09988"]["trend_score"] is None
    assert by_code["09988"]["opportunity_score"] is None
    assert by_code["09988"]["overheat_score"] is None
    assert by_code["00005"]["kdj_score"] is None
    assert by_code["00005"]["kdj_rating"] is None
    db.list_hk_stock_daily_bars_batch.assert_called_once_with(
        ["00700", "09988", "00005"],
        start_date="20241206",
        end_date=latest,
    )


def test_list_components_includes_latest_drawdown_from_database_all_time_high():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260706"
    db.list_hk_ggt_components.return_value = [_component("00700", "腾讯控股")]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {"00700": "20260706"}
    db.batch_get_hk_stock_all_time_high.return_value = {"00700": 200.0}
    db.list_hk_stock_daily_bars_batch.return_value = {
        "00700": [
            _bar("20260701", 100.0),
            _bar("20260702", 120.0, high=150.0),
            _bar("20260703", 110.0),
            _bar("20260706", 90.0),
        ],
    }

    result = HkStockService(db=db).list_components()

    item = result["items"][0]
    assert item["high_n_price"] == 200.0
    assert item["drawdown_pct"] == -55.0
    assert item["latest_consecutive_drawdown_pct"] == -25.0
    assert item["latest_consecutive_drawdown_days"] == 2
    assert item["latest_consecutive_drawdown_start_date"] == "20260702"
    assert item["latest_consecutive_drawdown_end_date"] == "20260706"
    assert result["recent_trade_dates"] == ["20260706", "20260703", "20260702", "20260701"]


def test_list_components_returns_only_five_latest_trade_dates_for_recent_drawdown_filter():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260707"
    db.list_hk_ggt_components.return_value = [_component("00700", "腾讯控股")]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {"00700": "20260707"}
    db.batch_get_hk_stock_all_time_high.return_value = {"00700": 150.0}
    db.list_hk_stock_daily_bars_batch.return_value = {
        "00700": [
            _bar("20260701", 100.0),
            _bar("20260702", 101.0),
            _bar("20260703", 102.0),
            _bar("20260704", 103.0),
            _bar("20260705", 104.0),
            _bar("20260706", 105.0),
            _bar("20260707", 106.0),
        ],
    }

    result = HkStockService(db=db).list_components()

    assert result["recent_trade_dates"] == [
        "20260707",
        "20260706",
        "20260705",
        "20260704",
        "20260703",
    ]


def test_list_components_skips_single_day_drop_for_latest_consecutive_drawdown():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260707"
    db.list_hk_ggt_components.return_value = [_component("00700", "腾讯控股")]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {"00700": "20260707"}
    db.batch_get_hk_stock_all_time_high.return_value = {"00700": 150.0}
    db.list_hk_stock_daily_bars_batch.return_value = {
        "00700": [
            _bar("20260701", 100.0),
            _bar("20260702", 95.0),
            _bar("20260703", 90.0),
            _bar("20260706", 92.0),
            _bar("20260707", 91.0),
        ],
    }

    item = HkStockService(db=db).list_components()["items"][0]

    assert item["latest_consecutive_drawdown_pct"] == -10.0
    assert item["latest_consecutive_drawdown_days"] == 2
    assert item["latest_consecutive_drawdown_start_date"] == "20260701"
    assert item["latest_consecutive_drawdown_end_date"] == "20260703"


def test_list_components_fills_blank_name_from_stock_index():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260710"
    db.list_hk_ggt_components.return_value = [
        _component("00522", ""),
    ]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {}
    db.list_hk_stock_daily_bars_batch.return_value = {}

    with patch("src.services.hk_stock_service.get_index_stock_name", return_value="ASMPT"):
        result = HkStockService(db=db).list_components()

    assert result["items"][0]["name"] == "ASMPT"


def test_list_components_refreshes_ggt_snapshot_before_reading_latest_date():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260709"
    db.list_hk_ggt_components.return_value = [
        _component("00700", "腾讯控股"),
    ]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {
        "00700": "20260709",
    }
    db.list_hk_stock_daily_bars_batch.return_value = {
        "00700": [
            _bar("20260708", 500.0),
            _bar("20260709", 510.0),
        ],
    }

    with patch("data_provider.akshare_fetcher.AkshareFetcher") as fetcher_cls, \
            patch("src.services.hk_ggt_monitor_service.get_market_now") as get_market_now:
        get_market_now.return_value.strftime.return_value = "20260709"
        fetcher_cls.return_value.fetch_hk_ggt_components.return_value = [
            {"hk_code": "00700", "name": "腾讯控股"},
        ]
        service = HkStockService(db=db)
        with patch.object(service, "backfill_daily", return_value=2) as backfill:
            result = service.list_components(refresh=True)

    db.replace_hk_ggt_components.assert_called_once_with(
        "20260709",
        [{"hk_code": "00700", "name": "腾讯控股"}],
    )
    backfill.assert_called_once()
    assert result["trade_date"] == "20260709"


def test_list_components_refreshes_latest_prices_before_pct_change_sorting():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260730"
    db.list_hk_ggt_components.return_value = [
        _component("00668", "安克创新"),
        _component("01876", "百威亚太"),
    ]
    db.batch_get_latest_hk_stock_daily_trade_date.return_value = {
        "00668": "20260729",
        "01876": "20260729",
    }
    db.list_hk_stock_daily_bars_batch.return_value = {
        "00668": [
            _bar("20260728", 107.30),
            _bar("20260729", 114.90),
        ],
        "01876": [
            _bar("20260728", 6.93),
            _bar("20260729", 7.50),
        ],
    }
    service = HkStockService(db=db)

    stale = service.list_components()
    stale_by_code = {item["hk_code"]: item for item in stale["items"]}
    assert stale_by_code["01876"]["pct_change"] == 8.23
    assert stale_by_code["00668"]["pct_change"] == 7.08

    def sync_latest_daily(**_kwargs):
        db.batch_get_latest_hk_stock_daily_trade_date.return_value = {
            "00668": "20260730",
            "01876": "20260730",
        }
        db.list_hk_stock_daily_bars_batch.return_value = {
            "00668": [
                _bar("20260729", 107.30),
                _bar("20260730", 118.30),
            ],
            "01876": [
                _bar("20260729", 6.93),
                _bar("20260730", 7.05),
            ],
        }
        return 4

    with patch("src.services.hk_ggt_monitor_service.HkGgtMonitorService"), \
            patch("src.services.hk_stock_service.get_market_now", return_value=datetime(2026, 7, 30, 16, 10)), \
            patch.object(service, "backfill_daily", side_effect=sync_latest_daily) as backfill:
        refreshed = service.list_components(refresh=True)

    backfill.assert_called_once_with(
        codes=["00668", "01876"],
        start_date="20260131",
        end_date="20260730",
    )
    refreshed_by_code = {item["hk_code"]: item for item in refreshed["items"]}
    assert refreshed_by_code["00668"]["latest_price"] == 118.30
    assert refreshed_by_code["00668"]["pct_change"] == 10.25
    assert refreshed_by_code["01876"]["latest_price"] == 7.05
    assert refreshed_by_code["01876"]["pct_change"] == 1.73

    sorted_codes = [
        item["hk_code"]
        for item in sorted(
            refreshed["items"],
            key=lambda item: item["pct_change"],
            reverse=True,
        )
    ]
    assert sorted_codes == ["00668", "01876"]


def test_scan_recent_decline_endings_finds_ended_decline_with_rebound():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260710"
    db.list_hk_ggt_components.return_value = [
        _component("00700", "腾讯控股"),
        _component("09988", "阿里巴巴"),
    ]
    db.list_hk_stock_daily_bars_batch.return_value = {
        # 0707-0708 连跌后 0709-0710 连收两根阳线：止跌且结束日在近 3 日窗口内
        "00700": [
            _bar("20260706", 100.0, open_=102.0),
            _bar("20260707", 95.0, open_=100.0),
            _bar("20260708", 90.0, open_=95.0),
            _bar("20260709", 93.0, open_=91.0),
            _bar("20260710", 96.0, open_=94.0),
        ],
        # 连跌延续到最新交易日：未止跌，应排除
        "09988": [
            _bar("20260706", 50.0, open_=51.0),
            _bar("20260707", 49.0, open_=50.0),
            _bar("20260708", 48.0, open_=49.0),
            _bar("20260709", 47.0, open_=48.0),
            _bar("20260710", 46.0, open_=47.0),
        ],
    }
    service = HkStockService(db=db)
    with patch.object(service, "_trigger_backfill_async"):
        result = service.scan_recent_decline_endings(days=3)

    assert result["trade_date"] == "20260710"
    assert result["recent_trade_dates"] == ["20260710", "20260709", "20260708"]
    assert result["total"] == 1
    item = result["items"][0]
    assert item["hk_code"] == "00700"
    assert item["name"] == "腾讯控股"
    assert item["decline_days"] == 2
    assert item["drawdown_pct"] == -10.0
    assert item["start_date"] == "20260706"
    assert item["end_date"] == "20260708"
    assert item["rebound_pct"] == 6.67
    assert item["rebound_days"] == 2
    assert item["latest_trade_date"] == "20260710"
    assert result["summary"]["avg_decline_days"] == 2.0
    assert result["summary"]["avg_drawdown_pct"] == -10.0
    assert result["summary"]["avg_rebound_pct"] == 6.67
    assert result["summary"]["decline_days_dist"] == {"2": 1}


def test_scan_recent_decline_endings_requires_two_bullish_candles():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260710"
    db.list_hk_ggt_components.return_value = [
        _component("00005", "汇丰控股"),
        _component("00006", "电能实业"),
        _component("00007", "长江基建"),
    ]
    db.list_hk_stock_daily_bars_batch.return_value = {
        # 连跌后首日收阳，次日收涨但为阴线（收 < 开）：不足两根阳线，应排除
        "00005": [
            _bar("20260706", 100.0, open_=102.0),
            _bar("20260707", 95.0, open_=100.0),
            _bar("20260708", 90.0, open_=95.0),
            _bar("20260709", 93.0, open_=91.0),
            _bar("20260710", 95.0, open_=96.5),
        ],
        # 连跌后首日为十字星（收 == 开），次日收阳：首日非阳线，应排除
        "00006": [
            _bar("20260706", 100.0, open_=102.0),
            _bar("20260707", 95.0, open_=100.0),
            _bar("20260708", 90.0, open_=95.0),
            _bar("20260709", 93.0, open_=93.0),
            _bar("20260710", 96.0, open_=94.0),
        ],
        # 连跌结束于最新交易日的前一日，之后仅一根阳线：无法连收两根阳线，应排除
        "00007": [
            _bar("20260706", 100.0, open_=102.0),
            _bar("20260707", 95.0, open_=100.0),
            _bar("20260708", 90.0, open_=95.0),
            _bar("20260709", 93.0, open_=91.0),
        ],
    }
    service = HkStockService(db=db)
    with patch.object(service, "_trigger_backfill_async"):
        result = service.scan_recent_decline_endings(days=3)

    assert result["total"] == 0
    assert result["items"] == []
    assert result["summary"] == {}


def test_scan_recent_decline_endings_excludes_ongoing_and_out_of_window_declines():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = "20260710"
    db.list_hk_ggt_components.return_value = [
        _component("00001", "长江和记"),
        _component("00002", "中电控股"),
    ]
    db.list_hk_stock_daily_bars_batch.return_value = {
        # 连跌延续到最新交易日（未结束）
        "00001": [
            _bar("20260708", 60.0, open_=61.0),
            _bar("20260709", 58.0, open_=60.0),
            _bar("20260710", 56.0, open_=58.0),
        ],
        # 连跌已结束且随后连收两根阳线，但结束日超出近 3 日窗口
        "00002": [
            _bar("20260701", 30.0, open_=31.0),
            _bar("20260702", 29.0, open_=30.0),
            _bar("20260703", 28.0, open_=29.0),
            _bar("20260706", 29.5, open_=28.5),
            _bar("20260707", 30.0, open_=29.2),
            _bar("20260708", 30.5, open_=29.8),
            _bar("20260709", 31.0, open_=30.2),
            _bar("20260710", 31.5, open_=30.8),
        ],
    }
    service = HkStockService(db=db)
    with patch.object(service, "_trigger_backfill_async"):
        result = service.scan_recent_decline_endings(days=3)

    assert result["total"] == 0
    assert result["items"] == []
    assert result["summary"] == {}


def test_scan_recent_decline_endings_returns_empty_without_components():
    db = MagicMock()
    db.get_latest_hk_ggt_trade_date.return_value = ""
    db.list_hk_ggt_components.return_value = []

    service = HkStockService(db=db)
    with patch.object(service, "_trigger_backfill_async"):
        result = service.scan_recent_decline_endings(days=3)

    assert result["trade_date"] == ""
    assert result["total"] == 0
    assert result["items"] == []
