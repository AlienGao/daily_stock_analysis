#!/usr/bin/env python3
"""晨间更新基金数据并预计算“基金全量”页面快照。

默认流程（适合每日上午手动或 cron 执行）：
    1. 更新 public_fund 基金基础信息；
    2. 拉取缺失的公募基金持仓报告期；
    3. 回填最近 10 个自然日基金净值；
    4. 计算净值区间涨幅、收益漂移次数和综合评分；
    5. 计算持仓偏移估算结果；
    6. 将以上结果写入 public_fund_snapshot，API 首次打开直接读取快照。

用法:
    python scripts/update_public_fund_snapshot.py
    python scripts/update_public_fund_snapshot.py --skip-input-updates
    nohup python scripts/update_public_fund_snapshot.py >> logs/public_fund_snapshot.log 2>&1 &
"""

from __future__ import annotations

import argparse
import importlib
import logging
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dotenv import load_dotenv

load_dotenv(ROOT / ".env")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("update_public_fund_snapshot")


def _run_backfill(module_name: str, argv: list[str], label: str) -> bool:
    """调用现有回填脚本的 main()，保留调用方 argv 并隔离单步失败。"""
    old_argv = list(sys.argv)
    try:
        sys.argv = [module_name.rsplit(".", 1)[-1] + ".py", *argv]
        module = importlib.import_module(module_name)
        result = module.main()
        if result not in (0, None):
            logger.error("%s failed with exit code %s", label, result)
            return False
        logger.info("%s completed", label)
        return True
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 1
        if code == 0:
            logger.info("%s completed", label)
            return True
        logger.error("%s exited with code %s", label, code)
        return False
    except Exception as exc:
        logger.error("%s failed: %s", label, exc)
        return False
    finally:
        sys.argv = old_argv


def _build_nav_overview_snapshot():
    """计算净值总览快照（含漂移次数、综合评分），返回 (nav_date, payload, drift_map)。"""
    from api.v1.endpoints.public_fund import (
        _nav_drift_counts,
        _nav_records,
        _nav_score_map,
    )
    from src.storage import DatabaseManager

    db = DatabaseManager()
    started = time.perf_counter()
    with db.get_session() as session:
        nav_date, records = _nav_records(session)
        drift_counts = _nav_drift_counts(session)
    drift_map = {
        str(code): {
            "cnt": int(values.get("cnt") or 0),
            "days": int(values.get("days") or 0),
        }
        for code, values in drift_counts.items()
    }
    score_map = _nav_score_map(records, drift_map)
    for rec in records:
        drift = drift_map.get(rec.get("ts_code")) or {}
        rec["drift2_cnt"] = drift.get("cnt")
        rec["drift_days"] = drift.get("days")
        rec["score"] = score_map.get(rec.get("ts_code"))
    payload = {
        "schema_version": 1,
        "nav_date": nav_date,
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "records": records,
    }
    logger.info(
        "nav overview snapshot computed: funds=%d drift_funds=%d elapsed=%.1fs",
        len(records), len(drift_map), time.perf_counter() - started,
    )
    return nav_date, payload, drift_map


def _build_nav_deviation_snapshot():
    """计算持仓偏移散点/明细快照，返回 (nav_date, payload)。"""
    from api.v1.endpoints.public_fund import _nav_deviation_records
    from src.storage import DatabaseManager

    db = DatabaseManager()
    started = time.perf_counter()
    with db.get_session() as session:
        nav_date, report_date, records, summary = _nav_deviation_records(session)
    payload = {
        "schema_version": 1,
        "nav_date": nav_date,
        "report_date": report_date,
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "summary": summary,
        "records": records,
    }
    logger.info(
        "nav deviation snapshot computed: funds=%d elapsed=%.1fs",
        len(records), time.perf_counter() - started,
    )
    return nav_date, payload


def refresh_public_fund_snapshots(*, update_inputs: bool = True) -> int:
    """更新输入数据并写入快照。返回 0 成功；1 快照失败；2 有输入更新失败但快照成功。"""
    from src.services.public_fund_snapshot_service import (
        PUBLIC_FUND_SNAPSHOT_NAV_DEVIATION,
        PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW,
        save_public_fund_snapshot,
    )
    from api.v1.endpoints.public_fund import _drift_save_db

    failures: list[str] = []
    if update_inputs:
        steps = [
            ("backfill_public_fund", [], "public_fund refresh"),
            ("backfill_public_fund_portfolio", ["--if-missing"], "fund portfolio refresh"),
            ("backfill_public_fund_nav", ["--recent-days", "10"], "fund nav refresh"),
        ]
        for module_name, argv, label in steps:
            if not _run_backfill(f"scripts.{module_name}", argv, label):
                failures.append(label)

    try:
        nav_date, overview_payload, drift_map = _build_nav_overview_snapshot()
        deviation_nav_date, deviation_payload = _build_nav_deviation_snapshot()
    except Exception as exc:
        logger.exception("Failed to compute public fund snapshots: %s", exc)
        return 1

    if nav_date != deviation_nav_date:
        logger.error(
            "Snapshot nav dates differ: overview=%s deviation=%s; aborting write",
            nav_date, deviation_nav_date,
        )
        return 1

    try:
        _drift_save_db(nav_date, drift_map)
        save_public_fund_snapshot(PUBLIC_FUND_SNAPSHOT_NAV_OVERVIEW, nav_date, overview_payload)
        save_public_fund_snapshot(PUBLIC_FUND_SNAPSHOT_NAV_DEVIATION, nav_date, deviation_payload)
    except Exception as exc:
        logger.exception("Failed to persist public fund snapshots: %s", exc)
        return 1

    logger.info(
        "Public fund snapshots saved: nav_date=%s overview_funds=%d deviation_funds=%d",
        nav_date, len(overview_payload["records"]), len(deviation_payload["records"]),
    )
    if failures:
        logger.warning("Public fund snapshots saved, but these input updates failed: %s", failures)
        return 2
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="更新公募基金数据并预计算基金全量页面快照")
    parser.add_argument(
        "--skip-input-updates",
        action="store_true",
        help="跳过基金基础信息/持仓/净值拉取，仅基于现有数据库重算并写入快照",
    )
    args = parser.parse_args(argv)
    return refresh_public_fund_snapshots(update_inputs=not args.skip_input_updates)


if __name__ == "__main__":
    sys.exit(main())
