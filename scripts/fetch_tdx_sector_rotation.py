# -*- coding: utf-8 -*-
"""同步通达信行业阶段 / 涨停热度盘后快照到独立 SQLite。

数据来源：https://zacharyvo.github.io/environment/ 公开研究快照
  - 市场成交与行业指数：通达信盘后包（30 个一级行业 sh881xxx + 113 个二级行业）
  - 涨停名单：东方财富涨停池
  - 阶段判定 / 成交额占比 / 相对沪深 300 超额 / 五日份额变化均由源站预计算

入库到独立 SQLite（data/tdx_sector.db），不触碰主库：
  - rotation(day, sectors_json, heat_json, pool_complete)
  - leaders(day, payload_json)
  - meta(key, value)

每日 --discover-only 管线在 20:00 之后调用，源站通常在 17:58 前完成归档。
源站不可用时保留上一次成功同步的快照，不覆盖既有数据。
"""

from __future__ import annotations

import argparse
import json
import logging
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = PROJECT_ROOT / "data" / "tdx_sector.db"
BASE_URL = "https://zacharyvo.github.io/environment"
SYNC_INTERVAL = 3600  # 进程内/库内一小时内不重复请求
KEEP_DAYS = 120
USER_AGENT = "Mozilla/5.0 (compatible; daily-stock-analysis/1.0)"


def _get_json(url: str, timeout: int = 25, retries: int = 2) -> Any:
    last_err: Optional[Exception] = None
    for attempt in range(retries + 1):
        try:
            resp = requests.get(
                url,
                timeout=timeout,
                headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
            )
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            if attempt < retries:
                time.sleep(1.0 * (attempt + 1))
    raise RuntimeError(f"获取 {url} 失败: {last_err}")


def _init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS rotation (
            day TEXT PRIMARY KEY,
            sectors_json TEXT NOT NULL,
            heat_json TEXT NOT NULL,
            pool_complete INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS leaders (
            day TEXT PRIMARY KEY,
            payload_json TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS ladder (
            day TEXT PRIMARY KEY,
            direct_json TEXT NOT NULL,
            ladder_json TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """
    )


def _meta(conn: sqlite3.Connection, key: str) -> Optional[str]:
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row[0] if row else None


def _set_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta(key, value) VALUES(?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, value),
    )


def collect(db_path: Path = DEFAULT_DB, force: bool = False) -> Dict[str, Any]:
    """同步最近 120 个交易日的通达信行业快照；返回本次结果摘要。"""
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30)
    try:
        _init_db(conn)
        last_sync = _meta(conn, "synced_ts")
        if not force and last_sync and time.time() - float(last_sync) < SYNC_INTERVAL:
            days = conn.execute("SELECT COUNT(*) FROM rotation").fetchone()[0]
            return {"skipped": True, "days": days, "as_of": _meta(conn, "as_of")}

        manifest = _get_json(f"{BASE_URL}/data/manifest.json")
        if manifest.get("format") != 1 or manifest.get("mode") != "public":
            raise RuntimeError("参考站数据清单格式已变更")
        versions = manifest.get("versions") or []
        if not versions:
            raise RuntimeError("参考站暂无完整归档")
        previous_index = _meta(conn, "index_key")
        index_key = versions[-1]["index"]
        if not force and index_key == previous_index:
            days = conn.execute("SELECT COUNT(*) FROM rotation").fetchone()[0]
            _set_meta(conn, "synced_ts", str(time.time()))
            return {"skipped": True, "days": days, "as_of": _meta(conn, "as_of"), "index_key": index_key}

        index = _get_json(f"{BASE_URL}/data/{index_key}.json")
        daily = index.get("daily") or {}
        if not daily:
            raise RuntimeError("参考站索引中无交易日记录")
        days_all = sorted(daily.keys())
        latest_day = days_all[-1]
        months = index.get("months") or {}
        # 取最新日所在月及前两个月，保证足够 20+ 个交易日与月初回看
        latest_month = latest_day[:7]
        month_keys = sorted(k for k in months.keys() if k <= latest_month)[-3:]
        rotation_keys = []
        trend_keys = []
        for mk in month_keys:
            rk = (months.get(mk) or {}).get("rotation")
            if rk and rk not in rotation_keys:
                rotation_keys.append(rk)
            tk = (months.get(mk) or {}).get("trend")
            if tk and tk not in trend_keys:
                trend_keys.append(tk)

        records: Dict[str, Dict[str, Any]] = {}
        for key in rotation_keys:
            part = _get_json(f"{BASE_URL}/data/{key}.json")
            if not isinstance(part, list):
                continue
            for item in part:
                day = item.get("day")
                if not day:
                    continue
                records[day] = {
                    "sectors": item.get("sectors") or {},
                    "heat": item.get("heat") or {},
                    "pool_complete": bool(item.get("poolComplete", False)),
                }

        if not records:
            raise RuntimeError("未取到任何行业演化记录")

        # 涨停梯队汇总指标（涨停池/炸板/封板率/晋级率/首板连板高度与流通市值分档）
        ladder_records: Dict[str, Dict[str, Any]] = {}
        for key in trend_keys:
            try:
                part = _get_json(f"{BASE_URL}/data/{key}.json")
            except Exception as exc:  # noqa: BLE001
                logger.debug("trend 快照 %s 获取失败: %s", key, exc)
                continue
            if not isinstance(part, list):
                continue
            for item in part:
                day = item.get("day")
                if not day:
                    continue
                direct = item.get("direct") or {}
                ladder_records[day] = {
                    "direct": {
                        k: direct.get(k)
                        for k in ("limits", "broken", "seal", "promotion", "wins", "sample", "promoted")
                    },
                    "ladder": item.get("ladder") or {},
                }

        # 同步最近 20 个交易日的涨停明细，供历史观察日切换与涨停梯队复刻
        from concurrent.futures import ThreadPoolExecutor

        leader_by_day: Dict[str, Dict[str, Any]] = {}
        detail_days = days_all[-20:]

        def _fetch_detail(day: str) -> tuple[str, Dict[str, Any]]:
            dk = (daily.get(day) or {}).get("detail")
            if not dk:
                return day, {}
            try:
                payload = _get_json(f"{BASE_URL}/data/{dk}.json", timeout=20, retries=1)
                return day, payload.get("leaders") or {}
            except Exception as exc:  # noqa: BLE001
                logger.debug("detail 快照 %s 获取失败: %s", day, exc)
                return day, {}

        with ThreadPoolExecutor(max_workers=3) as pool:
            for day, payload in pool.map(_fetch_detail, detail_days):
                if payload:
                    leader_by_day[day] = payload

        with conn:
            for day, rec in records.items():
                conn.execute(
                    "INSERT INTO rotation(day, sectors_json, heat_json, pool_complete) "
                    "VALUES(?, ?, ?, ?) "
                    "ON CONFLICT(day) DO UPDATE SET "
                    "sectors_json=excluded.sectors_json, heat_json=excluded.heat_json, "
                    "pool_complete=excluded.pool_complete",
                    (
                        day,
                        json.dumps(rec["sectors"], ensure_ascii=False, separators=(",", ":")),
                        json.dumps(rec["heat"], ensure_ascii=False, separators=(",", ":")),
                        1 if rec["pool_complete"] else 0,
                    ),
                )
            for day, rec in ladder_records.items():
                conn.execute(
                    "INSERT INTO ladder(day, direct_json, ladder_json) VALUES(?, ?, ?) "
                    "ON CONFLICT(day) DO UPDATE SET "
                    "direct_json=excluded.direct_json, ladder_json=excluded.ladder_json",
                    (
                        day,
                        json.dumps(rec["direct"], ensure_ascii=False, separators=(",", ":")),
                        json.dumps(rec["ladder"], ensure_ascii=False, separators=(",", ":")),
                    ),
                )
            for day, payload in leader_by_day.items():
                conn.execute(
                    "INSERT INTO leaders(day, payload_json) VALUES(?, ?) "
                    "ON CONFLICT(day) DO UPDATE SET payload_json=excluded.payload_json",
                    (day, json.dumps(payload, ensure_ascii=False, separators=(",", ":"))),
                )
            # 只保留最近 KEEP_DAYS 个交易日，控制文件体积（基于库内全部日期，避免截断历史）
            all_days = sorted({r[0] for r in conn.execute("SELECT day FROM rotation")})
            keep = all_days[-KEEP_DAYS:]
            if keep:
                conn.execute("DELETE FROM rotation WHERE day < ?", (keep[0],))
                conn.execute("DELETE FROM leaders WHERE day < ?", (keep[0],))
                conn.execute("DELETE FROM ladder WHERE day < ?", (keep[0],))
            _set_meta(conn, "index_key", index_key)
            _set_meta(conn, "as_of", max(records.keys()))
            _set_meta(conn, "built", str(manifest.get("built") or ""))
            _set_meta(conn, "synced_ts", str(time.time()))
            _set_meta(conn, "synced_at", datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds"))

        return {
            "skipped": False,
            "days": conn.execute("SELECT COUNT(*) FROM rotation").fetchone()[0],
            "as_of": _meta(conn, "as_of"),
            "index_key": index_key,
            "ladder_days": len(ladder_records),
            "leader_days": len(leader_by_day),
            "leaders": len(leader_by_day.get(latest_day) or {}),
        }
    finally:
        conn.close()


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="同步通达信行业阶段盘后快照")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB, help="本地 SQLite 路径")
    parser.add_argument("--force", action="store_true", help="强制重新同步（忽略 1 小时缓存与索引相同判断）")
    parser.add_argument("--quiet", action="store_true", help="静默模式")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING if args.quiet else logging.INFO, format="%(message)s")
    try:
        result = collect(args.db, force=args.force)
    except Exception as exc:  # noqa: BLE001
        logger.warning("通达信行业快照同步失败（保留既有缓存）: %s", exc)
        return 1
    if not args.quiet:
        logger.info("通达信行业快照同步完成: %s", result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
