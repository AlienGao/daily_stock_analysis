# -*- coding: utf-8 -*-
"""国家统计局宏观统计月报（固定资产投资 + 规上工业企业财务）API。

支持按「观察日」回放：截至所选日期已披露的各统计期最新版本，
以及「近 3 期 / 近 12 期 / 全部」区间切换。
"""

from __future__ import annotations

import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Query

router = APIRouter()

PROJECT_ROOT = Path(__file__).resolve().parents[3]
DB_PATH = PROJECT_ROOT / "data" / "nbs_industry.db"
CST = timezone(timedelta(hours=8))


def _connect_readonly(db_path: Path) -> sqlite3.Connection:
    """只读打开 SQLite；WAL 库无法创建 -shm 伴生文件时回退 immutable 只读。"""
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=15)
        # 真正做到首次读，触发 WAL/-shm 初始化可能抛出的 OperationalError
        conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchall()
        return conn
    except sqlite3.OperationalError:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        # 目录不可写（只读挂载/沙箱限制）时无法创建 -shm，immutable 只读不写伴生文件也不加锁
        return sqlite3.connect(f"file:{db_path}?mode=ro&immutable=1", uri=True, timeout=15)


def _load_rows(table: str, db_path: Path = DB_PATH) -> List[Dict[str, Any]]:
    if not db_path.exists():
        return []
    conn = _connect_readonly(db_path)
    conn.row_factory = sqlite3.Row
    try:
        cols = [c[1] for c in conn.execute(f"PRAGMA table_info({table})").fetchall()]
        if not cols:
            return []
        select_cols = ", ".join(cols)
        rows = conn.execute(f"SELECT {select_cols} FROM {table} ORDER BY period, available, id").fetchall()
    finally:
        conn.close()

    out: List[Dict[str, Any]] = []
    for r in rows:
        d = dict(r)
        if "industries_json" in d:
            d["industries"] = json.loads(d.pop("industries_json") or "[]")
        else:
            d.pop("industries_json", None)
        for k in ("revision",):
            d[k] = bool(d[k])
        out.append(d)
    return out


def _format_common(r: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "period": r["period"],
        "published": r["published"],
        "available": r["available"],
        "fetched": r["fetched"],
        "revision": r["revision"],
        "url": r["url"],
    }


def _format_industry(r: Dict[str, Any]) -> Dict[str, Any]:
    return {
        **_format_common(r),
        "profitGrowth": r["profit_growth"],
        "days": r["days"],
        "daysChange": r["days_change"],
        "inventory": r["inventory"],
        "inventoryChange": r["inventory_change"],
        "breadth": r["breadth"],
        "median": r["median"],
        "count": r["industry_count"],
        "valid": r["valid_count"],
        "positive": r["positive"],
        "zero": r["zero"],
        "negative": r["negative"],
        "turn": r["turn"],
        "loss": r["loss"],
        "industries": r["industries"],
    }


def _format_fai(r: Dict[str, Any]) -> Dict[str, Any]:
    return {
        **_format_common(r),
        "all": r["all_growth"],
        "nonstate": r["nonstate"],
        "infra": r["infra"],
        "equipment": r["equipment"],
        "construction": r["construction"],
        "electronics": r["electronics"],
        "info": r["info"],
        "internet": r["internet"],
        "power": r["power"],
        "utilities": r["utilities"],
        "scope": r["scope"],
    }


def _visible_latest(all_rows: List[Dict[str, Any]], as_of_day: str) -> List[Dict[str, Any]]:
    """截至观察日，每个统计期取当时最新已披露版本，按统计期升序。"""
    by_period: Dict[str, Dict[str, Any]] = {}
    for r in all_rows:
        if r["available"][:10] > as_of_day:
            continue
        cur = by_period.get(r["period"])
        if cur is None or (r["available"], r["id"]) > (cur["available"], cur["id"]):
            by_period[r["period"]] = r
    return [by_period[k] for k in sorted(by_period)]


@router.get("/overview")
def get_macro_overview(
    as_of: Optional[str] = Query(None, description="观察日 YYYY-MM-DD，按该日已披露版本回放"),
    span: str = Query("all", pattern="^(all|year|quarter)$", description="显示期数：all/year/quarter"),
) -> Dict[str, Any]:
    industry_rows = _load_rows("nbs_industry_releases")
    fai_rows = _load_rows("nbs_fai_releases")
    observation_dates = sorted({r["available"][:10] for r in [*industry_rows, *fai_rows]})
    today = datetime.now(CST).date().isoformat()
    if as_of:
        try:
            as_of_day = date.fromisoformat(as_of).isoformat()
        except ValueError:
            as_of_day = today
    else:
        as_of_day = today
    # 观察日晚于最新披露日时夹到最新披露日，与前端回放选择器保持一致
    if observation_dates and as_of_day > observation_dates[-1]:
        as_of_day = observation_dates[-1]

    ind_visible = _visible_latest(industry_rows, as_of_day)
    fai_visible = _visible_latest(fai_rows, as_of_day)
    span_n = {"quarter": 3, "year": 12, "all": None}[span]
    ind_shown = ind_visible[-span_n:] if span_n else ind_visible
    fai_shown = fai_visible[-span_n:] if span_n else fai_visible

    return {
        "source": "国家统计局",
        "as_of": as_of_day,
        "latest_observation_date": observation_dates[-1] if observation_dates else today,
        "observation_dates": observation_dates,
        "span": span,
        "latest_period": ind_visible[-1]["period"] if ind_visible else None,
        "industry": {
            "releases": [_format_industry(r) for r in ind_shown],
            "disclosures": [_format_common(r) for r in sorted(ind_visible, key=lambda x: x["available"], reverse=True)],
        },
        "fai": {
            "releases": [_format_fai(r) for r in fai_shown],
            "disclosures": [_format_common(r) for r in sorted(fai_visible, key=lambda x: x["available"], reverse=True)],
        },
    }


@router.get("/status")
def get_macro_status() -> Dict[str, Any]:
    ind = _load_rows("nbs_industry_releases")
    fai = _load_rows("nbs_fai_releases")
    return {
        "source": "国家统计局",
        "industry_periods": len({r["period"] for r in ind}),
        "fai_periods": len({r["period"] for r in fai}),
        "latest_industry_period": ind[-1]["period"] if ind else None,
        "latest_fai_period": fai[-1]["period"] if fai else None,
        "latest_fetched": max((r["fetched"] for r in [*ind, *fai]), default=None),
    }
