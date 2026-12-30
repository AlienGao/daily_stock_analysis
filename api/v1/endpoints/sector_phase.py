"""行业阶段 / 涨停热度演化数据（短线页：申万一级成交阶段 + 申万二级涨停热度）。

口径：
- 行业成交阶段（行业阶段页）：申万 2021 一级行业 31 个，直接取 sw_index_daily 的
  amount / pct_change，相对沪深 300 计算超额，按成交占比相对不含当日的前十日中位数
  的倍数与超额表现划分「启动期 / 持续走强 / 高潮期 / 退潮期 / 观察中」。
- 涨停热度（行业阶段页 + 涨停梯队页）：申万二级行业（sw_index_daily L2 公开 124 个），
  涨停明细取 limit_list_daily（Tushare limit_list_d），经 sw_index_member 精确归属
  到申万二级，再按 sw_index_basic.parent_code 汇总到一级。
- 若本地申万数据缺失，回退参考站通达信快照，再回退同花顺本地聚合。
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Query

router = APIRouter()

ROOT = Path(__file__).resolve().parents[3]
DB_PATH = ROOT / "data" / "stock_analysis.db"
TDX_DB_PATH = ROOT / "data" / "tdx_sector.db"
TOP_N = 30
DAYS = 20
SW_HISTORY_DAYS = 60
CACHE_TTL = 600
TDX_SYNC_INTERVAL = 3600

_lock = threading.Lock()
_cache: Dict[str, Any] = {"key": None, "ts": 0.0, "payload": None}

STAGES = ["启动期", "持续走强", "高潮期", "退潮期", "观察中", "资料不足"]


def _median(values: List[float]) -> Optional[float]:
    if not values:
        return None
    s = sorted(values)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def _fmt(v: Optional[float], nd: int = 2) -> Optional[float]:
    return None if v is None else round(float(v), nd)


def _phase_price(relative: Optional[float], change: Optional[float], prev_share: Optional[float],
                 excess: Optional[float], excess3: Optional[float], win3: int) -> tuple[str, str]:
    if relative is None or excess is None:
        return "资料不足", "缺可核实的成交占比或超额收益"
    if relative >= 1.5 and excess > 0:
        return "高潮期", f"成交占比达到前十日中位数的 {relative:.2f} 倍，跑赢沪深300"
    if prev_share and prev_share > 0 and change is not None and (change / prev_share) <= -0.2 and excess < 0:
        return "退潮期", f"成交占比较昨日缩减 {abs(change / prev_share) * 100:.1f}%，跑输沪深300"
    if relative >= 1.15 and excess > 0.5:
        return "启动期", f"成交占比升至基准的 {relative:.2f} 倍，超额 +{excess:.2f} 个百分点"
    if excess3 is not None and win3 >= 2 and excess3 >= 1.0:
        return "持续走强", f"近三日至少两日跑赢，累计超额 +{excess3:.2f} 个百分点"
    return "观察中", f"成交占比为基准的 {relative:.2f} 倍，尚未触发阶段规则"


def _phase_heat(n: int, prev_n: Optional[int], path: List[int], repeat: int, total: int) -> tuple[str, str]:
    share = 100.0 * n / total if total else 0.0
    if n >= 5 and share >= 9.0:
        return "高潮期", f"{n} 家，占涨停池 {share:.1f}%"
    if prev_n is not None:
        drop = (prev_n - n) / prev_n if prev_n > 0 else 0.0
        if n < prev_n and drop >= 0.5:
            return "退潮期", f"比上日减少 {round(drop * 100)}%"
        if len(path) >= 3 and path[-1] < path[-2] < path[-3] and path[0] > 0 and (path[0] - n) / path[0] >= 0.5:
            return "退潮期", f"连续两日减少，累计下降 {round((path[0] - n) / path[0] * 100)}%"
        if n - prev_n >= 2:
            return "启动期", f"比上日新增 {n - prev_n} 家"
        if prev_n >= 2 and repeat >= 1:
            return "持续走强", f"上日 {prev_n} 家，今日连板 {repeat} 家"
    if len(path) >= 3 and all(x >= 2 for x in path):
        return "持续走强", "连续三日至少 2 家"
    return "观察中", "热度分散或方向尚未持续"


def _load_raw(conn: sqlite3.Connection) -> Dict[str, Any]:
    # 最近 21 个交易日（多取 1 日用于计算上日变化）
    dates = [r[0] for r in conn.execute(
        "SELECT DISTINCT date FROM stock_daily ORDER BY date DESC LIMIT ?", (DAYS + 1,)
    )]
    dates.sort()
    if not dates:
        return {"dates": [], "price": {}, "hs300": {}, "heat": {}, "leaders": {}}
    placeholders = ",".join("?" for _ in dates)

    # 行业成交额与成交额加权涨跌幅
    price: Dict[str, Dict[str, Dict[str, float]]] = defaultdict(dict)
    sql = f"""
        SELECT s.date, m.industry_name,
               SUM(s.amount) AS amt,
               SUM(s.amount * s.pct_chg) AS weighted_pct,
               COUNT(*) AS n
        FROM stock_daily s
        JOIN ths_industry_map m ON m.stock_code = s.code
        WHERE s.date IN ({placeholders})
          AND s.amount IS NOT NULL AND s.amount > 0
          AND s.pct_chg IS NOT NULL
        GROUP BY s.date, m.industry_name
    """
    for d, name, amt, wp, n in conn.execute(sql, dates):
        if name:
            price[d][name] = {"amt": float(amt), "wp": float(wp), "n": int(n)}

    # 沪深 300 涨跌幅
    hs300: Dict[str, float] = {}
    for d, pct in conn.execute(
        f"SELECT trade_date, pct_chg FROM index_daily WHERE ts_code='000300.SH' AND trade_date IN ({placeholders})",
        [d.replace("-", "") for d in dates],
    ):
        if pct is not None:
            hs300[f"{d[:4]}-{d[4:6]}-{d[6:8]}"] = float(pct)

    # 涨停池（按 ths_industry_map 统一映射到同花顺行业）
    d_place = ",".join("?" for _ in dates)
    ldates = [d.replace("-", "") for d in dates]
    heat: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
    leaders: Dict[str, Dict[str, Any]] = {}
    sql_heat = f"""
        SELECT l.trade_date, l.code, l.name, l.limit_times, l.first_seal_time,
               l.last_seal_time, l.open_times, l.float_market_cap, l.seal_amount,
               l.pct_chg, m.industry_name
        FROM limit_pool l
        LEFT JOIN ths_industry_map m ON m.stock_code = l.code
        WHERE l.trade_date IN ({d_place})
          AND (l.limit_type='U' OR l.limit_type IS NULL OR l.limit_type='')
    """
    for td, code, name, times, first, last, opens, fmv, seal, pct, ind in conn.execute(sql_heat, ldates):
        d = f"{td[:4]}-{td[4:6]}-{td[6:8]}"
        bucket = heat[d]
        industry = ind or "未分类"
        rec = bucket.setdefault(industry, {"n": 0, "repeat": 0})
        rec["n"] += 1
        if (times or 1) > 1:
            rec["repeat"] += 1
        if d == dates[-1]:
            seal_yi = (seal or 0) / 1e8
            # 历史 limit_pool.seal_amount 曾以放大约 1e4 倍的单位入库，超过流通市值时自动归一
            if fmv and seal and seal > fmv:
                seal_yi /= 1e4
            leaders[code] = {
                "code": code,
                "name": name,
                "sector": industry,
                "boards": int(times or 1),
                "first": first,
                "last": last,
                "openings": int(opens or 0),
                "float_value": _fmt((fmv or 0) / 1e8, 2),
                "seal_amount": _fmt(seal_yi, 2),
                "pct_chg": _fmt(pct, 2),
            }
    return {"dates": dates, "price": price, "hs300": hs300, "heat": heat, "leaders": leaders}


def _transform_leaders(
    payload_json: Optional[str],
    industry_set: set[str],
    use_secondary: bool = False,
) -> Dict[str, Any]:
    leaders: Dict[str, Any] = {}
    if not payload_json:
        return leaders
    for code, v in json.loads(payload_json).items():
        related = v.get("related")
        secondary = v.get("sector")
        # 涨停梯队页按参考站口径以二级行业作为「所属行业」，与涨停热度矩阵一致；
        # 行业阶段页沿用一级行业（related）匹配 30 个通达信一级行业。
        display_sector = secondary if use_secondary else related
        leaders[code] = {
            "code": code,
            "name": v.get("name"),
            "sector": display_sector,
            "sub_sector": secondary,
            "related": related in industry_set,
            "related_name": related,
            "boards": int(v.get("boards") or 1),
            "first": v.get("first"),
            "last": v.get("last"),
            "openings": int(v.get("openings") or 0),
            "float_value": _fmt(v.get("floatValue"), 2),
            "seal_amount": _fmt(v.get("sealed"), 2),
            "amount": _fmt(v.get("amount"), 2),
            "pct_chg": _fmt(v.get("pct"), 2),
            "turn": _fmt(v.get("turn"), 2),
        }
    return leaders


def _load_tdx_payload() -> Optional[Dict[str, Any]]:
    """读取本地同步的通达信行业盘后快照（scripts/fetch_tdx_sector_rotation.py）。

    返回与前端 SectorPhasesResponse 兼容的结构；字段含义与参考站完全一致：
      - sectors: 30 个通达信一级行业（成交额占比 / 相对沪深 300 超额 / 阶段）
      - heat: 113 个通达信二级行业涨停热度
      - leaders: 当日涨停股（封单金额、流通市值、成交额均为亿元）
    """
    if not TDX_DB_PATH.exists():
        return None
    conn = sqlite3.connect(f"file:{TDX_DB_PATH}?mode=ro", uri=True, timeout=15)
    try:
        rows = conn.execute(
            "SELECT day, sectors_json, heat_json, pool_complete FROM rotation "
            "ORDER BY day DESC LIMIT ?",
            (DAYS,),
        ).fetchall()
        if len(rows) < 2:
            return None
        rows.reverse()
        rotation: List[Dict[str, Any]] = []
        for day, sectors_json, heat_json, pool_complete in rows:
            sectors_raw = json.loads(sectors_json)
            heat_raw = json.loads(heat_json)
            pool_total = sum(int(v.get("n") or 0) for v in heat_raw.values())
            rotation.append({
                "day": day,
                "pool_total": pool_total,
                "pool_complete": bool(pool_complete),
                "sectors": {v["name"]: v for v in sectors_raw.values()},
                "heat": {v["name"]: v for v in heat_raw.values()},
            })
        last = rotation[-1]
        industries = list(last["sectors"].keys())
        industry_set = set(industries)
        heat_industries = list(last["heat"].keys())

        leader_row = conn.execute(
            "SELECT payload_json FROM leaders ORDER BY day DESC LIMIT 1"
        ).fetchone()
        leaders = _transform_leaders(leader_row[0] if leader_row else None, industry_set)
        return {
            "as_of": last["day"],
            "days": len(rotation),
            "industries": industries,
            "heat_industries": heat_industries,
            "rotation": rotation,
            "leaders": leaders,
            "source": "tdx",
        }
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def _load_tdx_ladder(day: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """读取涨停梯队指标与每日涨停名单（复刻参考站 #ladder）。"""
    if not TDX_DB_PATH.exists():
        return None
    conn = sqlite3.connect(f"file:{TDX_DB_PATH}?mode=ro", uri=True, timeout=15)
    try:
        ladder_rows = conn.execute(
            "SELECT day, direct_json, ladder_json FROM ladder ORDER BY day"
        ).fetchall()
        valid_days = {r[0] for r in ladder_rows}
        active_day = day if day in valid_days else None
        rot_end = active_day or "9999-12-31"
        rows = conn.execute(
            "SELECT day, sectors_json, heat_json, pool_complete FROM rotation "
            "WHERE day <= ? ORDER BY day DESC LIMIT ?",
            (rot_end, DAYS),
        ).fetchall()
        if len(rows) < 2:
            return None
        rows.reverse()
        rotation: List[Dict[str, Any]] = []
        for d, sectors_json, heat_json, pool_complete in rows:
            sectors_raw = json.loads(sectors_json)
            heat_raw = json.loads(heat_json)
            rotation.append({
                "day": d,
                "pool_total": sum(int(v.get("n") or 0) for v in heat_raw.values()),
                "pool_complete": bool(pool_complete),
                "sectors": {v["name"]: v for v in sectors_raw.values()},
                "heat": {v["name"]: v for v in heat_raw.values()},
            })
        last = rotation[-1]
        active_day = last["day"]
        industry_set = set(last["sectors"].keys())
        history: List[Dict[str, Any]] = []
        for d, direct_json, ladder_json in ladder_rows:
            direct = json.loads(direct_json) if direct_json else {}
            lad = json.loads(ladder_json) if ladder_json else {}
            history.append({
                "day": d,
                "limits": direct.get("limits"),
                "broken": direct.get("broken"),
                "seal": _fmt(direct.get("seal"), 2),
                "promotion": _fmt(direct.get("promotion"), 2),
                "wins": _fmt(direct.get("wins"), 2),
                "sample": direct.get("sample"),
                "first": lad.get("first"),
                "repeat": lad.get("repeat"),
                "third": lad.get("third"),
                "height": lad.get("height"),
                "caps": lad.get("caps") or {},
            })
        leader_row = conn.execute(
            "SELECT day, payload_json FROM leaders WHERE day <= ? ORDER BY day DESC LIMIT 1",
            (active_day,),
        ).fetchone()
        leaders = _transform_leaders(leader_row[1] if leader_row else None, industry_set, use_secondary=True)
        return {
            "as_of": last["day"],
            "active_day": active_day,
            "leaders_day": leader_row[0] if leader_row else None,
            "days": len(rotation),
            "industries": list(last["sectors"].keys()),
            "heat_industries": list(last["heat"].keys()),
            "rotation": rotation,
            "history": history,
            "leaders": leaders,
            "source": "tdx",
        }
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def _fmt_day(d: str) -> str:
    s = str(d).replace("-", "")
    return f"{s[:4]}-{s[4:6]}-{s[6:8]}"


def _fmt_time(v: Optional[str]) -> Optional[str]:
    if v is None:
        return None
    s = str(v).strip()
    if not s:
        return None
    if s.isdigit():
        s = s.zfill(6)
        return f"{s[:2]}:{s[2:4]}:{s[4:6]}"
    return s


def _load_sw_raw(conn: sqlite3.Connection, days: int = DAYS) -> Dict[str, Any]:
    """读取申万一级/二级日线、成分股映射、涨停明细与沪深300涨跌幅。"""
    l1_dates = [r[0] for r in conn.execute(
        "SELECT DISTINCT d.trade_date FROM sw_index_daily d "
        "JOIN sw_index_basic b ON d.ts_code = b.ts_code WHERE b.level='L1' "
        "ORDER BY d.trade_date DESC LIMIT ?",
        (days + 1,),
    )]
    l1_dates.sort()
    if len(l1_dates) < 2:
        return {"dates": [], "l1_map": {}, "l2_map": {}, "price": {}, "hs300": {},
                "member": {}, "limits": {}, "broken": {}, "stock_pct": {}}

    dates = [_fmt_day(d) for d in l1_dates]
    l1_map = {r[0]: r[1] for r in conn.execute(
        "SELECT ts_code, name FROM sw_index_basic WHERE level='L1'"
    )}
    l2_map = {r[0]: r[1] for r in conn.execute(
        "SELECT ts_code, name FROM sw_index_basic WHERE level='L2'"
    )}
    # 只保留当日有日线的公开二级行业（通常 124 个）
    active_l2 = {r[0] for r in conn.execute(
        "SELECT DISTINCT ts_code FROM sw_index_daily WHERE trade_date=?",
        (l1_dates[-1],),
    )} & set(l2_map)

    # 申万一级日线：amount 单位万元 → 亿元
    price: Dict[str, Dict[str, Dict[str, float]]] = defaultdict(dict)
    for td, name, amt, pct in conn.execute(
        "SELECT d.trade_date, d.name, d.amount, d.pct_change FROM sw_index_daily d "
        "JOIN sw_index_basic b ON d.ts_code=b.ts_code "
        "WHERE b.level='L1' AND d.trade_date >= ?",
        (l1_dates[0],),
    ):
        if name and amt is not None:
            price[_fmt_day(td)][name] = {"amt": float(amt) / 1e4, "pct": _fmt(pct, 2)}

    # 沪深300 涨跌幅
    hs300: Dict[str, float] = {}
    for td, pct in conn.execute(
        "SELECT trade_date, pct_chg FROM index_daily "
        "WHERE ts_code='000300.SH' AND trade_date >= ?",
        (l1_dates[0],),
    ):
        if pct is not None:
            hs300[_fmt_day(td)] = float(pct)

    # 个股 → (申万二级代码, 申万二级名, 申万一级名)
    member: Dict[str, tuple[str, str, str]] = {}
    for code, l2_code, l2_name, l1_name in conn.execute(
        "SELECT m.ts_code, m.l2_code, b.name, b.parent_name "
        "FROM sw_index_member m LEFT JOIN sw_index_basic b ON m.l2_code=b.ts_code"
    ):
        if code and l2_code:
            member[str(code).split(".")[0]] = (l2_code, l2_name or "", l1_name or "")

    # 涨停 / 炸板明细（最近 90 自然日，覆盖 60 个交易日）
    limit_days = [r[0] for r in conn.execute(
        "SELECT DISTINCT trade_date FROM limit_list_daily ORDER BY trade_date DESC LIMIT 90"
    )]
    limit_days.sort()
    limits: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
    broken: Dict[str, set[str]] = defaultdict(set)
    if limit_days:
        ph = ",".join("?" for _ in limit_days)
        for td, code, name, lt, times, first, last, opens, fmv, fd, amt, pct, turn in conn.execute(
            f"SELECT trade_date, code, name, limit_type, limit_times, first_time, last_time, "
            f"open_times, float_mv, fd_amount, amount, pct_chg, turnover_ratio "
            f"FROM limit_list_daily WHERE trade_date IN ({ph})",
            limit_days,
        ):
            d = _fmt_day(td)
            c6 = str(code).split(".")[0]
            if lt == "U":
                limits[d][c6] = {
                    "code": c6, "name": name, "boards": int(times or 1),
                    "first": _fmt_time(first), "last": _fmt_time(last),
                    "openings": int(opens or 0),
                    "float_value": _fmt((fmv or 0) / 1e8, 2),
                    "seal_amount": _fmt((fd or 0) / 1e8, 2),
                    "amount": _fmt((amt or 0) / 1e8, 2),
                    "pct_chg": _fmt(pct, 2), "turn": _fmt(turn, 2),
                }
            elif lt == "Z":
                broken[d].add(c6)

    # 个股当日涨跌幅（用于「昨涨停样本上涨率」）
    stock_pct: Dict[str, Dict[str, float]] = defaultdict(dict)
    if limit_days:
        ph = ",".join("?" for _ in limit_days)
        for d, code, pct in conn.execute(
            f"SELECT date, code, pct_chg FROM stock_daily "
            f"WHERE date IN ({ph}) AND pct_chg IS NOT NULL",
            [_fmt_day(x) for x in limit_days],
        ):
            stock_pct[_fmt_day(d)][str(code).split(".")[0]] = float(pct)

    return {
        "dates": dates,
        "l1_map": l1_map,
        "l2_names": {k: l2_map[k] for k in active_l2},
        "price": price,
        "hs300": hs300,
        "member": member,
        "limits": limits,
        "broken": broken,
        "stock_pct": stock_pct,
    }


def _sw_heat_for_day(
    raw: Dict[str, Any],
    day: str,
    l2_codes: List[str],
    path_len: int = 3,
    rotation_heat: Optional[List[Dict[str, Dict[str, Any]]]] = None,
) -> Dict[str, Dict[str, Any]]:
    """按申万二级行业聚合当日涨停热度。"""
    pool = raw["limits"].get(day, {})
    total = len(pool)
    counts: Dict[str, int] = defaultdict(int)
    repeats: Dict[str, int] = defaultdict(int)
    member = raw["member"]
    l2_names = raw["l2_names"]
    for rec in pool.values():
        m = member.get(rec["code"])
        l2_code = m[0] if m else ""
        if l2_code not in l2_names:
            continue
        counts[l2_code] += 1
        if rec["boards"] > 1:
            repeats[l2_code] += 1
    out: Dict[str, Dict[str, Any]] = {}
    for code in l2_codes:
        name = l2_names[code]
        n = counts.get(code, 0)
        rp = repeats.get(code, 0)
        path = [h[name]["n"] for h in (rotation_heat or [])[-path_len + 1:]] + [n] if rotation_heat is not None else [n]
        phase, reason = _phase_heat(n, None, path, rp, total) if n > 0 else ("未上榜", "")
        out[name] = {
            "name": name, "n": n, "repeat": rp,
            "share": _fmt(100.0 * n / total, 2) if total else 0.0,
            "path": path, "phase": phase, "reason": reason,
        }
    return out


def _sw_leaders(
    raw: Dict[str, Any],
    day: str,
    industries: List[str],
    use_secondary: bool = False,
) -> Dict[str, Dict[str, Any]]:
    """将当日涨停股映射为前端兼容的 leaders 结构。"""
    industry_set = set(industries)
    member = raw["member"]
    out: Dict[str, Dict[str, Any]] = {}
    for code, v in raw["limits"].get(day, {}).items():
        m = member.get(code)
        l1 = m[2] if m else ""
        l2 = m[1] if m else ""
        display = l2 if use_secondary else l1
        out[code] = {
            **v,
            "sector": display,
            "sub_sector": l2,
            "related_name": l1,
            "related": l1 in industry_set,
        }
    return out


def _sw_history(raw: Dict[str, Any]) -> List[Dict[str, Any]]:
    """生成最近 60 个交易日的涨停梯队汇总指标。"""
    all_days = sorted(set(raw["limits"].keys()) | set(raw["broken"].keys()))
    all_days = all_days[-SW_HISTORY_DAYS:]
    history: List[Dict[str, Any]] = []
    for i, d in enumerate(all_days):
        pool = raw["limits"].get(d, {})
        limits = len(pool)
        broken = len(raw["broken"].get(d, set()))
        first = sum(1 for v in pool.values() if v["boards"] == 1)
        repeat = sum(1 for v in pool.values() if v["boards"] >= 2)
        third = sum(1 for v in pool.values() if v["boards"] >= 3)
        height = max((v["boards"] for v in pool.values()), default=0) or None
        caps = {
            c: sum(1 for v in pool.values() if v["float_value"] is not None and v["float_value"] <= float(c))
            for c in ("50", "100", "200")
        }
        prev_day = all_days[i - 1] if i > 0 else None
        promotion = _fmt(100.0 * repeat / len(raw["limits"].get(prev_day, {})), 2) if prev_day and raw["limits"].get(prev_day) else None
        prev_codes = set(raw["limits"].get(prev_day, {}).keys()) if prev_day else set()
        pct_map = raw["stock_pct"].get(d, {})
        wins_pct = [pct_map[c] for c in prev_codes if c in pct_map]
        wins = _fmt(100.0 * sum(1 for x in wins_pct if x > 0) / len(wins_pct), 2) if wins_pct else None
        history.append({
            "day": d,
            "limits": limits or None,
            "broken": broken or None,
            "seal": _fmt(100.0 * limits / (limits + broken), 2) if (limits + broken) else None,
            "promotion": promotion,
            "wins": wins,
            "sample": len(wins_pct) or None,
            "first": first or None,
            "repeat": repeat or None,
            "third": third or None,
            "height": height,
            "caps": caps,
        })
    return history


def _build_sw_payload(day: Optional[str] = None, with_history: bool = False) -> Optional[Dict[str, Any]]:
    """基于申万一级/二级与 limit_list_daily 生成短线页数据。"""
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=30)
    try:
        raw = _load_sw_raw(conn)
    finally:
        conn.close()

    dates = raw["dates"]
    if len(dates) < 2:
        return None
    out_dates = dates[1:]
    if day:
        out_dates = [d for d in out_dates if d <= day]
        if len(out_dates) < 2:
            return None
    price = raw["price"]
    hs300 = raw["hs300"]
    l1_names = list(raw["l1_map"].values())
    l2_codes = sorted(raw["l2_names"].keys())
    l2_names = [raw["l2_names"][c] for c in l2_codes]

    # 申万一级成交阶段
    totals = {d: sum(v["amt"] for v in price.get(d, {}).values()) for d in dates}
    daily_sectors: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for d in out_dates:
        total = totals.get(d) or 0.0
        idx = dates.index(d)
        win = dates[max(0, idx - 10):idx]  # 不含当日的前 10 日
        smap: Dict[str, Dict[str, Any]] = {}
        for name in l1_names:
            rec = price.get(d, {}).get(name)
            amt = rec["amt"] if rec else 0.0
            share = 100.0 * amt / total if total else 0.0
            pct = rec["pct"] if rec else None
            excess = (pct - hs300[d]) if (pct is not None and d in hs300) else None
            base = _median([
                100.0 * price.get(w, {}).get(name, {}).get("amt", 0.0) / totals[w]
                if totals.get(w) else 0.0
                for w in win
            ])
            relative = (share / base) if (base and base > 0) else None
            smap[name] = {
                "name": name, "amt": _fmt(amt, 2), "share": _fmt(share, 3),
                "base": _fmt(base, 3), "relative": _fmt(relative, 3),
                "pct": _fmt(pct, 2), "excess": _fmt(excess, 2),
            }
        daily_sectors[d] = smap

    for i, d in enumerate(out_dates):
        smap = daily_sectors[d]
        prev = daily_sectors[out_dates[i - 1]] if i > 0 else {}
        for name in l1_names:
            rec = smap[name]
            prev_share = prev.get(name, {}).get("share")
            share = rec["share"] or 0.0
            rec["change"] = _fmt(share - prev_share, 3) if prev_share is not None else None
            s5 = daily_sectors[out_dates[max(0, i - 5)]][name]["share"] or 0.0
            rec["shift5"] = _fmt(share - s5, 3)
            win3 = out_dates[max(0, i - 2):i + 1]
            ex3 = [daily_sectors[w][name].get("excess") for w in win3]
            ex_valid = [x for x in ex3 if x is not None]
            rec["excess3"] = _fmt(sum(ex_valid), 2) if len(ex_valid) == 3 else None
            rec["win3"] = sum(1 for x in ex_valid if x > 0)
            phase, reason = _phase_price(
                rec["relative"], rec["change"], prev_share,
                rec["excess"], rec["excess3"], rec["win3"],
            )
            rec["phase"] = phase
            rec["reason"] = reason

    # 申万二级涨停热度 + 逐日阶段
    rotation: List[Dict[str, Any]] = []
    heat_history: List[Dict[str, Dict[str, Any]]] = []
    for d in out_dates:
        hmap = _sw_heat_for_day(raw, d, l2_codes, rotation_heat=heat_history)
        heat_history.append(hmap)
        pool_total = sum(v["n"] for v in hmap.values())
        # 按前一日热度环比与近三日路径细化阶段
        prev_heat = heat_history[-2] if len(heat_history) > 1 else {}
        for name in l2_names:
            rec = hmap[name]
            if rec["n"] == 0:
                continue
            prev_n = prev_heat[name]["n"] if prev_heat else None
            phase, reason = _phase_heat(
                rec["n"], prev_n, rec["path"], rec["repeat"], pool_total
            )
            rec["phase"] = phase
            rec["reason"] = reason
        rotation.append({
            "day": d, "pool_total": pool_total, "pool_complete": pool_total > 0,
            "sectors": daily_sectors[d], "heat": hmap,
        })

    as_of = rotation[-1]["day"]
    payload: Dict[str, Any] = {
        "as_of": as_of,
        "days": len(rotation),
        "industries": l1_names,
        "heat_industries": l2_names,
        "rotation": rotation,
        "leaders": _sw_leaders(raw, as_of, l1_names, use_secondary=False),
        "source": "sw",
    }
    if with_history:
        payload.update({
            "active_day": as_of,
            "leaders_day": as_of,
            "history": _sw_history(raw),
            "leaders": _sw_leaders(raw, as_of, l1_names, use_secondary=True),
        })
    return payload


def build_payload() -> Dict[str, Any]:
    payload = _build_sw_payload()
    if payload is not None:
        return payload
    payload = _load_tdx_payload()
    if payload is not None:
        return payload
    return _build_ths_payload()


def get_payload(force: bool = False) -> Dict[str, Any]:
    with _lock:
        now = time.time()
        if not force and _cache["payload"] is not None and now - _cache["ts"] < CACHE_TTL:
            return _cache["payload"]
        payload = build_payload()
        _cache.update({"ts": now, "payload": payload})
        return payload


def _build_ths_payload() -> Dict[str, Any]:
    """本地同花顺行业聚合（仅在通达信快照不可用时作为回退）。"""
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        raw = _load_raw(conn)
    finally:
        conn.close()

    dates = raw["dates"]
    if len(dates) < 2:
        return {"as_of": dates[-1] if dates else None, "days": 0, "rotation": [], "leaders": {}, "industries": []}
    out_dates = dates[1:]
    price = raw["price"]
    hs300 = raw["hs300"]
    heat = raw["heat"]

    # 观察行业集合：最新交易日成交额 Top 30
    latest_price = price.get(out_dates[-1], {})
    industries = [k for k, _ in sorted(latest_price.items(), key=lambda kv: kv[1]["amt"], reverse=True)[:TOP_N]]
    industry_set = set(industries)

    # 全市场每日总成交额（仅统计已映射行业的股票，保证 share 分母与行业之和一致）
    totals = {d: sum(v["amt"] for v in price.get(d, {}).values()) for d in dates}

    # 逐日计算行业成交占比 / 超额 / 阶段
    daily_sectors: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for d in out_dates:
        total = totals.get(d) or 0.0
        idx = dates.index(d)
        win = dates[max(0, idx - 10):idx]  # 不含当日的前 10 日（与通达信盘后包口径一致）
        smap: Dict[str, Dict[str, Any]] = {}
        for name in industries:
            rec = price.get(d, {}).get(name)
            amt_yi = (rec["amt"] / 1e8) if rec else 0.0
            share = (100.0 * rec["amt"] / total) if (rec and total) else 0.0
            pct = (rec["wp"] / rec["amt"]) if (rec and rec["amt"]) else None
            excess = (pct - hs300[d]) if (pct is not None and d in hs300) else None
            shares_win = []
            for w in win:
                r = price.get(w, {}).get(name)
                shares_win.append(100.0 * r["amt"] / totals[w] if (r and totals.get(w)) else 0.0)
            base = _median(shares_win)
            relative = (share / base) if (base and base > 0) else None
            smap[name] = {
                "name": name,
                "amt": _fmt(amt_yi, 2),
                "share": _fmt(share, 3),
                "base": _fmt(base, 3),
                "relative": _fmt(relative, 3),
                "pct": _fmt(pct, 2),
                "excess": _fmt(excess, 2),
            }
        daily_sectors[d] = smap

    for i, d in enumerate(out_dates):
        smap = daily_sectors[d]
        prev = daily_sectors[out_dates[i - 1]] if i > 0 else {}
        for name in industries:
            rec = smap[name]
            prev_share = prev.get(name, {}).get("share")
            share = rec["share"] or 0.0
            rec["change"] = _fmt(share - prev_share, 3) if prev_share is not None else None
            win5 = out_dates[max(0, i - 5):i + 1]
            s5 = daily_sectors[win5[0]][name]["share"] or 0.0
            rec["shift5"] = _fmt(share - s5, 3)
            win3 = out_dates[max(0, i - 2):i + 1]
            ex3 = [daily_sectors[w][name].get("excess") for w in win3]
            ex_valid = [x for x in ex3 if x is not None]
            rec["excess3"] = _fmt(sum(ex_valid), 2) if len(ex_valid) == 3 else None
            rec["win3"] = sum(1 for x in ex_valid if x > 0)
            phase, reason = _phase_price(
                rec["relative"], rec["change"], prev_share,
                rec["excess"], rec["excess3"], rec["win3"],
            )
            rec["phase"] = phase
            rec["reason"] = reason

    # 涨停热度（全部映射到 30 个观察行业；其余行业不计入）
    rotation: List[Dict[str, Any]] = []
    for d in out_dates:
        pool_day = heat.get(d, {})
        total_pool = sum(v["n"] for v in pool_day.values())
        hmap: Dict[str, Dict[str, Any]] = {}
        for name in industries:
            v = pool_day.get(name, {"n": 0, "repeat": 0})
            hmap[name] = {
                "name": name,
                "n": int(v["n"]),
                "repeat": int(v["repeat"]),
                "share": _fmt(100.0 * v["n"] / total_pool, 2) if total_pool else 0.0,
            }
        rotation.append({"day": d, "sectors": daily_sectors[d], "heat": hmap, "pool_total": total_pool})

    for i, day in enumerate(rotation):
        prev_heat = rotation[i - 1]["heat"] if i > 0 else {}
        for name in industries:
            rec = day["heat"][name]
            path = [rotation[j]["heat"][name]["n"] for j in range(max(0, i - 2), i + 1)]
            rec["path"] = path
            prev_n = prev_heat[name]["n"] if prev_heat else None
            phase, reason = _phase_heat(
                rec["n"], prev_n, path, rec["repeat"], day["pool_total"]
            )
            rec["phase"] = phase
            rec["reason"] = reason
        day["pool_complete"] = day["pool_total"] > 0

    leaders = raw["leaders"]
    for v in leaders.values():
        v["related"] = v["sector"] in industry_set

    return {
        "as_of": out_dates[-1],
        "days": len(out_dates),
        "industries": industries,
        "rotation": rotation,
        "leaders": leaders,
    }


@router.get("/sector-phases")
def sector_phases(
    force: bool = Query(False, description="跳过进程内缓存重算"),
) -> Dict[str, Any]:
    return get_payload(force=force)


@router.get("/ladder")
def ladder(
    day: Optional[str] = Query(None, description="观察日 YYYY-MM-DD，默认最新交易日"),
) -> Dict[str, Any]:
    payload = _build_sw_payload(day, with_history=True)
    if payload is not None:
        return payload
    payload = _load_tdx_ladder(day)
    if payload is not None:
        return payload
    return {
        "as_of": None,
        "active_day": None,
        "leaders_day": None,
        "days": 0,
        "industries": [],
        "heat_industries": [],
        "rotation": [],
        "history": [],
        "leaders": {},
        "source": "none",
    }
