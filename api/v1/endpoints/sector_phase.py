"""行业阶段 / 涨停热度演化数据（复刻参考站 #sectors）。

口径：
- 行业分类统一使用 ths_industry_map（同花顺行业，90 个二级行业），
  按成交额取最近交易日 Top 30 作为观察集合。
- 行业成交阶段：以 stock_daily 个股成交额汇总出行业成交额与成交额加权涨跌幅，
  相对沪深 300（000300.SH）计算超额，按成交占比相对前十日中位数的倍数与
  超额表现划分「启动期 / 持续走强 / 高潮期 / 退潮期 / 观察中」。
- 涨停热度：以 limit_pool 当日涨停股按 ths_industry_map 映射行业，
  统计家数、连板数与近三日路径，按增减与集中度划分阶段。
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


def build_payload() -> Dict[str, Any]:
    payload = _load_tdx_payload()
    if payload is not None:
        return payload
    return _build_ths_payload()


def get_payload(force: bool = False) -> Dict[str, Any]:
    with _lock:
        now = time.time()
        if force:
            # 手动刷新时尝试重新同步通达信快照（失败则沿用本地缓存）
            try:
                from scripts.fetch_tdx_sector_rotation import collect as sync_tdx
                sync_tdx(TDX_DB_PATH, force=True)
            except Exception:  # noqa: BLE001
                pass
        elif now - float(_cache.get("sync_ts") or 0) >= TDX_SYNC_INTERVAL:
            # 本地无快照或快照过期时尝试增量同步一次（不阻塞页面太久）
            try:
                from scripts.fetch_tdx_sector_rotation import collect as sync_tdx
                sync_tdx(TDX_DB_PATH)
            except Exception:  # noqa: BLE001
                pass
            _cache["sync_ts"] = now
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
