# -*- coding: utf-8 -*-
"""国家统计局「规模以上工业企业利润」月报采集与入库。

数据来源：https://www.stats.gov.cn/sj/zxfb/ 历期《XXXX年1—N月份全国规模以上工业企业利润...》
每期解析：
  - 表 1：41 个工业大类营业收入 / 营业成本 / 利润总额及同比（含「注」扭亏/转亏状态）
  - 表 2（主要财务指标）：应收账款平均回收期、产成品存货周转天数
  - 正文：两项周转指标的同比变化天数
  - 汇总：全国利润累计同比、增长行业占比、行业中位数、可比行业数、扭亏/转亏数

入库到独立 SQLite（data/nbs_industry.db），避免触碰 47GB 主库。
每个 (period, published) 唯一；同统计期内容变化视为修订版本，保留历史以支持观察日回放。
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import logging
import os
import re
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pandas as pd
import requests

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = PROJECT_ROOT / "data" / "nbs_industry.db"
LIST_URL = "https://www.stats.gov.cn/sj/zxfb/"
ARTICLE_URL_PREFIX = "https://www.stats.gov.cn/sj/zxfb/"
CST = timezone(timedelta(hours=8))
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"

# 1 月数据免报，统计局合并到 2 月发布；因此每年 11 期，12 月标题为「2024年全国...」归入 12 月。
TITLE_RE = re.compile(r"(\d{4})年(?:1\s*[—\-~]\s*(\d{1,2})月份|全国)")
LINK_RE = re.compile(r'href=["\']([^"\']*t20\d{6}_\d+\.html)["\'][^>]*>\s*([^<]*?)\s*<', re.S)
URL_DATE_RE = re.compile(r"t(\d{4})(\d{2})(\d{2})_(\d+)")


def _num(v: Any) -> Optional[float]:
    """把单元格转成 float；缺测/注释/空值返回 None。"""
    if v is None:
        return None
    s = str(v).strip()
    if not s or s in ("—", "-", "…", "nan", "NaN") or "注" in s:
        return None
    s = s.replace(",", "").replace(" ", "")
    m = re.search(r"-?\d+(?:\.\d+)?", s)
    return float(m.group()) if m else None


def _text(v: Any) -> str:
    return re.sub(r"\s+", "", str(v or ""))


def _parse_period(title: str) -> Optional[str]:
    m = TITLE_RE.search(title)
    if not m:
        return None
    year, month = int(m.group(1)), int(m.group(2) or 12)
    return f"{year:04d}-{month:02d}"


def _parse_published(url: str) -> Optional[str]:
    m = URL_DATE_RE.search(url)
    if not m:
        return None
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}T09:30:00+08:00"


def _clean_html_text(html: str) -> str:
    text = re.sub(r"<[^>]+>", " ", html)
    return re.sub(r"\s+", " ", text)


def _extract_change(text: str, label: str) -> Optional[float]:
    """提取「产成品存货周转天数为 21.3 天，同比增加 0.8 天」中的变化值。"""
    # 兼容 同比 / 比上年末 / 较上年同期 / 同比延长 等表述
    pat = (
        rf"{label}[为是]?\s*([\d.]+)\s*天[，,;；]?\s*"
        rf"(?:同比|比上年末|较上年同期|与上年同期相比)?\s*"
        rf"(增加|减少|上升|下降|延长|缩短|持平)\s*([\d.]+)?\s*天"
    )
    m = re.search(pat, text)
    if not m:
        return None
    direction = m.group(2)
    val = float(m.group(3)) if m.group(3) else 0.0
    if direction in ("减少", "下降", "缩短"):
        return -val
    return val


def parse_release(html: str, url: str, fetched: str) -> Optional[Dict[str, Any]]:
    """解析单篇统计局月报 HTML，返回可直接入库的 dict。"""
    title_m = re.search(r"<title>(.*?)</title>", html, re.S)
    title = re.sub(r"\s+", " ", title_m.group(1)).strip() if title_m else ""
    period = _parse_period(title)
    published = _parse_published(url)
    if not period or not published:
        logger.warning("无法解析统计期/披露日: title=%s url=%s", title, url)
        return None

    tabs = pd.read_html(io.StringIO(html))
    # 行业表：46 行 × 7 列，含「行　业」与「营业收入」
    ind_tab = next(
        (t for t in tabs if t.shape[0] >= 45 and t.shape[1] == 7 and "营业收入" in _text(t.iloc[0, 1])),
        None,
    )
    # 主要财务指标表：含「应收账款平均回收期」「产成品存货周转天数」
    days_tab = next(
        (t for t in tabs if t.shape[1] == 9 and "应收账款平均回收期" in "".join(_text(x) for x in t.iloc[0])),
        None,
    )
    if ind_tab is None or days_tab is None:
        logger.warning("表格结构不匹配: %s (tables=%s)", url, [t.shape for t in tabs])
        return None

    # 表 2 总计行：列 7=产成品存货周转天数，列 8=应收账款平均回收期
    total_days = days_tab[days_tab.iloc[:, 0].map(_text) == "总计"]
    if total_days.empty:
        logger.warning("周转表缺总计行: %s", url)
        return None
    inventory = _num(total_days.iloc[0, 7])
    days = _num(total_days.iloc[0, 8])

    # 正文的同比变化天数
    plain = _clean_html_text(html)
    inventory_change = _extract_change(plain, "产成品存货周转天数")
    days_change = _extract_change(plain, "应收账款平均回收期")

    # 行业表：总计行在「总计」，其后至「注」之间为 41 个工业大类
    industries: List[Dict[str, Any]] = []
    profit_growth = None
    for idx in range(3, len(ind_tab)):
        name = _text(ind_tab.iloc[idx, 0])
        if not name or name.startswith("注") or name == "总计":
            if name == "总计":
                profit_growth = _num(ind_tab.iloc[idx, 6])
            continue
        if "行业" in name and idx < 4:
            continue
        revenue = _num(ind_tab.iloc[idx, 1])
        revenue_growth = _num(ind_tab.iloc[idx, 2])
        profit = _num(ind_tab.iloc[idx, 5])
        raw_growth = ind_tab.iloc[idx, 6]
        growth = _num(raw_growth)
        status = ""
        if growth is None and "注" in str(raw_growth):
            # 上年同期为亏损 → 本期正利润为「扭亏」，仍亏损则无可比同比
            status = "扭亏" if (profit is not None and profit > 0) else "无可比同比"
        industries.append(
            {
                "name": name,
                "status": status,
                "revenue": revenue,
                "revenueGrowth": revenue_growth,
                "profit": profit,
                "profitGrowth": growth,
            }
        )

    if len(industries) != 41:
        logger.warning("行业数异常 %d: %s", len(industries), url)
        return None

    valid_growths = [x["profitGrowth"] for x in industries if x["profitGrowth"] is not None]
    positive = sum(1 for v in valid_growths if v > 0)
    zero = sum(1 for v in valid_growths if v == 0)
    negative = sum(1 for v in valid_growths if v < 0)
    turn = sum(1 for x in industries if x["status"] == "扭亏")
    loss = sum(1 for x in industries if x["status"] == "转亏")
    valid = len(valid_growths)
    breadth = 100.0 * positive / valid if valid else None
    median = None
    if valid:
        s = sorted(valid_growths)
        mid = valid // 2
        median = s[mid] if valid % 2 else (s[mid - 1] + s[mid]) / 2

    payload = {
        "period": period,
        "published": published,
        "available": published,
        "fetched": fetched,
        "url": url,
        "profitGrowth": profit_growth,
        "days": days,
        "daysChange": days_change,
        "inventory": inventory,
        "inventoryChange": inventory_change,
        "breadth": breadth,
        "median": median,
        "count": len(industries),
        "valid": valid,
        "positive": positive,
        "zero": zero,
        "negative": negative,
        "turn": turn,
        "loss": loss,
        "industries": industries,
    }
    content_hash = hashlib.sha256(
        json.dumps({k: v for k, v in payload.items() if k != "fetched"}, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()
    payload["content_hash"] = content_hash
    return payload


def _parse_signed_growth(text: str, pattern: str) -> Optional[float]:
    """从正文提取「增长/下降 X%」并带符号返回。"""
    m = re.search(pattern, text)
    if not m:
        return None
    val = float(m.group(2))
    return -val if m.group(1) in ("下降", "减少", "降低") else val


def parse_fai_release(html: str, url: str, fetched: str) -> Optional[Dict[str, Any]]:
    """解析《全国固定资产投资基本情况》月报，返回可直接入库的 dict。"""
    title_m = re.search(r"<title>(.*?)</title>", html, re.S)
    title = re.sub(r"\s+", " ", title_m.group(1)).strip() if title_m else ""
    period = _parse_period(title)
    published_dt = _parse_published(url)
    if not period or not published_dt:
        logger.warning("FAI 无法解析统计期/披露日: title=%s url=%s", title, url)
        return None
    published = published_dt.replace("T09:30:00+08:00", "T10:00:00+08:00")

    tabs = pd.read_html(io.StringIO(html))
    tab = next(
        (t for t in tabs if t.shape[1] == 2 and "固定资产投资（不含农户）" in _text(t.iloc[1, 0])),
        None,
    )
    if tab is None:
        logger.warning("FAI 主表结构不匹配: %s (tables=%s)", url, [t.shape for t in tabs])
        return None

    table_map: Dict[str, Optional[float]] = {}
    for i in range(1, len(tab)):
        name = _text(tab.iloc[i, 0])
        if name.startswith("注"):
            continue
        table_map[name] = _num(tab.iloc[i, 1])

    plain = _clean_html_text(html)
    infra = _parse_signed_growth(plain, r"基础设施投资（[^）]*）(?:同比|比上年|较上年同期)?(增长|下降|减少|上升)\s*([\d.]+)%")
    info = _parse_signed_growth(plain, r"信息传输业投资(?:同比|比上年)?(增长|下降)\s*([\d.]+)%")
    scope = "含电力等" if "基础设施投资包括电力、热力生产和供应业" in plain else "不含电力等"

    payload = {
        "period": period,
        "published": published,
        "available": published,
        "fetched": fetched,
        "url": url,
        "all": table_map.get("固定资产投资（不含农户）"),
        "nonstate": table_map.get("其中：民间投资"),
        "infra": infra,
        "equipment": table_map.get("设备工器具购置"),
        "construction": table_map.get("建筑安装工程"),
        "electronics": table_map.get("计算机、通信和其他电子设备制造业"),
        "info": info,
        "internet": None,
        "power": None,
        "utilities": table_map.get("电力、热力、燃气及水生产和供应业"),
        "scope": scope,
    }
    content_hash = hashlib.sha256(
        json.dumps({k: v for k, v in payload.items() if k != "fetched"}, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()
    payload["content_hash"] = content_hash
    return payload


def init_db(db_path: Path = DEFAULT_DB) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30)
    # 小体量只读查询库：使用 DELETE 日志模式，避免 WAL 伴生文件（-wal/-shm）缺失时
    # 只读连接因无法创建共享内存文件而报 "unable to open database file"
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS nbs_industry_releases (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            period TEXT NOT NULL,
            published TEXT NOT NULL,
            available TEXT NOT NULL,
            fetched TEXT NOT NULL,
            revision INTEGER NOT NULL DEFAULT 0,
            url TEXT NOT NULL,
            content_hash TEXT NOT NULL,
            profit_growth REAL,
            days REAL,
            days_change REAL,
            inventory REAL,
            inventory_change REAL,
            breadth REAL,
            median REAL,
            industry_count INTEGER,
            valid_count INTEGER,
            positive INTEGER,
            zero INTEGER,
            negative INTEGER,
            turn INTEGER,
            loss INTEGER,
            industries_json TEXT NOT NULL,
            UNIQUE(period, published)
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_nbs_industry_available ON nbs_industry_releases(available)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_nbs_industry_period ON nbs_industry_releases(period)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS nbs_fai_releases (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            period TEXT NOT NULL,
            published TEXT NOT NULL,
            available TEXT NOT NULL,
            fetched TEXT NOT NULL,
            revision INTEGER NOT NULL DEFAULT 0,
            url TEXT NOT NULL,
            content_hash TEXT NOT NULL,
            all_growth REAL,
            nonstate REAL,
            infra REAL,
            equipment REAL,
            construction REAL,
            electronics REAL,
            info REAL,
            internet REAL,
            power REAL,
            utilities REAL,
            scope TEXT,
            UNIQUE(period, published)
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_nbs_fai_available ON nbs_fai_releases(available)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_nbs_fai_period ON nbs_fai_releases(period)")
    conn.commit()
    return conn


def _fetch(url: str, timeout: int = 30, retries: int = 4) -> str:
    last_exc: Optional[Exception] = None
    for attempt in range(retries):
        try:
            resp = requests.get(url, headers={"User-Agent": UA}, timeout=timeout)
            resp.raise_for_status()
            resp.encoding = resp.apparent_encoding or "utf-8"
            text = resp.text
            # 统计局短时高频访问会返回 JS 挑战页，识别后长退避重试
            if "Please enable JavaScript" in text or "<title>" not in text:
                raise ValueError("NBS JS challenge page")
            return text
        except Exception as exc:
            last_exc = exc
            time.sleep(1.5 * (attempt + 1))
    raise last_exc  # type: ignore[misc]


def _extract_links(html: str, keyword: str) -> Dict[str, Tuple[str, str, str]]:
    found: Dict[str, Tuple[str, str, str]] = {}
    for href, title in LINK_RE.findall(html):
        if keyword not in title:
            continue
        period = _parse_period(title)
        if href.startswith("./"):
            url = ARTICLE_URL_PREFIX + href[2:]
        elif href.startswith("http"):
            url = href
        else:
            url = ARTICLE_URL_PREFIX + href.lstrip("/")
        published = _parse_published(url)
        if period and published:
            found[url] = (period, published, url)
    return found


def discover_links(max_pages: int = 40, keyword: str = "全国规模以上工业企业利润") -> List[Tuple[str, str, str]]:
    """扫描发布列表页，返回 [(period, published, url)]（去重、按披露日升序）。"""
    found: Dict[str, Tuple[str, str, str]] = {}

    def get_list(page: int) -> str:
        url = LIST_URL if page == 0 else f"{LIST_URL}index_{page}.html"
        return _fetch(url, timeout=20)

    pages = list(range(max_pages))
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(get_list, p): p for p in pages}
        for fut in as_completed(futs):
            try:
                html = fut.result()
            except Exception as exc:
                logger.debug("列表页 %d 抓取失败: %s", futs[fut], exc)
                continue
            found.update(_extract_links(html, keyword))
    return sorted(found.values(), key=lambda x: x[1])


def _save(conn: sqlite3.Connection, row: Dict[str, Any], kind: str = "industry") -> str:
    """返回 inserted / unchanged / revised。"""
    table = "nbs_industry_releases" if kind == "industry" else "nbs_fai_releases"
    existing = conn.execute(
        f"SELECT content_hash FROM {table} WHERE period=? AND published=?",
        (row["period"], row["published"]),
    ).fetchone()
    if existing:
        return "unchanged" if existing[0] == row["content_hash"] else "revised"

    other = conn.execute(
        f"SELECT 1 FROM {table} WHERE period=? LIMIT 1", (row["period"],)
    ).fetchone()
    revision = 1 if other else 0
    if kind == "industry":
        conn.execute(
            """
            INSERT INTO nbs_industry_releases (
                period, published, available, fetched, revision, url, content_hash,
                profit_growth, days, days_change, inventory, inventory_change,
                breadth, median, industry_count, valid_count, positive, zero, negative, turn, loss,
                industries_json
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                row["period"], row["published"], row["available"], row["fetched"], revision, row["url"],
                row["content_hash"], row["profitGrowth"], row["days"], row["daysChange"],
                row["inventory"], row["inventoryChange"], row["breadth"], row["median"],
                row["count"], row["valid"], row["positive"], row["zero"], row["negative"],
                row["turn"], row["loss"], json.dumps(row["industries"], ensure_ascii=False),
            ),
        )
    else:
        conn.execute(
            """
            INSERT INTO nbs_fai_releases (
                period, published, available, fetched, revision, url, content_hash,
                all_growth, nonstate, infra, equipment, construction, electronics,
                info, internet, power, utilities, scope
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                row["period"], row["published"], row["available"], row["fetched"], revision, row["url"],
                row["content_hash"], row["all"], row["nonstate"], row["infra"], row["equipment"],
                row["construction"], row["electronics"], row["info"], row["internet"],
                row["power"], row["utilities"], row["scope"],
            ),
        )
    conn.commit()
    return "inserted"


def _collect_one(
    conn: sqlite3.Connection,
    links: List[Tuple[str, str, str]],
    kind: str,
    since_period: Optional[str],
    now: str,
) -> Dict[str, int]:
    if since_period:
        links = [x for x in links if x[0] >= since_period]
    stats = {"discovered": len(links), "inserted": 0, "unchanged": 0, "revised": 0, "failed": 0}
    parser = parse_release if kind == "industry" else parse_fai_release

    def work(item: Tuple[str, str, str]) -> Dict[str, Any]:
        html = _fetch(item[2])
        row = parser(html, item[2], now)
        if row is None:
            raise ValueError("parse failed")
        return row

    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = {pool.submit(work, item): item for item in links}
        for fut in as_completed(futs):
            item = futs[fut]
            try:
                row = fut.result()
                if row["period"] != item[0] or row["published"][:10] != item[1][:10]:
                    logger.warning("%s 统计期/披露日与列表不一致: %s vs %s", kind, item, (row["period"], row["published"]))
                stats[_save(conn, row, kind)] += 1
            except Exception as exc:
                stats["failed"] += 1
                logger.warning("%s 采集失败 %s: %s", kind, item[2], exc)
            time.sleep(0.2)
    return stats


def collect(
    max_pages: int = 40,
    since_period: Optional[str] = None,
    db_path: Path = DEFAULT_DB,
    kind: str = "both",
) -> Dict[str, Dict[str, int]]:
    """增量采集并入库，返回结果统计 {'industry': {...}, 'fai': {...}}。"""
    conn = init_db(db_path)
    try:
        def get_list(page: int) -> str:
            url = LIST_URL if page == 0 else f"{LIST_URL}index_{page}.html"
            return _fetch(url, timeout=20)

        ind_found: Dict[str, Tuple[str, str, str]] = {}
        fai_found: Dict[str, Tuple[str, str, str]] = {}
        with ThreadPoolExecutor(max_workers=2) as pool:
            futs = {pool.submit(get_list, p): p for p in range(max_pages)}
            for fut in as_completed(futs):
                try:
                    html = fut.result()
                except Exception as exc:
                    logger.debug("列表页 %d 抓取失败: %s", futs[fut], exc)
                    continue
                if kind in ("both", "industry"):
                    ind_found.update(_extract_links(html, "全国规模以上工业企业利润"))
                if kind in ("both", "fai"):
                    fai_found.update(_extract_links(html, "全国固定资产投资"))

        now = datetime.now(CST).isoformat(timespec="seconds")
        out: Dict[str, Dict[str, int]] = {}
        if kind in ("both", "industry"):
            links = sorted(ind_found.values(), key=lambda x: x[1])
            out["industry"] = _collect_one(conn, links, "industry", since_period, now)
        if kind in ("both", "fai"):
            links = sorted(fai_found.values(), key=lambda x: x[1])
            out["fai"] = _collect_one(conn, links, "fai", since_period, now)
        return out
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="采集国家统计局工业利润与固定资产投资月报")
    parser.add_argument("--max-pages", type=int, default=40, help="扫描发布列表页数（默认 40）")
    parser.add_argument("--since-period", type=str, default=None, help="仅采集该统计期及之后（YYYY-MM）")
    parser.add_argument("--kind", choices=["both", "industry", "fai"], default="both")
    parser.add_argument("--db", type=str, default=str(DEFAULT_DB))
    parser.add_argument("--status", action="store_true", help="仅查看当前入库概况")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    db = Path(args.db)
    if args.status:
        conn = init_db(db)
        for table in ("nbs_industry_releases", "nbs_fai_releases"):
            rows = conn.execute(f"SELECT period, published, revision FROM {table} ORDER BY period").fetchall()
            print(f"{table}: {len(rows)} releases")
            if rows:
                print("  first:", rows[0], " last:", rows[-1])
        conn.close()
        return

    stats = collect(max_pages=args.max_pages, since_period=args.since_period, db_path=db, kind=args.kind)
    logger.info("采集完成: %s", stats)
    conn = init_db(db)
    for table in ("nbs_industry_releases", "nbs_fai_releases"):
        periods = conn.execute(f"SELECT COUNT(DISTINCT period) FROM {table}").fetchone()[0]
        logger.info("%s 统计期数: %d", table, periods)
    conn.close()


if __name__ == "__main__":
    main()
