#!/usr/bin/env python3
"""回填 A 股全市场公告到 stock_announcement 表（默认巨潮资讯 cninfo，可切回东方财富 em）。

按股票分页抓取（cninfo 单页 30 条；em 单页 100 条），支持并发、断点续跑与按日期增量更新。

用法:
    python scripts/fetch_stock_announcements.py                     # 全市场近 10 年（巨潮）
    python scripts/fetch_stock_announcements.py --source em         # 东方财富
    python scripts/fetch_stock_announcements.py --years 3           # 仅近 3 年
    python scripts/fetch_stock_announcements.py --workers 10 --rate 8
    python scripts/fetch_stock_announcements.py --codes 600519,300469
    python scripts/fetch_stock_announcements.py --dry-run
"""

import argparse
import html
import logging
import math
import re
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date as _date
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("fetch_stock_announcements")

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = ROOT / "data" / "stock_analysis.db"

CNINFO_STOCK_LIST = "http://www.cninfo.com.cn/new/data/szse_stock.json"
CNINFO_WARMUP = "http://www.cninfo.com.cn/new/index"
CNINFO_QUERY = "http://www.cninfo.com.cn/new/hisAnnouncement/query"
CNINFO_DETAIL = "http://www.cninfo.com.cn/new/disclosure/detail"
CNINFO_PAGE_SIZE = 30
EM_QUERY = "https://np-anotice-stock.eastmoney.com/api/security/ann"
EM_DETAIL = "https://data.eastmoney.com/notices/detail/"
UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
HEADERS = {
    "User-Agent": UA,
    "Referer": "https://data.eastmoney.com/notices/",
}
CNINFO_HEADERS = {
    "User-Agent": UA,
    "Referer": "http://www.cninfo.com.cn/new/commonUrl/pageOfSearch?url=disclosure/list/search",
}
_TAG_RE = re.compile(r"<[^>]+>")

_DDL_ANNOUNCEMENT = """
CREATE TABLE IF NOT EXISTS stock_announcement (
    code TEXT NOT NULL,
    name TEXT,
    title TEXT NOT NULL,
    announcement_id TEXT NOT NULL,
    category TEXT,
    ann_time TEXT,
    ann_date TEXT,
    url TEXT,
    PRIMARY KEY (code, announcement_id)
)
"""
_DDL_PROGRESS = """
CREATE TABLE IF NOT EXISTS stock_announcement_fetch_progress (
    code TEXT PRIMARY KEY,
    name TEXT,
    start_date TEXT,
    end_date TEXT,
    total INTEGER DEFAULT 0,
    fetched INTEGER DEFAULT 0,
    status TEXT,
    updated_at TEXT
)
"""
_INDEX_DDL = [
    "CREATE INDEX IF NOT EXISTS ix_stock_announcement_date ON stock_announcement(ann_date)",
    "CREATE INDEX IF NOT EXISTS ix_stock_announcement_category ON stock_announcement(category)",
]

_TLS = threading.local()


class _GlobalPacer:
    """全局请求限速 + 被 WAF 拦截时统一冷却（所有线程共享）。"""

    def __init__(self, rate: float, cooldown: float = 90.0):
        self.lock = threading.Lock()
        self.rate = max(0.2, float(rate))
        self.interval = 1.0 / self.rate
        self.next_ok = 0.0
        self.blocked_until = 0.0
        self.cooldown = cooldown
        self.block_hits = 0
        self.last_block_at = 0.0

    def acquire(self) -> None:
        while True:
            with self.lock:
                now = time.time()
                if now < self.blocked_until:
                    wait = self.blocked_until - now
                elif now >= self.next_ok:
                    # 仅在真正放行时占用时间槽，避免等待线程反复推进 next_ok
                    self.next_ok = now + self.interval
                    return
                else:
                    wait = self.next_ok - now
            time.sleep(min(wait, 5.0))

    def on_block(self) -> float:
        with self.lock:
            now = time.time()
            # 同一轮拦截下多个并发线程只算一次，避免冷却时间/降速被放大
            if now < self.blocked_until - 1.0:
                return max(0.0, self.blocked_until - now)
            self.block_hits += 1
            self.last_block_at = now
            wait = min(self.cooldown * (2 ** (self.block_hits - 1)), 900.0)
            self.blocked_until = max(self.blocked_until, now + wait)
            # 连续被拦截时降低请求速率，最低 0.5 req/s
            if self.block_hits > 1:
                self.rate = max(0.5, self.rate * 0.7)
                self.interval = 1.0 / self.rate
            return wait

    def on_success(self) -> None:
        with self.lock:
            # 连续 5 分钟无拦截才认为恢复稳定，避免反复触发 403 时冷却不升级
            if time.time() - self.last_block_at > 300.0:
                self.block_hits = 0


def _session() -> requests.Session:
    s = getattr(_TLS, "session", None)
    if s is None:
        s = requests.Session()
        s.headers.update(HEADERS)
        _TLS.session = s
    return s


def _cninfo_session() -> requests.Session:
    s = getattr(_TLS, "cninfo_session", None)
    if s is None:
        s = requests.Session()
        s.headers.update(CNINFO_HEADERS)
        _TLS.cninfo_session = s
    return s


def _norm_time(raw: str | None) -> tuple[str | None, str | None]:
    """把 2026-12-11 17:05:02:333 / 2026-12-12 00:00:00 统一为 (YYYY-MM-DD HH:MM:SS, YYYY-MM-DD)。"""
    if not raw:
        return None, None
    txt = str(raw).strip()
    # 毫秒后缀 ":333" → ".333"
    parts = txt.split(":")
    if len(parts) == 4:
        txt = ":".join(parts[:3])
    date_part = txt[:10] if len(txt) >= 10 else None
    if date_part and date_part.count("-") != 2:
        date_part = None
    return (txt[:19] if len(txt) >= 19 else None), date_part


def _request_page(code: str, start: str, end: str, page: int, pacer: _GlobalPacer, retries: int = 12) -> dict:
    params = {
        "sr": "-1",
        "page_size": "100",
        "page_index": str(page),
        "ann_type": "A",
        "client_source": "web",
        "f_node": "0",
        "s_node": "0",
        "stock_list": code,
        "begin_time": start,
        "end_time": end,
    }
    last_err = None
    for attempt in range(retries):
        pacer.acquire()
        try:
            r = _session().get(EM_QUERY, params=params, timeout=30)
            if r.status_code in (403, 429, 567) or r.headers.get("content-type", "").startswith("text/html"):
                wait = pacer.on_block()
                last_err = RuntimeError(f"HTTP {r.status_code} blocked, wait {wait:.0f}s")
                continue
            r.raise_for_status()
            ct = r.headers.get("content-type", "")
            if "json" not in ct:
                wait = pacer.on_block()
                last_err = RuntimeError(f"unexpected content-type {ct}")
                continue
            data = r.json()
            pacer.on_success()
            return data
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(min(2 ** min(attempt, 4), 16))
    raise RuntimeError(f"page {page} failed: {last_err}")


def _parse_rows(code: str, name: str, items: list[dict]) -> list[tuple]:
    rows = []
    for it in items:
        ann_id = str(it.get("art_code") or "").strip()
        title = (str(it.get("title") or it.get("title_ch") or "")).strip()
        if not ann_id or not title:
            continue
        sec_name = name
        for c in it.get("codes") or []:
            if str(c.get("stock_code") or "") == code:
                sec_name = str(c.get("short_name") or name or "").strip()
                break
        cols = it.get("columns") or []
        category = str(cols[0].get("column_name") or "").strip() if cols else None
        ann_time, _ = _norm_time(it.get("display_time"))
        _, ann_date = _norm_time(it.get("notice_date"))
        if not ann_time:
            ann_time, _ = _norm_time(it.get("notice_date"))
        url = f"{EM_DETAIL}{code}/{ann_id}.html"
        rows.append((code, sec_name or None, title, ann_id, category, ann_time, ann_date, url))
    return rows


def fetch_stock(code: str, name: str, start: str, end: str, pacer: _GlobalPacer, page_workers: int = 4) -> tuple[list[tuple], int]:
    """抓取单只股票 [start, end] 区间全部公告，返回 (rows, total)。"""
    first = _request_page(code, start, end, 1, pacer)
    data = (first or {}).get("data") or {}
    total = int(data.get("total_hits") or 0)
    pages = math.ceil(total / 100) if total > 0 else 0
    rows = _parse_rows(code, name, data.get("list") or [])
    if pages <= 1:
        return rows, total

    page_list = list(range(2, pages + 1))
    if page_workers > 1 and len(page_list) > 1:
        with ThreadPoolExecutor(max_workers=min(page_workers, len(page_list))) as pool:
            futs = {pool.submit(_request_page, code, start, end, p, pacer): p for p in page_list}
            for fut in as_completed(futs):
                j = fut.result()
                rows.extend(_parse_rows(code, name, ((j or {}).get("data") or {}).get("list") or []))
    else:
        for p in page_list:
            j = _request_page(code, start, end, p, pacer)
            rows.extend(_parse_rows(code, name, ((j or {}).get("data") or {}).get("list") or []))
    return rows, total


def _cninfo_warmup(pacer: _GlobalPacer, retries: int = 12) -> None:
    if getattr(_TLS, "cninfo_warmed", False):
        return
    s = _cninfo_session()
    last_err = None
    for attempt in range(retries):
        pacer.acquire()
        try:
            r = s.get(CNINFO_WARMUP, timeout=20)
            if r.status_code in (403, 429, 567):
                wait = pacer.on_block()
                last_err = RuntimeError(f"warmup HTTP {r.status_code}, wait {wait:.0f}s")
                continue
            r.raise_for_status()
            _TLS.cninfo_warmed = True
            return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(min(2 ** min(attempt, 4), 16))
    raise RuntimeError(f"cninfo warmup failed: {last_err}")


def _request_cninfo_page(
    code: str,
    org_id: str,
    start: str,
    end: str,
    page: int,
    pacer: _GlobalPacer,
    retries: int = 12,
) -> dict:
    _cninfo_warmup(pacer)
    payload = {
        "pageNum": str(page),
        "pageSize": str(CNINFO_PAGE_SIZE),
        "column": "szse",
        "tabName": "fulltext",
        "plate": "",
        "stock": f"{code},{org_id}",
        "searchkey": "",
        "secid": "",
        "category": "",
        "trade": "",
        "seDate": f"{start}~{end}",
        "sortName": "",
        "sortType": "",
        "isHLtitle": "true",
    }
    last_err = None
    for attempt in range(retries):
        pacer.acquire()
        try:
            r = _cninfo_session().post(CNINFO_QUERY, data=payload, timeout=30)
            if r.status_code in (403, 429, 567) or r.headers.get("content-type", "").startswith("text/html"):
                wait = pacer.on_block()
                last_err = RuntimeError(f"HTTP {r.status_code} blocked, wait {wait:.0f}s")
                continue
            r.raise_for_status()
            if "json" not in r.headers.get("content-type", ""):
                wait = pacer.on_block()
                last_err = RuntimeError(f"unexpected content-type {r.headers.get('content-type')}")
                continue
            data = r.json()
            pacer.on_success()
            return data
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(min(2 ** min(attempt, 4), 16))
    raise RuntimeError(f"cninfo page {page} failed: {last_err}")


def _parse_cninfo_rows(code: str, org_id: str, name: str, items: list[dict]) -> list[tuple]:
    rows = []
    for it in items:
        ann_id = str(it.get("announcementId") or "").strip()
        raw_title = str(it.get("announcementTitle") or "").strip()
        title = html.unescape(_TAG_RE.sub("", raw_title)).strip()
        if not ann_id or not title:
            continue
        sec_name = str(it.get("secName") or name or "").strip()
        ts = it.get("announcementTime")
        ann_time = ann_date = None
        try:
            if ts is not None:
                sec = float(ts) / 1000.0 if float(ts) > 1e11 else float(ts)
                dt = datetime.fromtimestamp(sec, tz=timezone(timedelta(hours=8)))
                ann_time = dt.strftime("%Y-%m-%d %H:%M:%S")
                ann_date = dt.strftime("%Y-%m-%d")
        except (TypeError, ValueError, OSError):
            pass
        url = (
            f"{CNINFO_DETAIL}?stockCode={code}&announcementId={ann_id}"
            f"&orgId={org_id}&announcementTime={int(float(ts)) if ts is not None else ''}"
        )
        rows.append((code, sec_name or None, title, ann_id, None, ann_time, ann_date, url))
    return rows


def fetch_stock_cninfo(
    code: str,
    org_id: str,
    name: str,
    start: str,
    end: str,
    pacer: _GlobalPacer,
    page_workers: int = 1,
) -> tuple[list[tuple], int]:
    """抓取单只股票 [start, end] 区间巨潮公告，返回 (rows, total)。"""
    first = _request_cninfo_page(code, org_id, start, end, 1, pacer)
    total = int(first.get("totalAnnouncement") or 0)
    # 巨潮 totalpages 可能少算 1（645 条返回 21 页，实际需 22 页），按 total 补齐
    pages = max(int(first.get("totalpages") or 0), math.ceil(total / CNINFO_PAGE_SIZE))
    rows = _parse_cninfo_rows(code, org_id, name, first.get("announcements") or [])
    if pages <= 1:
        return rows, total

    page_list = list(range(2, pages + 1))
    if page_workers > 1 and len(page_list) > 1:
        with ThreadPoolExecutor(max_workers=min(page_workers, len(page_list))) as pool:
            futs = {
                pool.submit(_request_cninfo_page, code, org_id, start, end, p, pacer): p
                for p in page_list
            }
            for fut in as_completed(futs):
                j = fut.result()
                rows.extend(_parse_cninfo_rows(code, org_id, name, j.get("announcements") or []))
    else:
        for p in page_list:
            j = _request_cninfo_page(code, org_id, start, end, p, pacer)
            rows.extend(_parse_cninfo_rows(code, org_id, name, j.get("announcements") or []))
    return rows, total


def load_a_share_list() -> list[tuple[str, str, str]]:
    """从巨潮获取 A 股列表（含退市），返回 (code, name, org_id)。"""
    r = requests.get(CNINFO_STOCK_LIST, headers={"User-Agent": UA}, timeout=30)
    r.raise_for_status()
    data = r.json().get("stockList") or []
    out = []
    for it in data:
        if it.get("category") != "A股":
            continue
        code = str(it.get("code") or "").strip()
        if code:
            out.append((code, str(it.get("zwjc") or "").strip(), str(it.get("orgId") or "").strip()))
    out.sort(key=lambda x: x[0])
    return out


def ensure_tables(conn: sqlite3.Connection) -> None:
    conn.execute(_DDL_ANNOUNCEMENT)
    conn.execute(_DDL_PROGRESS)
    # 兼容旧库：补充 source 列（em / cninfo），便于区分数据来源
    for table in ("stock_announcement", "stock_announcement_fetch_progress"):
        cols = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
        if "source" not in cols:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN source TEXT")
    for ddl in _INDEX_DDL:
        conn.execute(ddl)
    conn.commit()


def main() -> int:
    parser = argparse.ArgumentParser(description="回填 A 股全市场公告（默认巨潮资讯 cninfo）")
    parser.add_argument("--db", default=str(DEFAULT_DB), help="SQLite DB 路径")
    parser.add_argument("--source", choices=("cninfo", "em"), default="cninfo", help="数据源：cninfo（巨潮）或 em（东方财富）")
    parser.add_argument("--years", type=int, default=10, help="回溯年数 (默认 10)")
    parser.add_argument("--start", default=None, help="开始日期 YYYY-MM-DD（默认今日-10年）")
    parser.add_argument("--end", default=None, help="结束日期 YYYY-MM-DD（默认今日）")
    parser.add_argument("--workers", type=int, default=None, help="并发股票数（cninfo 默认 10，em 默认 4）")
    parser.add_argument("--page-workers", type=int, default=None, help="单股票分页并发数（cninfo 默认 1，em 默认 2）")
    parser.add_argument("--rate", type=float, default=None, help="全局限速 请求/秒（cninfo 默认 8，em 默认 3）")
    parser.add_argument("--codes", default=None, help="仅抓取指定代码，逗号分隔")
    parser.add_argument("--limit", type=int, default=0, help="仅抓取前 N 只（调试用）")
    parser.add_argument("--force", action="store_true", help="忽略进度标记，强制重抓")
    parser.add_argument("--dry-run", action="store_true", help="仅预览股票数与范围")
    args = parser.parse_args()

    args.source = args.source or "cninfo"
    args.workers = args.workers if args.workers else (10 if args.source == "cninfo" else 4)
    args.page_workers = args.page_workers if args.page_workers else (1 if args.source == "cninfo" else 2)
    args.rate = args.rate if args.rate else (8.0 if args.source == "cninfo" else 3.0)

    end_dt = _date.fromisoformat(args.end) if args.end else _date.today()
    start_dt = _date.fromisoformat(args.start) if args.start else end_dt.replace(year=end_dt.year - args.years)
    start, end = start_dt.isoformat(), end_dt.isoformat()

    conn = sqlite3.connect(args.db, timeout=60)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=60000")
    ensure_tables(conn)

    if args.codes:
        codes = sorted({c.strip() for c in args.codes.split(",") if c.strip()})
        info_map: dict[str, tuple[str, str]] = {}
        try:
            info_map = {c: (n, o) for c, n, o in load_a_share_list()}
        except Exception as exc:  # noqa: BLE001
            logger.warning("加载 A 股列表失败（名称/orgId 将留空）: %r", exc)
        stocks = []
        for c in codes:
            name, org = info_map.get(c, ("", ""))
            if args.source == "cninfo" and not org:
                logger.warning("代码 %s 未找到巨潮 orgId，可能无法抓取", c)
            stocks.append((c, name, org))
    else:
        stocks = load_a_share_list()

    if args.limit > 0:
        stocks = stocks[: args.limit]
    if not stocks:
        logger.error("未获取到股票列表")
        return 1

    progress = {}
    for r in conn.execute(
        "SELECT code, start_date, end_date, status, source FROM stock_announcement_fetch_progress"
    ):
        progress[r[0]] = {"start": r[1], "end": r[2], "status": r[3], "source": r[4]}

    todo = []
    for code, name, org in stocks:
        p = progress.get(code)
        if p and p["status"] == "done" and not args.force and p["end"] and p["end"] >= end:
            continue
        todo.append((code, name, org))

    logger.info(
        "source=%s | 范围 %s ~ %s | A股 %d 只 | 待抓取 %d 只 | workers=%d page_workers=%d rate=%.1f/s",
        args.source, start, end, len(stocks), len(todo), args.workers, args.page_workers, args.rate,
    )
    if args.dry_run:
        return 0
    if not todo:
        logger.info("全部已完成（如需重抓加 --force）")
        return 0

    pacer = _GlobalPacer(args.rate)
    started = time.time()
    done_n = 0
    failed_n = 0
    row_total = 0

    def _work(code: str, name: str, org: str):
        p = progress.get(code)
        req_start = start
        if p and not args.force and p["status"] == "done" and p["end"]:
            try:
                prev_end = _date.fromisoformat(p["end"])
                nxt = (prev_end + timedelta(days=1)).isoformat()
                if nxt > req_start:
                    req_start = nxt
            except ValueError:
                pass
        if req_start > end:
            return code, name, [], 0
        try:
            if args.source == "cninfo":
                rows, total = fetch_stock_cninfo(
                    code, org, name, req_start, end, pacer, page_workers=args.page_workers
                )
            else:
                rows, total = fetch_stock(code, name, req_start, end, pacer, page_workers=args.page_workers)
            return code, name, rows, total
        except Exception as exc:  # noqa: BLE001
            return code, name, exc, -1

    insert_sql = """
        INSERT OR REPLACE INTO stock_announcement
        (code, name, title, announcement_id, category, ann_time, ann_date, url, source)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """
    now_fn = lambda: datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futs = [pool.submit(_work, c, n, o) for c, n, o in todo]
        for fut in as_completed(futs):
            code, name, result, total = fut.result()
            if isinstance(result, Exception):
                failed_n += 1
                logger.warning("[FAIL] %s %s: %r", code, name, result)
                conn.execute(
                    "INSERT OR REPLACE INTO stock_announcement_fetch_progress "
                    "(code, name, start_date, end_date, total, fetched, status, updated_at, source) "
                    "VALUES (?, ?, ?, ?, 0, 0, 'failed', ?, ?)",
                    (code, name, start, end, now_fn(), args.source),
                )
                conn.commit()
            else:
                rows = result
                try:
                    if rows:
                        conn.executemany(insert_sql, [tuple(r) + (args.source,) for r in rows])
                    conn.execute(
                        "INSERT OR REPLACE INTO stock_announcement_fetch_progress "
                        "(code, name, start_date, end_date, total, fetched, status, updated_at, source) "
                        "VALUES (?, ?, ?, ?, ?, ?, 'done', ?, ?)",
                        (code, name, start, end, int(total), len(rows), now_fn(), args.source),
                    )
                    conn.commit()
                    row_total += len(rows)
                    done_n += 1
                except Exception as exc:  # noqa: BLE001
                    failed_n += 1
                    logger.warning("[DB FAIL] %s: %r", code, exc)
                    conn.rollback()

            processed = done_n + failed_n
            if processed % 50 == 0 or processed == len(todo):
                elapsed = time.time() - started
                rate = processed / elapsed if elapsed > 0 else 0
                eta = (len(todo) - processed) / rate if rate > 0 else 0
                logger.info(
                    "进度 %d/%d | 成功 %d 失败 %d | 写入 %d 条 | %.2f 只/s | 已用 %.0fs | ETA %.0fs",
                    processed, len(todo), done_n, failed_n, row_total, rate, elapsed, eta,
                )

    conn.close()
    logger.info(
        "完成：成功 %d 只，失败 %d 只，本次写入 %d 条，耗时 %.1fs",
        done_n, failed_n, row_total, time.time() - started,
    )
    return 0 if failed_n == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
