"""一次性回填 market_breadth_daily：分年分块计算全市场宽度（多头占比/跑赢上证占比）。

用法：.venv/bin/python scripts/backfill_market_breadth.py [--years 7]
- market_breadth_daily(date PK, bull_pct, out_pct, stock_n)
- 每年一个窗口查询（年初前推130个自然日做均线/涨幅窗口预热），秒级完成
- 多头形态 = close>MA5>MA10>MA20 且上市≥60个交易日；跑赢 = 当日涨跌幅>上证 且 |涨跌幅|≤21%
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

for p in ('.env', '.env.local'):
    if os.path.exists(p):
        for line in open(p):
            if 'TUSHARE' in line.upper() and '=' in line:
                k, v = line.strip().split('=', 1)
                os.environ.setdefault(k, v)

from datetime import date, timedelta

from sqlalchemy import text

from data_provider.tushare_fetcher import TushareFetcher
from src.storage import DatabaseManager

BULL_NOTE = "风控=当日上涨个股占比（|涨跌幅|≤21%有效样本），复刻参考图口径"
OUT_NOTE = "跑赢=当日涨跌幅>上证，|涨跌幅|≤21%剔除"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--years', type=int, default=7)
    args = ap.parse_args()

    api = TushareFetcher.get_instance()._api
    idx = api.index_daily(ts_code='000001.SH', start_date='20190901', end_date='20261231', fields='trade_date,close')
    sh = {str(r.trade_date): float(r.close) for r in idx.itertuples() if r.close is not None}
    sh_dates = sorted(sh)
    sh_ret = {f"{d[:4]}-{d[4:6]}-{d[6:]}": (sh[d] / sh[pv] - 1) * 100 for pv, d in zip(sh_dates, sh_dates[1:])}
    print(f'上证 {len(sh_ret)} 天日收益')

    db = DatabaseManager()
    this_year = date.today().year
    first_year = this_year - args.years + 1

    with db.get_session() as s:
        s.execute(text("""
            CREATE TABLE IF NOT EXISTS market_breadth_daily(
                date TEXT PRIMARY KEY, bull_pct REAL, out_pct REAL, stock_n INTEGER
            )
        """))
        s.commit()

    total = 0
    for y in range(first_year, this_year + 1):
        win_start = f'{y - 1}-12-31' if False else (date(y, 1, 1) - timedelta(days=130)).isoformat()
        with db.get_session() as s:
            have = {r.date for r in s.execute(text(
                "SELECT date FROM market_breadth_daily WHERE date >= :a AND date <= :b"),
                {"a": f"{y}-01-01", "b": f"{y}-12-31"}).fetchall()}
            all_dates = [str(r.date) for r in s.execute(text(
                "SELECT DISTINCT date FROM stock_daily WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK' AND date >= :a AND date <= :b ORDER BY date"),
                {"a": f"{y}-01-01", "b": f"{y}-12-31"}).fetchall()]
            # 以指数交易日历为准：假日脏数据日（孤立A股/纯港股记录）不参与统计
            sh_days = {f'{k[:4]}-{k[4:6]}-{k[6:]}' for k in sh}
            all_dates = [d for d in all_dates if d in sh_days]
            missing = [d for d in all_dates if d not in have]
            if not missing:
                print(f'{y}: 已有 {len(have)} 天，跳过')
                continue
            s.execute(text("CREATE TEMP TABLE IF NOT EXISTS shret(date TEXT PRIMARY KEY, ret FLOAT)"))
            s.execute(text("DELETE FROM shret"))
            for d, r in sh_ret.items():
                if win_start <= d[:10]:
                    s.execute(text("INSERT INTO shret VALUES(:d,:r)"), {"d": d, "r": round(r, 6)})
            s.commit()
            rows = s.execute(text("""
                WITH w AS (
                  SELECT code, date,
                    close * 1.0 / NULLIF(LAG(close) OVER (PARTITION BY code ORDER BY date), 0) - 1 AS stock_ret
                  FROM stock_daily
                  WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK' AND date >= :ws AND date <= :we
                )
                SELECT w.date,
                  SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 AND stock_ret > 0 THEN 1 ELSE 0 END) * 100.0
                    / NULLIF(SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 THEN 1 ELSE 0 END), 0) AS bull_pct,
                  SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 AND stock_ret * 100 > sh.ret THEN 1 ELSE 0 END) * 100.0
                    / NULLIF(SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 THEN 1 ELSE 0 END), 0) AS out_pct,
                  SUM(CASE WHEN stock_ret IS NOT NULL AND abs(stock_ret) <= 0.21 THEN 1 ELSE 0 END) AS stock_n
                FROM w LEFT JOIN shret sh ON sh.date = w.date
                GROUP BY w.date ORDER BY w.date
            """), {"ws": win_start, "we": f"{y}-12-31"}).fetchall()
            ins = 0
            for r in rows:
                d = r.date.strftime('%Y-%m-%d') if hasattr(r.date, 'strftime') else str(r.date)
                if d not in missing:
                    continue
                s.execute(text(
                    "INSERT OR REPLACE INTO market_breadth_daily VALUES(:d,:b,:o,:n)"),
                    {"d": d, "b": round(r.bull_pct, 4) if r.bull_pct is not None else None,
                     "o": round(r.out_pct, 4) if r.out_pct is not None else None,
                     "n": int(r.stock_n or 0)})
                ins += 1
            s.commit()
            total += ins
            print(f'{y}: 新增 {ins} 天（missing {len(missing)}）')
    print(f'回填完成，共 {total} 天')


if __name__ == '__main__':
    main()
