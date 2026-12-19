"""一次性回填 market_kdj_daily：KDJ 全市场超买/超卖占比（复刻参考工具口径）。

用法：.venv/bin/python scripts/backfill_kdj_breadth.py [--years 7]
- KDJ(9,3,3)；超买=K>75且D>75，超卖=K<15且D<15；占比=满足条件个股数/有效样本
- 每年一个分块窗口（起点前推130自然日做 ewm 收敛预热），写目标年日期
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from datetime import date, timedelta

from sqlalchemy import text

from src.market_kdj import compute_kdj_breadth, write_kdj_rows
from src.storage import DatabaseManager


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--years', type=int, default=7)
    args = ap.parse_args()

    # 以指数交易日历为准（排除假日脏数据日：孤立A股/纯港股记录）
    from data_provider.tushare_fetcher import TushareFetcher
    api = TushareFetcher.get_instance()._api
    idx = api.index_daily(ts_code='000001.SH', start_date='20190901', end_date='20261231', fields='trade_date,close')
    sh_days = {f"{str(r.trade_date)[:4]}-{str(r.trade_date)[4:6]}-{str(r.trade_date)[6:]}" for r in idx.itertuples()}

    db = DatabaseManager()
    this_year = date.today().year
    first_year = this_year - args.years + 1

    total = 0
    for y in range(first_year, this_year + 1):
        win_start = (date(y, 1, 1) - timedelta(days=130)).isoformat()
        with db.get_session() as s:
            conn = s.connection()
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS market_kdj_daily(
                    date TEXT PRIMARY KEY, over_pct REAL, under_pct REAL,
                    over_n INTEGER, under_n INTEGER, stock_n INTEGER
                )
            """))
            have = {r.date for r in conn.execute(text(
                "SELECT date FROM market_kdj_daily WHERE date >= :a AND date <= :b"),
                {"a": f"{y}-01-01", "b": f"{y}-12-31"}).fetchall()}
            all_dates = {str(r.date) for r in conn.execute(text(
                "SELECT DISTINCT date FROM stock_daily WHERE code NOT LIKE 'HK%' AND code NOT LIKE '%.HK' "
                "AND date >= :a AND date <= :b"),
                {"a": f"{y}-01-01", "b": f"{y}-12-31"}).fetchall()}
            all_dates = {d for d in all_dates if d in sh_days}
            missing = all_dates - have
            if not missing:
                print(f'{y}: 已有 {len(have)} 天，跳过')
                continue
            agg = compute_kdj_breadth(conn, win_start, f"{y}-12-31")
            ins = write_kdj_rows(conn, agg, only_dates=missing)
            s.commit()
            total += ins
            print(f'{y}: 新增 {ins} 天')
    print(f'回填完成，共 {total} 天')


if __name__ == '__main__':
    main()
