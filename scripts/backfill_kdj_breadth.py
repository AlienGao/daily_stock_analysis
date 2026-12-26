"""一次性回填 market_kdj_daily：KDJ 沪深 A 股超买/超卖占比（复刻参考工具口径）。

用法：.venv/bin/python scripts/backfill_kdj_breadth.py [--years 7] [--recompute] [--min-stocks 1000]
- KDJ(9,3,3)；超买=K>75且D>75，超卖=K<15且D<15；占比=满足条件个股数/有效样本
- 全市场口径仅沪深 A 股（6 位裸代码，不含北交所/港股/后缀重复行）
- 每年一个分块窗口（起点前推130自然日做 ewm 收敛预热），写目标年日期
- --recompute：按当前口径重算已有日期（用于口径变更或修复历史残缺行）
- --min-stocks：单日最少股票数（默认 1000），原始行情或有效 KDJ 样本低于该值的日期跳过
  （如 2019-2022 年仅有数百只股票的不完整覆盖，避免写入失真的 KDJ 行）
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from datetime import date, timedelta

from sqlalchemy import text

from src.market_kdj import compute_kdj_breadth, load_market_stock_counts, write_kdj_rows
from src.storage import DatabaseManager


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--years', type=int, default=7)
    ap.add_argument('--recompute', action='store_true', help='重算已有日期（按当前口径覆盖）')
    ap.add_argument('--min-stocks', type=int, default=1000,
                    help='单日原始行情最少股票数，低于该值跳过（默认 1000）')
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
            counts = load_market_stock_counts(conn, f"{y}-01-01", f"{y}-12-31")
            all_dates = {d for d, n in counts.items() if d in sh_days and n >= args.min_stocks}
            target_dates = all_dates if args.recompute else (all_dates - have)
            if not target_dates:
                print(f'{y}: 已有 {len(have)} 天，跳过')
                continue
            agg = compute_kdj_breadth(conn, win_start, f"{y}-12-31")
            if not agg.empty:
                agg = agg[agg["stock_n"] >= args.min_stocks]
            ins = write_kdj_rows(conn, agg, only_dates=target_dates)
            s.commit()
            total += ins
            print(f'{y}: {"重算" if args.recompute else "新增"} {ins} 天')
    print(f'回填完成，共 {total} 天')


if __name__ == '__main__':
    main()
