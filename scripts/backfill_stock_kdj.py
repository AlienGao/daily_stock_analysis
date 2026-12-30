"""一次性回填 stock_kdj_daily：A 股个股级 KDJ 多信号评分原始信号。

用法：.venv/bin/python scripts/backfill_stock_kdj.py [--start-year 2022]
- 信号列见 src/stock_kdj.py 模块注释（KDJ + BIAS20 + 距60日高低点 + 连涨跌）
- 每年一个分块窗口（起点前推 130 自然日做预热），INSERT OR REPLACE 幂等覆盖
- 只存 A 股 6 位主格式代码（排除港股、上证指数与 .SZ/.SH 后缀污染）
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from datetime import date, timedelta

from sqlalchemy import text

from src.stock_kdj import (
    a_share_code_filter,
    compute_stock_kdj_signals,
    ensure_stock_kdj_table,
    write_stock_kdj_rows,
)
from src.storage import DatabaseManager


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--start-year', type=int, default=2022)
    args = ap.parse_args()

    # 以指数交易日历为准（排除假日脏数据日）
    from data_provider.tushare_fetcher import TushareFetcher
    api = TushareFetcher.get_instance()._api
    idx = api.index_daily(ts_code='000001.SH', start_date='20190901', end_date='20261231', fields='trade_date,close')
    sh_days = {f"{str(r.trade_date)[:4]}-{str(r.trade_date)[4:6]}-{str(r.trade_date)[6:]}" for r in idx.itertuples()}

    db = DatabaseManager()
    this_year = date.today().year
    total = 0
    for y in range(args.start_year, this_year + 1):
        win_start = (date(y, 1, 1) - timedelta(days=130)).isoformat()
        end = f"{y}-12-31" if y < this_year else date.today().isoformat()
        with db.get_session() as s:
            conn = s.connection()
            ensure_stock_kdj_table(conn)
            all_dates = {str(r[0]) for r in conn.execute(
                text(f"SELECT DISTINCT date FROM stock_daily WHERE {a_share_code_filter()} "
                     "AND date >= :a AND date <= :b"),
                {"a": f"{y}-01-01", "b": end}).fetchall()}
            all_dates &= sh_days
            df = compute_stock_kdj_signals(conn, win_start, end)
            df = df[df['date'].dt.strftime('%Y-%m-%d').isin(all_dates)].reset_index(drop=True)
            n = write_stock_kdj_rows(conn, df)
            s.commit()
            total += n
            print(f'{y}: 写入 {n} 行')
    print(f'回填完成，共 {total} 行')


if __name__ == '__main__':
    main()
