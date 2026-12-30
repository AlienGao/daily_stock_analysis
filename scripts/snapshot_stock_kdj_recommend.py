"""生成当日 A 股个股推荐快照（stock_kdj_recommend_daily）。

用法：.venv/bin/python scripts/snapshot_stock_kdj_recommend.py [--date YYYY-MM-DD]
- 与 /api/v1/market/stock-kdj-recommend 共用同一计算核心（评分/趋势/机会/过热分项筛选 + 风险环比↑ + 机会环比↓，排除 ST）
- 仅冻结 A 股推荐；港股推荐在接口读取时按 hk_stock_daily 独立计算后合并，不写入此表
- INSERT OR IGNORE：每个基准日只保留第一次生成的推荐（快照冻结，重复执行不覆盖）
- 每日收盘数据同步后执行一次即可（如 18:00 定时任务）；也可只靠首次页面查询懒生成
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.stock_kdj import ensure_recommend_table, save_recommend_snapshot
from src.storage import DatabaseManager


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--date', type=str, default=None, help='基准日 YYYY-MM-DD（默认=最新交易日）')
    args = ap.parse_args()

    from api.v1.endpoints.market import (
        _RECOMMEND_RULE_VERSION,
        _compute_stock_kdj_recommend,
        _stock_kdj_incremental,
    )
    from api.v1.endpoints.public_fund import _resolve_stock_name
    from src.stock_kdj import load_recommend_snapshot

    db = DatabaseManager()
    latest_str = _stock_kdj_incremental(db)
    anchor = args.date or latest_str

    # 已有快照则不重算（保持冻结语义）
    with db.get_session() as session:
        conn = session.connection()
        ensure_recommend_table(conn)
        existing = load_recommend_snapshot(conn, anchor)
        session.commit()
    if existing:
        print(f'{anchor}: 快照已存在（{len(existing)} 只），跳过（INSERT OR IGNORE 冻结语义）')
        return

    anchor_eff, _, items = _compute_stock_kdj_recommend(db, anchor, latest_str, _resolve_stock_name)
    with db.get_session() as session:
        conn = session.connection()
        n = save_recommend_snapshot(
            conn, anchor_eff, [it.model_dump() for it in items],
            rule_version=_RECOMMEND_RULE_VERSION,
        )
        session.commit()
    print(f'{anchor_eff}: 快照写入 {n} 只（评分≥60 + 趋势确认≥62 + 机会分≥50 + 过热<50 + 风险环比↑ + 机会环比↓，排除 ST）')


if __name__ == '__main__':
    main()
