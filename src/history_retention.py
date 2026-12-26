# -*- coding: utf-8 -*-
"""历史数据清理的保留下限。

机会风险 KDJ breadth（以及后复权行情）需要 2020 年起的历史数据，2019 年用于
KDJ 预热。定期清理不再按“固定回溯 N 年”把这段历史删掉：清理截止日统一用
``clamp_cleanup_cutoff`` 夹到 2019-01-01，2019 年及以后的数据不清理。
各清理调用方统一走这里，避免每处手写日期。
"""

from datetime import date
from typing import Union


HISTORY_RETENTION_FLOOR = date(2019, 1, 1)
HISTORY_RETENTION_FLOOR_ISO = HISTORY_RETENTION_FLOOR.isoformat()
HISTORY_RETENTION_FLOOR_COMPACT = HISTORY_RETENTION_FLOOR.strftime("%Y%m%d")


def clamp_cleanup_cutoff(cutoff: Union[date, str]) -> Union[date, str]:
    """把清理截止日夹到保留下限（清理条件是 ``日期 < cutoff``）。

    支持 ``date``、``YYYY-MM-DD`` 与 ``YYYYMMDD`` 三种形式，返回同格式。
    """

    if isinstance(cutoff, date):
        return min(cutoff, HISTORY_RETENTION_FLOOR)
    if isinstance(cutoff, str):
        floor = HISTORY_RETENTION_FLOOR_ISO if "-" in cutoff else HISTORY_RETENTION_FLOOR_COMPACT
        return min(cutoff, floor)
    raise TypeError(f"unsupported cutoff type: {type(cutoff)!r}")
