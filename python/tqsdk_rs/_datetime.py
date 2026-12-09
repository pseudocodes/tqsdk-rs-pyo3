#!/usr/bin/env python
#  -*- coding: utf-8 -*-
# 本文件复制自 tqsdk-python 3.10.4（commit cde7f57e796232b4ed32c35f5689092999e456f7）的 tqsdk/datetime.py，
# 版权归原作者所有，按 Apache License 2.0 使用（许可证全文见本包的 LICENSE-tqsdk，归属见 NOTICE-tqsdk）。
# 改动：只保留 tafunc.py 用到的五个函数和 `_cst_tz`，删去随之不用的 `import time`；函数体未改。
"""
包含有关时间处理的功能函数
"""

__author__ = 'limin'

import datetime
from typing import Union

# 北京时间时区 CST (China Standard Time)
_cst_tz = datetime.timezone(datetime.timedelta(hours=8))


def _datetime_to_timestamp_nano(dt: datetime.datetime) -> int:
    # tqsdk 内部时间必须为东八区时间
    if dt.tzinfo != _cst_tz:
        dt = dt.replace(tzinfo=_cst_tz) if dt.tzinfo is None else dt.astimezone(tz=_cst_tz)
    # timestamp() 返回值精度为 microsecond，直接乘以 1e9 可能有精度问题
    return int(dt.timestamp() * 1000000) * 1000


def _timestamp_nano_to_datetime(nano: int) -> datetime.datetime:
    return datetime.datetime.fromtimestamp((nano // 1000) / 1000000, tz=_cst_tz)


def _timestamp_nano_to_str(nano: int, fmt="%Y-%m-%d %H:%M:%S.%f") -> str:
    return datetime.datetime.fromtimestamp((nano // 1000) / 1000000, tz=_cst_tz).strftime(fmt)


def _str_to_timestamp_nano(current_datetime: str, fmt="%Y-%m-%d %H:%M:%S.%f") -> int:
    return _datetime_to_timestamp_nano(datetime.datetime.strptime(current_datetime, fmt))


def _get_period_timestamp(real_date_timestamp, period_str):
    """
    real_date_timestamp：period_str 所在真实日期的纳秒时间戳（如 period_str 为周一(周二)的夜盘,则real_date_timestamp为上周五(周一)的日期; period_str 为周一的白盘,则real_date_timestamp为周一的日期）
    period_str: quote["trading_time"]["day"] or quote["trading_time"]["night"]
    """
    period_timestamp = []
    for duration in period_str:  # 对于白盘（或夜盘）中的每一个可交易时间段
        start = [int(i) for i in duration[0].split(":")]  # 交易时间段起始点
        end = [int(i) for i in duration[1].split(":")]  # 交易时间段结束点
        period_timestamp.append([real_date_timestamp + (start[0] * 3600 + start[1] * 60 + start[2]) * 1000000000,
                                 real_date_timestamp + (end[0] * 3600 + end[1] * 60 + end[2]) * 1000000000])
    return period_timestamp
