"""回测：`TqBacktest(start_dt, end_dt)`。"""
from typing import Union
import datetime
import os


class TqBacktest:
    """天勤回测类。起止都是北京时间：`date` 指交易日，`datetime` 指具体时点（没有时区时按北京时间）。

    两个参数的类型检查与换算照原版 `datetime._convert_user_input_to_nano`。"""

    def __init__(self, start_dt: Union[datetime.date, datetime.datetime],
                 end_dt: Union[datetime.date, datetime.datetime], *, source=None) -> None:
        """`source`：本地快照目录（`tqsdk_rs.ext.prepare_case` 生成），用它代替天勤的行情服务。"""
        from tqsdk_rs.api import _user_range_nano
        self._start_dt, self._end_dt = _user_range_nano(start_dt, end_dt)
        self._source = None if source is None else os.fspath(source)


def _backtest_now(api):
    """回测当前时间（纳秒）；不是回测时为 None（任务类取回测时间的入口，不挂在 api 上）。"""
    return api._core.backtest_time() if api._backtest is not None else None
