"""目标持仓与追单任务。

状态机在核心（`tqsdk-rs` 的 `task.rs`），这里的三个类只是门面：照原版检查参数、
保存通道与价格函数，把核心交出的动作（价格函数、通道投递、结束通知）接到这些对象上。核心交出的下单、撤单走
`TqApi` 在协程里调用 `insert_order`、`cancel_order` 的同一条路径，所以照样经过结构校验、本地风控与受控提交
。任务不占用事件循环：每轮的推进是一次对核心的调用，而不是唤醒几个协程。
"""
import asyncio
import time
from inspect import isfunction

from tqsdk_rs.channel import TqChan

_INSERT_TIMEOUT = 30  # 追单任务每一轮结尾等下单任务的秒数（原版 30 秒；测试可调小）


# ---------------------------------------------------------------------------
# 参数检查（文案照原版 `lib/utils.py`）

def _check_volume_limit(min_volume, max_volume):
    if min_volume is not None and min_volume <= 0:
        raise Exception("最小下单手数(min_volume) %s 错误, 请检查 min_volume 是否填写正确" % min_volume)
    if max_volume is not None and max_volume <= 0:
        raise Exception("最大下单手数(max_volume) %s 错误, 请检查 max_volume 是否填写正确" % max_volume)
    if (min_volume is None and max_volume) or (max_volume is None and min_volume):
        raise Exception("最小下单手数(min_volume) %s 和 最大下单手数(max_volume) %s 必须用时填写" % (min_volume, max_volume))
    if min_volume and max_volume and min_volume > max_volume:
        raise Exception("最小下单手数(min_volume) %s ，最大下单手数(max_volume) %s 错误, 请检查 min_volume, max_volume "
                        "是否填写正确" % (min_volume, max_volume))
    return (int(min_volume) if min_volume else None), (int(max_volume) if max_volume else None)


def _check_direction(direction):
    if direction not in ("BUY", "SELL"):
        raise Exception("下单方向(direction) %s 错误, 请检查 direction 参数是否填写正确" % direction)
    return direction


def _check_offset(offset):
    if offset not in ("OPEN", "CLOSE", "CLOSETODAY"):
        raise Exception("开平标志(offset) %s 错误, 请检查 offset 是否填写正确" % offset)
    return offset


def _check_offset_priority(offset_priority):
    rest = offset_priority.replace(",", "")
    for word in ("今", "昨", "开"):
        rest = rest.replace(word, "", 1)
    if rest:
        raise Exception("开平仓顺序(offset_priority) %s 错误, 请检查 offset_priority 参数是否填写正确" % offset_priority)
    return offset_priority


def _check_volume(volume):
    checked = int(volume)
    if checked <= 0:
        raise Exception("下单手数(volume) %s 错误, 请检查 volume 是否填写正确" % volume)
    return checked


def _check_price(price):
    if price in ("ACTIVE", "PASSIVE") or isfunction(price):
        return price
    raise Exception("下单方式(price) %s 错误, 请检查 price 参数是否填写正确" % price)


# ---------------------------------------------------------------------------
# 门面的公共部分

def _price_mode(price):
    return price if price in ("ACTIVE", "PASSIVE") else "CUSTOM"


def _is_root(api):
    """原版的根任务是在事件循环之外建立的任务：它的异常由 `wait_update` 抛出，`close` 时被取消。"""
    return asyncio.current_task(loop=api._loop) is None


class _TaskHandle:
    """核心任务的句柄（原版的 `asyncio.Task` 中这里用到的部分）：`done()`、`cancel()`、可 `await`。"""

    def __init__(self, api, task_id):
        self._api = api
        self._id = task_id
        self._future = api._loop.create_future()

    def done(self):
        return self._future.done()

    def cancel(self):
        return self._api._core.cancel_task(self._id)

    def __await__(self):
        return self._future.__await__()

    def _finish(self, kind, exc, raised):
        if kind == "cancelled":
            self._future.cancel()
        elif kind == "failed":
            self._future.set_exception(exc)
            if raised:
                self._future.exception()  # 原版的调度器已取走根任务的异常
        else:
            self._future.set_result(None)


def _attach(obj, api, task_id):
    obj._task = _TaskHandle(api, task_id)
    api._task_objects[task_id] = obj


# ---------------------------------------------------------------------------
# TargetPosTask

class TargetPosTask:
    """目标持仓任务：同一个 api、账户、合约只有一个实例。"""

    _instances = {}

    def __new__(cls, api, symbol, price="ACTIVE", offset_priority="今昨,开", min_volume=None, max_volume=None,
                trade_chan=None, trade_objs_chan=None, account=None, support_open_min_volume=False,
                target_volume_chan=None, *args, **kwargs):
        index = api._account_index(account)
        if index is None:
            raise Exception("多账户模式下, 需要指定账户实例 account")
        key = api._accounts[index]._account_key + "#" + symbol
        instance = cls._instances.get(key)
        if instance is None:
            instance = super().__new__(cls)
            instance._fresh = True
            cls._instances[key] = instance
            return instance
        checks = [
            (instance._offset_priority != offset_priority,
             "您试图用不同的 offset_priority 参数创建两个 %s 调仓任务, offset_priority参数原为 %s, 现为 %s"
             % (symbol, instance._offset_priority, offset_priority)),
            (instance._price != price,
             "您试图用不同的 price 参数创建两个 %s 调仓任务, price参数原为 %s, 现为 %s" % (symbol, instance._price, price)),
            (instance._min_volume_arg != min_volume,
             f"您试图用不同的 min_volume 参数创建两个 {symbol} 调仓任务, min_volume 参数原为 {instance._min_volume_arg}, "
             f"现为 {min_volume}"),
            (instance._max_volume_arg != max_volume,
             f"您试图用不同的 max_volume 参数创建两个 {symbol} 调仓任务, max_volume 参数原为 {instance._max_volume_arg}, "
             f"现为 {max_volume}"),
            (instance._trade_chan is not trade_chan,
             f"您试图用不同的 trade_chan 参数创建两个 {symbol} 调仓任务, trade_chan 原对象 id 为 "
             f"{id(instance._trade_chan)}, 现为 {id(trade_chan)}"),
            (instance._trade_objs_chan is not trade_objs_chan,
             f"您试图用不同的 trade_objs_chan 参数创建两个 {symbol} 调仓任务, trade_objs_chan 原对象 id 为 "
             f"{id(instance._trade_objs_chan)}, 现为 {id(trade_objs_chan)}"),
            (instance._support_open_min_volume != support_open_min_volume,
             f"您试图用不同的 support_open_min_volume 参数创建两个 {symbol} 调仓任务, support_open_min_volume 参数原为 "
             f"{instance._support_open_min_volume}, 现为 {support_open_min_volume}"),
            (instance._target_volume_chan is not target_volume_chan,
             f"您试图用不同的 target_volume_chan 参数创建两个 {symbol} 调仓任务, target_volume_chan 原对象 id 为 "
             f"{id(instance._target_volume_chan)}, 现为 {id(target_volume_chan)}"),
        ]
        for differs, message in checks:
            if differs:
                raise Exception(message)
        instance._fresh = False
        return instance

    def __init__(self, api, symbol, price="ACTIVE", offset_priority="今昨,开", min_volume=None, max_volume=None,
                 trade_chan=None, trade_objs_chan=None, account=None, support_open_min_volume=False,
                 target_volume_chan=None):
        if not self._fresh:
            return
        self._api = api
        index = api._account_index(account)
        self._account = api._accounts[index]
        self._key = self._account._account_key + "#" + symbol
        self._symbol = symbol
        self._offset_priority = _check_offset_priority(offset_priority)
        self._min_volume_arg, self._max_volume_arg = min_volume, max_volume  # 单例比较用调用者给的原值
        min_volume, max_volume = _check_volume_limit(min_volume, max_volume)
        self._price = _check_price(price)
        self._pos = api.get_position(symbol, account=self._account)
        self._trade_chan = trade_chan
        self._trade_objs_chan = trade_objs_chan
        self._target_volume_chan = target_volume_chan
        self._support_open_min_volume = bool(support_open_min_volume)
        self._finished = api._loop.create_future()
        channels = (trade_chan is not None, trade_objs_chan is not None, target_volume_chan is not None)
        task_id = api._core.spawn_target_pos(index, symbol, _price_mode(price), offset_priority, min_volume,
                                             max_volume, self._support_open_min_volume, channels, _is_root(api),
                                             _INSERT_TIMEOUT, time.time() - 0.005)
        _attach(self, api, task_id)

    def _on_exit(self):
        """删除单例、关闭 target_volume_chan，之后 `is_finished()` 为真。"""
        TargetPosTask._instances.pop(self._key, None)
        if self._target_volume_chan is not None:
            self._target_volume_chan._close_nowait()
        self._finished.set_result(True)

    def __await__(self):
        return self._finished.__await__()

    def set_target_volume(self, volume):
        if self._task.done():
            raise Exception("已经结束的 TargetPosTask 实例不可以再设置手数。")
        self._api._core.set_target_volume(self._task._id, int(volume))

    def cancel(self):
        self._task.cancel()

    def is_finished(self):
        return self._finished.done() and self._finished.result()


# ---------------------------------------------------------------------------
# 追单任务

class InsertOrderUntilAllTradedTask:
    """按对价（或排队价、价格函数）下单直到全部成交；价格变得不利时撤单重下。"""

    def __init__(self, api, symbol, direction, offset, volume, min_volume=None, max_volume=None, price="ACTIVE",
                 trade_chan=None, trade_objs_chan=None, account=None):
        self._api = api
        self._account = account
        self._symbol = symbol
        self._direction = _check_direction(direction)
        self._offset = _check_offset(offset)
        self._volume = _check_volume(volume)
        self._min_volume, self._max_volume = _check_volume_limit(min_volume, max_volume)
        self._price = _check_price(price)
        self._trade_chan = trade_chan
        self._trade_objs_chan = trade_objs_chan
        index = api._select(account)
        task_id = api._core.spawn_chase(index, symbol, self._direction, self._offset, self._volume, self._min_volume,
                                        self._max_volume, _price_mode(price),
                                        (trade_chan is not None, trade_objs_chan is not None), _is_root(api),
                                        _INSERT_TIMEOUT)
        _attach(self, api, task_id)


# ---------------------------------------------------------------------------
# 下单任务

class InsertOrderTask:
    """下一个委托，把委托快照、成交手数与成交记录放进通道，直到委托结束且成交记录齐全。"""

    def __init__(self, api, symbol, direction, offset, volume, limit_price=None, order_chan=None, trade_chan=None,
                 trade_objs_chan=None, account=None):
        self._api = api
        self._account = account
        self._symbol = symbol
        self._direction = _check_direction(direction)
        self._offset = _check_offset(offset)
        self._volume = _check_volume(volume)
        self._limit_price = float(limit_price) if limit_price is not None else None
        self._order_chan = order_chan if order_chan is not None else TqChan(api)
        self._trade_chan = trade_chan
        self._trade_objs_chan = trade_objs_chan
        self._last = None
        index = api._select(account)
        task_id = api._core.spawn_insert(index, symbol, self._direction, self._offset, self._volume,
                                         self._limit_price, (True, trade_chan is not None,
                                                             trade_objs_chan is not None), _is_root(api))
        _attach(self, api, task_id)

    def _on_snapshot(self, order):
        """委托快照与上次不同时放进委托通道；第一次总是放。"""
        current = {k: v for k, v in order.items() if not k.startswith("_")}
        if self._last is None or current != self._last:
            self._last = current
            self._order_chan.send_nowait(current)


__all__ = ["TargetPosTask", "InsertOrderUntilAllTradedTask", "InsertOrderTask"]
