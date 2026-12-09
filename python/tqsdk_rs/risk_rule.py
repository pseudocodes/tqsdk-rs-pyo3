"""本地风控规则：TqRiskRule 与四个内置规则类。

构造参数、参数检查的文案、公开属性、检查与计数的语义照 Python 3.10.4 `risk_rule.py`，代码重新
写过。规则经 TqApi 的回调桥执行，不在核心登记 OrderGuard，所以不会重复计数。
"""
import time


class TqRiskRule:
    def __init__(self, api, account=None) -> None:
        self._api = api
        index = api._account_index(account)
        if index is None:
            raise Exception("多账户模式下, 需要指定账户实例 account")
        self._account = api._accounts[index]
        self._account_key = self._account._account_key

    def _could_insert_order(self, pack):
        return True, ""

    def _on_insert_order(self, pack):
        pass

    def _could_cancel_order(self, pack):
        return True, ""

    def _on_cancel_order(self, pack):
        pass

    def _on_settle(self):
        pass

    def _existing(self, kind):
        """账户当前作用域里已有的委托或成交（通过集合视图读取）。"""
        return self._api._collection(self._api._account_index(self._account), kind).values()


def _symbols(symbol):
    return [symbol] if isinstance(symbol, str) else symbol


def _is_open(self, pack, symbols):
    symbol = pack["exchange_id"] + "." + pack["instrument_id"]
    return pack["account_key"] == self._account_key and pack["offset"] == "OPEN" and symbol in symbols, symbol


class TqRuleOpenCountsLimit(TqRiskRule):
    """交易日内每个合约的开仓次数上限。"""

    def __init__(self, api, open_counts_limit: int, symbol, account=None) -> None:
        super().__init__(api=api, account=account)
        if open_counts_limit < 0:
            raise Exception("参数 open_volumes_limit 必须大于 0 的数字")  # 原版文案如此
        self.open_counts_limit = open_counts_limit
        self.symbol_list = _symbols(symbol)
        self.data = {s: 0 for s in self.symbol_list}
        for order in self._existing("order"):
            s = order.exchange_id + "." + order.instrument_id
            if order.offset == "OPEN" and s in self.data:
                self.data[s] += 1

    def _could_insert_order(self, pack):
        hit, symbol = _is_open(self, pack, self.symbol_list)
        if hit and self.data[symbol] + 1 > self.open_counts_limit:
            return False, (f"触发风控规则，合约 {symbol} 开仓到达交易日内开仓次数限制 {self.open_counts_limit}, "
                           f"已下单次数 {self.data[symbol]}")
        return True, ""

    def _on_insert_order(self, pack):
        hit, symbol = _is_open(self, pack, self.symbol_list)
        if hit:
            self.data[symbol] += 1

    def _on_settle(self):
        for k in self.data:
            self.data[k] = 0


class TqRuleOpenVolumesLimit(TqRiskRule):
    """交易日内每个合约的开仓手数上限：初始计数取自成交，之后按委托累加。"""

    def __init__(self, api, open_volumes_limit: int, symbol, account=None) -> None:
        super().__init__(api=api, account=account)
        if open_volumes_limit < 0:
            raise Exception("参数 open_volumes_limit 必须大于 0 的数字")
        self.open_volumes_limit = open_volumes_limit
        self.symbol_list = _symbols(symbol)
        self.data = {s: 0 for s in self.symbol_list}
        for trade in self._existing("trade"):
            s = trade.exchange_id + "." + trade.instrument_id
            if trade.offset == "OPEN" and s in self.data:
                self.data[s] += trade.volume

    def _could_insert_order(self, pack):
        hit, symbol = _is_open(self, pack, self.symbol_list)
        if hit and self.data[symbol] + pack["volume"] > self.open_volumes_limit:
            return False, (f"触发风控规则，合约 {symbol} 开仓到达交易日内开仓手数限制 {self.open_volumes_limit}, "
                           f"已下单手数 {self.data[symbol]}, 即将下单手数 {pack['volume']}")
        return True, ""

    def _on_insert_order(self, pack):
        hit, symbol = _is_open(self, pack, self.symbol_list)
        if hit:
            self.data[symbol] += pack["volume"]

    def _on_settle(self):
        for k in self.data:
            self.data[k] = 0


class TqRuleAccOpenVolumesLimit(TqRiskRule):
    """受限合约集合上的累计开仓手数上限。"""

    def __init__(self, api, open_volumes_limit: int, symbol, account=None) -> None:
        super().__init__(api=api, account=account)
        if open_volumes_limit < 0:
            raise Exception("参数 open_volumes_limit 必须大于 0 的数字")
        self.open_volumes_limit = open_volumes_limit
        self.open_volumes = 0
        self.symbol_list = _symbols(symbol)
        for trade in self._existing("trade"):
            if trade.offset == "OPEN" and f"{trade.exchange_id}.{trade.instrument_id}" in self.symbol_list:
                self.open_volumes += trade.volume

    def _could_insert_order(self, pack):
        hit, _ = _is_open(self, pack, self.symbol_list)
        if hit and self.open_volumes + pack["volume"] > self.open_volumes_limit:
            return False, (f"触发风控规则，所有合约日内合约开仓不超过 {self.open_volumes_limit} 手, "
                           f"已下单手数 {self.open_volumes}")
        return True, ""

    def _on_insert_order(self, pack):
        hit, _ = _is_open(self, pack, self.symbol_list)
        if hit:
            self.open_volumes += pack["volume"]

    def _on_settle(self):
        self.open_volumes = 0


class TqRuleOrderRateLimit(TqRiskRule):
    """每个交易所每秒的报单与撤单次数上限；时间取系统单调时钟（原版 `_get_boot_time`）。"""

    def __init__(self, api, limit_per_second: int, exchange_id, account=None) -> None:
        super().__init__(api=api, account=account)
        if limit_per_second <= 0:
            raise Exception("参数 limit_per_second 必须大于 0 的数字")
        self.limit_per_second = limit_per_second
        self.exchange_list = [exchange_id] if isinstance(exchange_id, str) else exchange_id
        self.operation_timestamps = {exchange: [] for exchange in self.exchange_list}

    def _insert_exchange(self, pack):
        if pack["account_key"] == self._account_key and pack["exchange_id"] in self.exchange_list:
            return pack["exchange_id"]
        return None

    def _cancel_exchange(self, pack):
        """撤单的交易所取自目标委托；目标未知时不受限。"""
        if pack["account_key"] != self._account_key or not pack.get("order_id"):
            return None
        orders = self._api._collection(self._api._account_index(self._account), "order")
        order = orders.get(pack["order_id"])
        exchange = order.exchange_id if order is not None else None
        return exchange if exchange in self.exchange_list else None

    def _check(self, exchange, operation):
        now = time.monotonic()
        self.operation_timestamps[exchange] = [t for t in self.operation_timestamps[exchange] if now - t < 1.0]
        count = len(self.operation_timestamps[exchange])
        if count + 1 > self.limit_per_second:
            return False, (f"触发风控规则，交易所 {exchange}, 每秒订单操作次数超过阈值 {self.limit_per_second}, "
                           f"当前秒内已操作次数 {count}, 拒绝第 {count + 1} 次{operation}")
        return True, ""

    def _could_insert_order(self, pack):
        exchange = self._insert_exchange(pack)
        return (True, "") if exchange is None else self._check(exchange, "报单操作")

    def _on_insert_order(self, pack):
        exchange = self._insert_exchange(pack)
        if exchange is not None:
            self.operation_timestamps[exchange].append(time.monotonic())

    def _could_cancel_order(self, pack):
        exchange = self._cancel_exchange(pack)
        return (True, "") if exchange is None else self._check(exchange, "撤单操作")

    def _on_cancel_order(self, pack):
        exchange = self._cancel_exchange(pack)
        if exchange is not None:
            self.operation_timestamps[exchange].append(time.monotonic())

    def _on_settle(self):
        for exchange in self.exchange_list:
            self.operation_timestamps[exchange] = []
