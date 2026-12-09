"""TqSim。账户由 TqApi 登记到核心，作为本地模拟账户；方法照 Python 3.10.4
`tradeable/sim/tqsim.py`。"""

import math

from tqsdk_rs.tradeable import _Tradeable


class TqSim(_Tradeable):
    def __init__(self, init_balance: float = 10000000.0, account_id: str = None) -> None:
        # 照 Python 3.10.4 `TqSim.__init__`；校验初始资金。
        if float(init_balance) <= 0:  # 照原版：NaN、正无穷接受
            raise Exception("初始资金(init_balance) %s 错误, 请检查 init_balance 是否填写正确" % (init_balance))
        self._account_id = "TQSIM" if account_id is None else account_id
        self._init_balance = float(init_balance)
        self._key = str(id(self))  # 原版 `Tradeable._get_account_key`
        self._config = []  # 交给 TqApi 之前的设置：（"commission" 或 "margin"，合约，值）

    @property
    def _account_name(self):
        return self._account_id

    def _attach(self, api, index):
        if self._api is not None:
            raise Exception("一个 TqSim 实例只能交给一个 TqApi")
        super()._attach(api, index)

    def _spec(self, client_info):
        return {"kind": "sim", "account_id": self._account_id, "init_balance": self._init_balance}

    def _apply_config(self):
        """TqApi 创建之前的设置在账户登记后写入核心。"""
        for kind, symbol, value in self._config:
            if kind == "commission":
                self._api._core.sim_set_commission(self._index, symbol, value)
            else:
                self._api._core.sim_set_margin(self._index, symbol, value)
        self._config = []

    def set_commission(self, symbol: str, commission: float = float('nan')):
        if commission != commission:
            raise Exception("合约手续费不可以设置为 float('nan')")
        if self._api is None:
            self._config.append(("commission", symbol, commission))
            return commission
        return self._api._core.sim_set_commission(self._index, symbol, commission)

    def set_margin(self, symbol: str, margin: float = float('nan')):
        if margin != margin:
            raise Exception("合约保证金不可以设置为 float('nan')")
        if self._api is None:
            self._config.append(("margin", symbol, margin))
            return margin
        self._api._set_margin(self, symbol, margin)
        return margin

    def get_margin(self, symbol: str):
        return float("nan") if self._api is None else self._api._core.sim_margin(self._index, symbol)

    def get_commission(self, symbol: str):
        return float("nan") if self._api is None else self._api._core.sim_commission(self._index, symbol)

    @property
    def trade_log(self):
        return {} if self._api is None else self._api._core.sim_trade_log(self._index)

    @property
    def tqsdk_stat(self):
        """结算报告之前是空字典。"""
        return {} if self._api is None else self._api._core.sim_stat(self._index)
