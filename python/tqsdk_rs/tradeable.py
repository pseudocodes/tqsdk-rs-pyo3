"""远端交易账户 TqAccount、TqKq 与多账户 TqMultiAccount。

构造参数与校验照 Python 3.10.4 `tradeable/otg/tqaccount.py`、`tqkq.py`、`base_otg.py`、`multiaccount.py`，代码重新
写过。账户交给 TqApi 后由核心登记。`_account_key` 照原版各类的 `_get_account_key` 在构造时算出；核心内部另有 AccountKey。
"""
import hashlib
import inspect
import uuid


def _md5(text):
    return hashlib.md5(text.encode("utf-8")).hexdigest()


class _Tradeable:
    """账户实例上的 get_account 等四个方法（Python `tradeable/mixin.py`）。"""

    _api = None
    _index = None

    def _attach(self, api, index):
        self._api, self._index = api, index

    def _api_instance(self):
        if self._api is None:
            raise Exception(f"未初始化 TqApi。请在 api 初始化后调用 {inspect.stack()[1].function}。")
        return self._api

    @property
    def _account_key(self):
        return self._key

    def get_account(self):
        return self._api_instance().get_account(account=self)

    def get_position(self, symbol=None):
        return self._api_instance().get_position(symbol, account=self)

    def get_order(self, order_id=None):
        return self._api_instance().get_order(order_id, account=self)

    def get_trade(self, trade_id=None):
        return self._api_instance().get_trade(trade_id, account=self)


class TqAccount(_Tradeable):
    """天勤实盘账户类（期货公司账户）。"""

    def __init__(self, broker_id: str, account_id: str, password: str, front_broker=None, front_url=None,
                 td_url=None, sm: bool = False, *, read_only: bool = False,
                 client_info_provider=None, **kwargs) -> None:
        # 校验顺序照原版：TqAccount.__init__ 先查 front 与多余参数，BaseOtg.__init__ 再查三个必填参数的类型。
        if bool(front_broker) != bool(front_url):
            raise Exception("front_broker 和 front_url 参数需同时填写")
        if type(read_only) is not bool:
            raise TypeError("read_only 必须为 bool")
        if client_info_provider is not None and not callable(client_info_provider):
            raise TypeError("客户端信息提供者必须可调用")
        self._read_only = read_only
        self._client_info_provider = client_info_provider
        account_type = kwargs.pop("account_type", "FUTURE")
        if account_type == "SPOT":
            raise Exception("account_type 账户类型指定错误，目前只支持 FUTURE")
        if len(kwargs) > 0:
            raise TypeError(f"不支持以下参数 {[kwargs.keys()]}")
        if not isinstance(broker_id, str):
            raise Exception("broker_id 参数类型应该是 str")
        if not isinstance(account_id, str):
            raise Exception("account_id 参数类型应该是 str")
        if not isinstance(password, str):
            raise Exception("password 参数类型应该是 str")
        self._broker_id = broker_id.strip()
        self._account_id = account_id.strip()
        self._password = password
        self._front_broker, self._front_url = front_broker, front_url
        self._td_url, self._sm = td_url, sm
        # 原版 `TqAccount._get_account_key`。
        self._key = _md5(self._broker_id + self._account_id + (front_broker or "") + (front_url or "") + (td_url or ""))

    @property
    def _account_name(self):
        return self._account_id

    def _spec(self, client_info):
        # 原版的登录包总带 client_mac_address（`uuid.getnode()`）；client_app_id 与 client_system_info 由
        # `set_client_info_provider` 给出。
        mac = f"{uuid.getnode():012X}"
        spec = {"kind": "broker", "broker_id": self._broker_id, "account_id": self._account_id,
                "password": self._password, "front_broker": self._front_broker, "front_url": self._front_url,
                "td_url": self._td_url, "sm": bool(self._sm),
                "mac_address": "-".join([mac[e:e + 2] for e in range(0, 11, 2)])}
        spec["read_only"] = self._read_only
        if client_info is not None:
            spec["client_info_provider"] = client_info
        return spec


class TqKq(_Tradeable):
    """天勤快期模拟账户类。"""

    def __init__(self, td_url=None, number=None):
        # None 或 0 是主账户，1～99 是辅账户。
        if number is not None and not (isinstance(number, int) and 0 <= number <= 99):
            raise Exception(f"快期模拟账户编号 number 应为 1～99 的整数：{number!r}")
        self._td_url = td_url
        self._account_no = number or None
        # 原版 `TqKq` 以 ("快期模拟", 编号或空串) 构造 BaseOtg，`BaseOtg._get_account_key` 是两者拼接的 md5。
        self._key = _md5("快期模拟" + (str(number) if number else ""))

    @property
    def _account_name(self):
        user = self._api_instance()._auth_user_name()
        return f"{user}:{self._account_no:03d}" if self._account_no else user

    def _spec(self, client_info):
        return {"kind": "kq", "number": self._account_no, "td_url": self._td_url}


class TqMultiAccount:
    """多账户（Python `multiaccount.TqMultiAccount`）。"""

    def __init__(self, accounts=None):
        from tqsdk_rs.sim import TqSim
        self._account_list = accounts if accounts else [TqSim()]
        keys = [a._account_key for a in self._account_list]  # 原版 `_has_duplicate_account`
        if len(set(keys)) != len(keys):
            raise Exception("多账户列表中不允许使用重复的账户实例.")

    def _check_valid(self, account):
        """照上游 `TqMultiAccount._check_valid`，返回账户在列表中的序号，选不出时为 None。"""
        if isinstance(account, str):
            found = [i for i, a in enumerate(self._account_list) if a._account_key == account]
            return found[0] if found else None
        if account is None:
            return 0 if len(self._account_list) == 1 else None
        for i, a in enumerate(self._account_list):
            if a is account:
                return i
        return None
