"""业务对象的 Python 包装。

包装对象持有 `_core.LiveObject`，读取核心中最近一次发布的值；同一身份只有一个包装对象（由 TqApi 缓存）。支持属性访问、
下标访问、`keys()`、`items()` 和迭代，键的集合与顺序同 Python 3.10.4 `objs.py`。用户自定义的
属性保存在包装对象上，不进入核心；对已建模字段和未建模的线上键赋值照原版：之后读到赋的值，直到线上
再给出这个键。
"""

import json
from collections.abc import Mapping, MutableMapping

import pandas as pd

from tqsdk_rs import _core


class _Entity:
    _KEYS = ()
    _KEY_SET = frozenset()
    # 本地模拟账户对象的辅助键：值取自核心的 SimControl；还没有值时不出现，与 Python 字典里还没有这个
    # 键相同。
    _EXTRA = ()

    def __init__(self, live, extra=None):
        object.__setattr__(self, "_live", live)
        object.__setattr__(self, "_extra", extra)
        # 协程路径下单在提交之前的本地字段；对象出现后读核心的值。
        object.__setattr__(self, "_local", None)

    def _extra_value(self, name):
        """模拟账户的辅助键与未建模的线上键；没有时为 None。赋过值时是赋的值。"""
        value = self._live._get(name)
        if value is not None or self._extra is None:
            return value
        return self._extra(self, name)

    def _extra_keys(self):
        return [] if self._extra is None else self._extra(self, None)

    def _value(self, name):
        if self._local is not None and not self._live._present() and name in self._local:
            return self._local[name]
        return self._live._get(name)

    def _deleted(self, key):
        return type(self) is Order and not isinstance(self._live, _Detached) and self._live._field_deleted(key)

    def __getattr__(self, name):
        # 只在常规属性查找失败时调用：用户属性在 __dict__ 中，先于这里被找到。
        if name in type(self)._KEY_SET:
            if self._deleted(name):
                raise AttributeError(name)
            return self._value(name)
        value = self._extra_value(name)
        if value is not None:
            return value
        raise AttributeError(f"{type(self).__name__} 没有属性 {name!r}")

    def __setattr__(self, name, value):
        if name in type(self)._KEY_SET or self._extra_value(name) is not None:
            # 照原版 `Entity`，字段就是字典里的值：赋的值保存到线上再次给出这个键为止。
            if isinstance(self._live, _Detached):
                self._live._assign(name, value)
            else:
                self._api._core.assign(self._live, name, value)
            if self._local is not None:
                self._local.pop(name, None)
            return
        object.__setattr__(self, name, value)

    def __getitem__(self, key):
        if key in type(self)._KEY_SET:
            if self._deleted(key):
                raise KeyError(key)
            return self._value(key)
        value = self._extra_value(key)
        if value is not None:
            return value
        try:
            return self.__dict__[key]
        except KeyError:
            raise KeyError(key) from None

    def __setitem__(self, key, value):
        self.__setattr__(key, value)

    def __contains__(self, key):
        if key in type(self)._KEY_SET:
            return not self._deleted(key)
        return self._extra_value(key) is not None or key in self.__dict__

    def keys(self):
        cls = type(self)
        keys = list(cls._KEYS)
        if cls in (Order, RiskManagementRule, RiskManagementData):
            keys = [k for k in keys if not self._deleted(k)]
        return keys + self._extra_keys() + [k for k in self.__dict__ if not k.startswith("_")]

    def values(self):
        return [self[k] for k in self.keys()]

    def update(self, other):
        """`MutableMapping.update`：逐项赋值。"""
        for k, v in other.items():
            self[k] = v

    def items(self):
        return [(k, self[k]) for k in self.keys()]

    def get(self, key, default=None):
        return self[key] if key in self else default

    def __iter__(self):
        return iter(self.keys())

    def __len__(self):
        return len(self.keys())

    def __str__(self):
        return str(dict(self.items()))

    def __repr__(self):
        return f"{type(self).__name__}, D({dict(self.items())})"


def _entity(name, keys, methods=None, extra=()):
    cls = type(name, (_Entity,), {"_KEYS": tuple(keys), "_KEY_SET": frozenset(keys), "_EXTRA": tuple(extra),
                                  **(methods or {})})
    Mapping.register(cls)
    return cls


def _await_task(self):
    """`await quote` 等待它的内部任务（TqApi 在创建包装对象时建立）。"""
    return self._task.__await__()


# 键的顺序由核心给出，在第一次创建对象时填入。
class _Group(Mapping):
    """风控对象的嵌套组（如 `rule.self_trade`）：读父对象的 `组名.字段名`。"""

    def __init__(self, parent, group, keys):
        self._parent, self._group, self._keys = parent, group, keys

    def __getattr__(self, name):
        if name.startswith("_") or name not in self._keys:
            raise AttributeError(name)
        return self._parent._value(f"{self._group}.{name}")

    def __getitem__(self, key):
        if key not in self._keys:
            raise KeyError(key)
        return self._parent._value(f"{self._group}.{key}")

    def __iter__(self):
        return iter(self._keys)

    def __len__(self):
        return len(self._keys)

    def __repr__(self):
        return str(dict(self.items()))


def _grouped(name, top, groups):
    """RiskManagementRule、RiskManagementData：顶层字段加三个嵌套组，键与默认值照 `objs.py`。"""
    keys = tuple(top) + tuple(g for g, _, _ in groups)

    def make_group(group, cls_name, fields):
        def get(self):
            cache = self.__dict__.setdefault("_groups", {})
            if group not in cache:
                cache[group] = type(cls_name, (_Group,), {})(self, group, fields)
            return cache[group]
        return property(get)

    names = {g for g, _, _ in groups}

    def value(self, key):
        if key in names:  # 下标读取嵌套组时与属性相同，得到稳定的子对象
            return getattr(self, key)
        return _Entity._value(self, key)

    def deleted(self, key):
        return key in top and not isinstance(self._live, _Detached) and self._live._field_deleted(key)

    methods = {g: make_group(g, c, f) for g, c, f in groups}
    methods["_value"] = value
    methods["_deleted"] = deleted
    return _entity(name, keys, methods)


def _related(method):
    """每次访问重新生成字典，值是集合里的同一批包装对象。"""
    return property(lambda self: self._api._related(self, method))


Quote = _entity("Quote", (), {"__await__": _await_task})
Account = _entity("Account", ())
Position = _entity("Position", (), {"orders": _related("position_orders")},
                   extra=("last_price", "underlying_last_price", "future_margin"))
Order = _entity("Order", (), {"trade_records": _related("trade_records")},
                extra=("frozen_margin", "frozen_premium", "user_id"))
Trade = _entity("Trade", (), extra=("commission", "user_id"))

RiskManagementRule = _grouped("RiskManagementRule", ["user_id", "exchange_id", "enable"], [
    ("self_trade", "SelfTradeRule", ("count_limit",)),
    ("frequent_cancellation", "FrequentCancellationRule",
     ("insert_order_count_limit", "cancel_order_count_limit", "cancel_order_percent_limit")),
    ("trade_position_ratio", "TradePositionRatioRule", ("trade_units_limit", "trade_position_ratio_limit")),
])
RiskManagementData = _grouped("RiskManagementData", ["user_id", "exchange_id", "instrument_id"], [
    ("self_trade", "SelfTrade", ("highest_buy_price", "lowest_sell_price", "self_trade_count", "rejected_count")),
    ("frequent_cancellation", "FrequentCancellation",
     ("insert_order_count", "cancel_order_count", "cancel_order_percent", "rejected_count")),
    ("trade_position_ratio", "TradePositionRatio",
     ("trade_units", "net_position_units", "trade_position_ratio", "rejected_count")),
])
TradingStatus = _entity("TradingStatus", (), {"__await__": _await_task})
_CLASSES = {"trading_status": TradingStatus, "quote": Quote, "account": Account, "position": Position, "order": Order, "trade": Trade,
            "risk_rule": RiskManagementRule, "risk_data": RiskManagementData}


class _Detached:
    """多账户下不带 account 调用 get_order、get_trade（以及照原版同样不检查账户的两个服务端风控 getter）
    得到的空对象。代替 `_core.LiveObject`：各字段是原型的默认值（`objs.py`），不与任何账户关联，永不更新。"""

    _DEFAULTS = {
        "order": {"is_swap_order": False, "volume_orign": 0, "volume_left": 0, "insert_date_time": 0, "limit_price": float("nan"),
                  "trade_price": float("nan"), "is_dead": None, "is_online": None, "is_error": None},
        "trade": {"price": float("nan"), "volume": 0, "trade_date_time": 0},
    }

    def __init__(self, kind):
        self._k = kind
        self._assigned = {}

    def _assign(self, name, value):
        self._assigned[name] = value  # 永不更新，赋的值一直保留

    def _get(self, name):
        if name in self._assigned:
            return self._assigned[name]
        if self._k in ("risk_rule", "risk_data"):  # RiskManagementRule、RiskManagementData 的默认值
            if name == "enable":
                return False
            if "." in name:
                field = name.split(".", 1)[1]
                return float("nan") if any(w in field for w in ("percent", "ratio", "price")) else 0
            return ""
        return self._DEFAULTS[self._k].get(name, "")

    def _keys(self):
        return _core._keys(self._k)

    def _kind(self):
        return self._k

    def _present(self):
        return False

    def _extras(self):
        return []


def wrap(live, extra=None):
    """把 `_core` 返回的 LiveObject 换成对应的 Python 类实例。`extra(obj, name)` 读取辅助键，`name` 为 None 时
    返回辅助键的列表。"""
    cls = _CLASSES[live._kind()]
    if not cls._KEYS and live._kind() not in ("risk_rule", "risk_data"):
        keys = live._keys()
        cls._KEYS, cls._KEY_SET = tuple(keys), frozenset(keys)
    return cls(live, extra)


class Notice(MutableMapping):
    """通知表的一项，照原版 `entity.Entity`：键值保存在实例的 `__dict__` 里，可以下标或属性读取；
    以下划线开头的键（`_account_name`）不出现在迭代、`len` 和 `repr` 里。"""

    def __init__(self, data):
        self.__dict__.update(data)

    def __getitem__(self, key):
        return self.__dict__[key]

    def __setitem__(self, key, value):
        self.__dict__[key] = value

    def __delitem__(self, key):
        del self.__dict__[key]

    def __iter__(self):
        return iter([k for k in self.__dict__ if not k.startswith("_")])

    def __len__(self):
        return len([k for k in self.__dict__ if not k.startswith("_")])

    def __repr__(self):
        return str(dict(self.items()))


class QueryView(Notice):
    """`query_graphql` 的结果节点：`query`、`variables`，以及 `result` 或 `error`，键序同服务端。
    同一个 query_id 是同一个对象。照原版 `entity.Entity`照原版：可以赋值，嵌套的字典也是
    Entity，列表是普通列表；新的节点按 `_merge_diff` 并入，没有给出的键保留。"""

    def __init__(self):
        super().__init__({})

    def _fill(self, node):
        _merge(self, node)


def _merge(target, node):
    """原版 `diff._merge_diff`：字典递归并入（嵌套的是 Entity），None 删除键，其余直接赋值。"""
    for k, v in node.items():
        if v is None:
            target.__dict__.pop(k, None)
        elif isinstance(v, dict):
            sub = target.__dict__.get(k)
            if not isinstance(sub, Notice):
                sub = target.__dict__[k] = Notice({})
            _merge(sub, v)
        else:
            target.__dict__[k] = v


def _from_json(text):
    """附加字段表里的对象值是 Entity 那样的映射（嵌套的对象也是），数组是普通列表。"""
    value = json.loads(text)
    if isinstance(value, dict):
        entity = Notice({})
        _merge(entity, value)
        return entity
    return value


class Collection(Mapping):
    """集合形式的 `get_position()`、`get_order()` 等：同一账户同一类别是同一个对象；成员是核心中
    存在的成员加上本 api 用带 key 的 getter 建立过的占位对象，按首次出现的顺序。"""

    def __init__(self, api, index, kind):
        self._api, self._index, self._kind = api, index, kind

    def _members(self):
        return self._api._members_of(self._index, self._kind)

    def __getitem__(self, key):
        members = self._members()
        if key not in members:
            raise KeyError(key)
        return members[key]

    def __iter__(self):
        return iter(self._members())

    def __len__(self):
        return len(self._members())

    def __contains__(self, key):
        return key in self._members()

    def __repr__(self):
        return str({k: dict(v.items()) for k, v in self._members().items()})


class TqDataFrame(pd.DataFrame):
    """活 DataFrame 的类型：只增加实例属性 `_api`、`_task` 和 `__await__`，不重写 `_constructor`，
    所以 `df.copy()`、`df[["close"]]` 这类派生结果是普通 DataFrame。两个属性放在 `__dict__`
    里，不成为列。"""

    def __init__(self, api, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.__dict__["_api"] = api
        self.__dict__["_task"] = None

    def __await__(self):
        return self.__dict__["_task"].__await__()


class QuoteList(list):
    """`get_quote_list` 的返回值（照 Python 3.10.4 `objs_not_entity.QuoteList`）。内部任务在列表内各合约的合约信息
    就绪、通过权限检查、行情已到（有标的时标的也满足）后完成并返回列表本身；合约不存在或没有权限时以异常结束。"""

    def __init__(self, api, quotes):
        self._api = api
        list.__init__(self, quotes)
        self._task = api.create_task(api._until(lambda: all(api._core.quote_ready(q._live, True) for q in self),
                                                self), _caller_api=True)

    def __await__(self):
        return self._task.__await__()


class _Fields(Mapping):
    """字段对象的映射接口：原版的 TradingTime、CategoryInfo 是 `Entity`（MutableMapping），`tafunc._get_volatility`
    等处用 `.get` 读它们。"""
    __slots__ = ()
    def __getitem__(self, key):
        if key not in self.__slots__:
            raise KeyError(key)
        return getattr(self, key)
    def __iter__(self):
        return iter(self.__slots__)
    def __len__(self):
        return len(self.__slots__)
    def __repr__(self):
        return str(dict(self))
class TradingTime(_Fields):
    """交易时间段；`day`、`night` 是 `[开始, 结束]` 的列表，小时数可以超过 23。"""
    __slots__ = ("day", "night")
    def __init__(self, day, night):
        self.day = day
        self.night = night
class CategoryInfo(_Fields):
    __slots__ = ("id", "name")
    def __init__(self, id, name):
        self.id = id
        self.name = name
