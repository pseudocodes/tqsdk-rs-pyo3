"""查询入口的返回容器。基类、列顺序、构造后的初始内容与 `__await__` 同 Python 3.10.4
`objs_not_entity.py`；内容由核心的请求结果填入，表的构造照原版的 pandas 操作序列。新写的类，不导入原版模块。

每个容器的内部任务等待核心请求（`TqApi._request`），完成后填入内容并返回容器自身。"""

import datetime
from collections import namedtuple

import numpy
from pandas import DataFrame, Index, Series

from tqsdk_rs._datetime import _str_to_timestamp_nano
from tqsdk_rs.tafunc import _get_d1, _get_t_series, get_delta, get_gamma, get_impv, get_rho, get_theta, get_vega


class SymbolList(list):
    """`fill` 是协程函数，返回合约代码的列表。"""

    def __init__(self, api, fill):
        list.__init__(self, [])
        self._api = api
        self._task = api.create_task(self._run(fill), _caller_api=True)

    async def _run(self, fill):
        self += await fill()
        return self

    def __await__(self):
        return self._task.__await__()


class SymbolLevelList(namedtuple('SymbolLevel', ['in_money_options', 'at_money_options', 'out_of_money_options'])):
    """`fill` 是协程函数，返回（实值，平值，虚值）三个列表。"""

    def __new__(cls, *args, **kwargs):
        return super().__new__(cls, in_money_options=[], at_money_options=[], out_of_money_options=[])

    def __init__(self, api, fill):
        self._api = api
        self._task = api.create_task(self._run(fill), _caller_api=True)

    async def _run(self, fill):
        for target, items in zip(self, await fill()):
            target.extend(items)
        return self

    def __await__(self):
        return self._task.__await__()


# 原版 `_get_col_dtype` 的 24 个浮点列。
_FLOAT_COLUMNS = {
    "price_tick", "volume_multiple", "open_limit", "strike_price", "upper_limit", "lower_limit", "pre_settlement",
    "pre_close", "pre_open_interest", "max_limit_order_volume", "max_market_order_volume", "min_limit_order_volume",
    "min_market_order_volume", "open_max_market_order_volume", "open_max_limit_order_volume",
    "open_min_market_order_volume", "open_min_limit_order_volume", "expire_datetime", "expire_rest_days",
    "delivery_year", "delivery_month", "last_exercise_datetime", "exercise_year", "exercise_month",
}


def _get_col_dtype(col):
    if col == "expired":
        return bool
    if col == "price_decs":
        return int
    return float if col in _FLOAT_COLUMNS else object


_NAN = float("nan")
# 构造后的初始行：原版 `Quote(None)` 原型的默认值（交易时段两列不在原型里，为 None）。
_SYMBOL_INFO_DEFAULTS = {
    "ins_class": "", "instrument_id": "", "instrument_name": "", "price_tick": _NAN, "price_decs": 0,
    "volume_multiple": 0, "open_limit": 0, "max_limit_order_volume": 0, "max_market_order_volume": 0,
    "min_limit_order_volume": 0, "min_market_order_volume": 0, "open_max_market_order_volume": 0,
    "open_max_limit_order_volume": 0, "open_min_market_order_volume": 0, "open_min_limit_order_volume": 0,
    "underlying_symbol": "", "strike_price": _NAN, "exchange_id": "", "product_id": "", "expired": False,
    "expire_datetime": _NAN, "expire_rest_days": _NAN, "delivery_year": 0, "delivery_month": 0,
    "last_exercise_datetime": _NAN, "exercise_year": 0, "exercise_month": 0, "option_class": "",
    "upper_limit": _NAN, "lower_limit": _NAN, "pre_settlement": _NAN, "pre_open_interest": 0, "pre_close": _NAN,
    "trading_time_day": None, "trading_time_night": None,
}


class TqSymbolDataFrame(DataFrame):
    """35 列，每个合约一行；完成后各列按 `_get_col_dtype` 的类型整列替换。"""

    def __init__(self, api, symbol_list):
        self.__dict__["_api"] = api
        self.__dict__["_symbol_list"] = symbol_list
        columns = list(_SYMBOL_INFO_DEFAULTS)
        data = [{k: (s if k == "instrument_id" else v) for k, v in _SYMBOL_INFO_DEFAULTS.items()} for s in symbol_list]
        DataFrame.__init__(self, data=data, columns=columns)
        self.__dict__["_task"] = api.create_task(self._run(), _caller_api=True)

    async def _run(self):
        api, symbols = self.__dict__["_api"], self.__dict__["_symbol_list"]
        if api._backtest:
            # 照原版 `TqSymbolDataFrame.async_update`：回测下发一条带回测时间（微秒精度）的
            # 合约信息查询，用它的结果；不等合约信息就绪。
            rid = api._core.begin_symbol_infos(symbols, api._core.backtest_time() // 1000 * 1000)
            await api._request(rid)
            infos = api._core.take_symbol_infos(rid)
        else:
            await api._ensure_symbol_async(symbols)
            infos = [api._core.symbol_info(s) for s in symbols]
        for col in _SYMBOL_INFO_DEFAULTS:
            values = [info[col] for info in infos]
            # 原版 `_quotes_to_dataframe`：expire_rest_days 直接赋列表（列类型由取值决定），其余按 `_get_col_dtype`。
            self[col] = values if col == "expire_rest_days" else Series(values, dtype=_get_col_dtype(col))
        if api._backtest:
            # 原版 `TqSymbolDataFrame.async_update`：回测时这五个字段为 NaN。
            self.loc[:, ["upper_limit", "lower_limit", "pre_settlement", "pre_open_interest", "pre_close"]] = numpy.nan
        return self

    def __await__(self):
        return self.__dict__["_task"].__await__()


class TqMdSettlementDataFrame(DataFrame):
    """逐行赋值后按日期、合约排序。"""

    def __init__(self, api, symbol, days, start_dt):
        self.__dict__["_api"] = api
        DataFrame.__init__(self, data=[], columns=["datetime", "symbol", "settlement"])
        self.__dict__["_task"] = api.create_task(self._run(symbol, days, start_dt), _caller_api=True)

    async def _run(self, symbol, days, start_dt):
        api = self.__dict__["_api"]
        symbols = [symbol] if isinstance(symbol, str) else list(symbol)
        await api._ensure_symbol_async(symbols)
        start = None if start_dt is None else int(start_dt.strftime("%Y%m%d"))
        rid = api._core.begin_settlement(symbols, days, start)
        await api._request(rid)
        for i, (dt, s, settlement) in enumerate(api._core.take_settlement(rid)):
            self.loc[i] = {"datetime": dt, "symbol": s, "settlement": settlement}
        self.sort_values(by=['datetime', 'symbol'], inplace=True, ignore_index=True)
        api._clear_rounds += 1  # 照原版：读完结果后发出清除数据的一包，它是单独的一轮
        return self

    def __await__(self):
        return self.__dict__["_task"].__await__()


_RANKING_COLUMNS = ["datetime", "symbol", "exchange_id", "instrument_id", "broker", "volume", "volume_change",
                    "volume_ranking", "long_oi", "long_change", "long_ranking", "short_oi", "short_change",
                    "short_ranking"]


class TqSymbolRankingDataFrame(DataFrame):
    """逐行赋值，去掉所选名次为空的行，按日期和该名次排序。"""

    def __init__(self, api, symbol, ranking_type, days, start_dt, broker):
        self.__dict__["_api"] = api
        DataFrame.__init__(self, data=[], columns=_RANKING_COLUMNS)
        self.__dict__["_task"] = api.create_task(
            self._run(symbol, f"{ranking_type.lower()}_ranking", days, start_dt, broker), _caller_api=True)

    async def _run(self, symbol, ranking, days, start_dt, broker):
        api = self.__dict__["_api"]
        await api._ensure_symbol_async([symbol])
        start = None if start_dt is None else int(start_dt.strftime("%Y%m%d"))
        rid = api._core.begin_ranking(symbol, days, start, broker)
        await api._request(rid)
        for i, row in enumerate(api._core.take_ranking(rid)):
            self.loc[i] = row
        self.dropna(subset=[ranking], inplace=True)
        self.sort_values(by=['datetime', ranking], inplace=True, ignore_index=True)
        api._clear_rounds += 1  # 照原版：读完结果后发出清除数据的一包，它是单独的一轮
        return self

    def __await__(self):
        return self.__dict__["_task"].__await__()


_GREEKS_COLUMNS = ["instrument_id", "instrument_name", "option_class", "expire_rest_days", "expire_datetime",
                   "underlying_symbol", "strike_price", "delta", "gamma", "theta", "vega", "rho"]


class TqOptionGreeksDataFrame(DataFrame):
    """输入取自各期权及其标的的 Quote，数值由 `tqsdk_rs.tafunc` 计算。"""

    def __init__(self, api, symbol_list, v_list, r):
        self.__dict__["_api"] = api
        DataFrame.__init__(self, data=[], columns=_GREEKS_COLUMNS)
        self.__dict__["_task"] = api.create_task(self._run(symbol_list, v_list, r), _caller_api=True)

    async def _run(self, symbol_list, v_list, r):
        api = self.__dict__["_api"]
        quotes = await api.get_quote_list(symbol_list)
        if not all([q.ins_class.endswith("OPTION") for q in quotes]):
            raise Exception("quote 参数列表中元素必须是期权类型")
        for i, q in enumerate(quotes):
            self.loc[i] = {k: q.get(k, _NAN) for k in _GREEKS_COLUMNS}
        close = Series(data=[q.last_price for q in quotes])
        underlying = Series(data=[api.get_quote(q.underlying_symbol).last_price for q in quotes])
        o = Series(data=[q.option_class for q in quotes])
        t = _get_t_series(Series(data=[_str_to_timestamp_nano(q.datetime) for q in quotes]), 0,
                          Series(data=[q.expire_datetime for q in quotes]))
        k = self["strike_price"]
        v = get_impv(underlying, close, k, r, 0.3, t, o) if v_list is None else Series(data=v_list)
        d1 = _get_d1(underlying, k, r, v, t)
        self["delta"] = get_delta(underlying, k, r, v, t, o, d1)
        self["theta"] = get_theta(underlying, k, r, v, t, o, d1)
        self["gamma"] = get_gamma(underlying, k, r, v, t, d1)
        self["vega"] = get_vega(underlying, k, r, v, t, d1)
        self["rho"] = get_rho(underlying, k, r, v, t, o, d1)
        return self

    def __await__(self):
        return self.__dict__["_task"].__await__()


class TqEdbIndexDataFrame(DataFrame):
    """列是请求的 id，索引名 `date`；`align` 为 "day" 时扩成每个自然日再按 `fill` 填充。"""

    def __init__(self, api, ids, start, end, align=None, fill=None):
        self.__dict__["_api"] = api
        DataFrame.__init__(self, data=[], columns=ids)
        self.index.name = "date"
        self.__dict__["_task"] = api.create_task(self._run(ids, start, end, align, fill), _caller_api=True)

    async def _run(self, ids, start, end, align, fill):
        api = self.__dict__["_api"]
        rid = api._core.begin_edb(ids, int(start.strftime("%Y%m%d")), int(end.strftime("%Y%m%d")))
        await api._request(rid)
        dates, rows = api._core.take_edb(rid)
        df = DataFrame(rows, index=Index(dates, name=self.index.name), columns=ids)
        if align == "day":
            all_dates = [(start + datetime.timedelta(days=i)).strftime("%Y-%m-%d")
                         for i in range((end - start).days + 1)]
            df = df.reindex(Index(all_dates, name=df.index.name))
            if fill == "ffill":
                df = df.infer_objects().ffill()
            elif fill == "bfill":
                df = df.infer_objects().bfill()
        self._update_inplace(df)
        api._clear_rounds += 1  # 照原版：读完结果后发出清除数据的一包，它是单独的一轮
        return self

    def __await__(self):
        return self.__dict__["_task"].__await__()
