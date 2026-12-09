"""数据下载器。

构造参数、检查与文案、CSV 的表头和每一格的格式、复权、多合约对齐照 Python 3.10.4 `tqsdk/tools/downloader.py`；数据
来自核心的历史请求（单合约请求单个序列，多合约使用对齐请求），不使用磁盘缓存。
"""
import asyncio
import csv
import datetime
from encodings.utf_8 import StreamWriter

import pandas

from tqsdk_rs._datetime import _cst_tz

PRICE_KEYS = ["open", "high", "low", "close", "last_price", "highest", "lowest"] + \
    [f"bid_price{i}" for i in range(1, 6)] + [f"ask_price{i}" for i in range(1, 6)]


class DataDownloader:
    """历史数据下载器：作为 api 的任务运行，由 `wait_update` 推进。"""

    def __init__(self, api, symbol_list, dur_sec, start_dt, end_dt, csv_file_name, write_mode="w", adj_type=None):
        from tqsdk_rs.api import _user_range_nano
        self._api = api
        if not api._core.has_feature("tq_dl"):
            raise Exception("您的账户不支持下载历史数据功能，需要购买后才能使用。升级网址：https://www.shinnytech.com/tqsdk-buy/")
        self._start_dt_nano, self._end_dt_nano = _user_range_nano(start_dt, end_dt)
        self._current_dt_nano = self._start_dt_nano
        self._symbol_list = symbol_list if isinstance(symbol_list, list) else [symbol_list]
        self._dur_nano = dur_sec * 1000000000
        if self._dur_nano == 0 and len(self._symbol_list) != 1:
            raise Exception("Tick序列不支持多合约")
        if adj_type not in [None, "F", "B", "FORWARD", "BACK"]:
            raise Exception("adj_type 参数只支持 None (不复权) ｜ 'F' (前复权) ｜ 'B' (后复权)")
        self._adj_type = adj_type[0] if adj_type else adj_type
        if not isinstance(csv_file_name, (str, asyncio.StreamWriter)):
            raise Exception("csv_file_name 参数只支持 str ｜ StreamWriter 类型")
        self._csv_file_name = csv_file_name
        if write_mode not in ["w", "a"]:
            raise Exception("write_mode 参数只支持 'w' ｜ 'a'")
        self._write_mode = write_mode
        self._csv_header = self._get_headers()
        self._dividend_cache = {}
        self._data_series = None
        self._task = api.create_task(self._run())

    def is_finished(self):
        return self._task.done()

    def get_progress(self):
        if self._task.done():
            return 100.0
        return (self._current_dt_nano - self._start_dt_nano) / (self._end_dt_nano - self._start_dt_nano) * 100

    def _get_data_series(self):
        if not self._task.done():
            return None
        if not isinstance(self._csv_file_name, str):
            raise Exception("DataDownloader._get_data_series 接口仅支持 csv_file_name 參數为 str 时使用")
        if self._data_series is None:
            self._data_series = pandas.read_csv(self._csv_file_name)
        return self._data_series

    async def _dividend_factor(self, quote, timestamp):
        """除权日落在（第一行时间, 结束时间] 的因子，末尾补一行因子 1，再按前复权或后复权累乘。"""
        symbol = quote.instrument_id
        if symbol in self._dividend_cache:
            return
        rid = self._api._core.begin_factors(symbol, timestamp, self._end_dt_nano)
        await self._api._request(rid)
        rows = self._api._core.take_factors(rid) + [(self._end_dt_nano + 1, 1.0)]
        df = pandas.DataFrame(rows, columns=["datetime", "factor"])
        if self._adj_type == "F":
            df["factor"] = df["factor"].iloc[::-1].cumprod().iloc[::-1]
        elif self._adj_type == "B":
            df["factor"] = 1.0 / df["factor"].cumprod()
            shifted = df["factor"].shift(1)
            shifted.iloc[0] = 1.0
            df["factor"] = shifted
        self._dividend_cache[symbol] = {"df": df, "last_dt": 0, "factor": float("nan")}

    async def _run(self):
        api = self._api
        self._quote_list = await api.get_quote_list(self._symbol_list)
        index_dt = self._csv_header.index("datetime_nano")
        if self._dur_nano != 0:
            cols = ["open", "high", "low", "close"]
        else:
            cols = ["last_price", "highest", "lowest"] + [f"{x}{i}" for x in ["bid_price", "ask_price"]
                                                          for i in range(1, 6)]
        if isinstance(self._csv_file_name, asyncio.StreamWriter):
            writer = StreamWriter(self._csv_file_name)
        else:
            writer = open(self._csv_file_name, self._write_mode, newline="")
        try:
            csv_writer = csv.writer(writer, dialect="excel")
            if self._write_mode == "w":
                csv_writer.writerow(self._csv_header)
            async for item in self._download_data():
                for quote in self._quote_list:
                    if not (self._adj_type and quote.ins_class in ["STOCK", "FUND"]):
                        continue
                    await self._dividend_factor(quote, item[index_dt])
                    cache = self._dividend_cache[quote.instrument_id]
                    if cache["last_dt"] <= item[index_dt]:
                        df = cache["df"][cache["df"]["datetime"].gt(item[index_dt])]
                        cache.update(df=df, last_dt=df["datetime"].iloc[0], factor=df["factor"].iloc[0])
                    if cache["factor"] != 1:
                        item = item.copy()
                        for c in cols:
                            index = self._csv_header.index(f"{quote.instrument_id}.{c}")
                            if isinstance(item[index], float):
                                item[index] = item[index] * cache["factor"]
                csv_writer.writerow(item)
                if isinstance(self._csv_file_name, asyncio.StreamWriter):
                    await self._csv_file_name.drain()
        finally:
            if isinstance(self._csv_file_name, asyncio.StreamWriter):
                self._csv_file_name.write_eof()
            else:
                writer.close()

    async def _download_data(self):
        """按主合约的行逐行给出 CSV 的一行；结束时间那一行包含在内。"""
        core = self._api._core
        cols = self._get_data_cols()
        decs = [q.price_decs for q in self._quote_list]
        rid = core.begin_download(self._symbol_list, self._dur_nano, self._start_dt_nano, self._end_dt_nano + 1)
        await self._api._request(rid)
        legs = len(self._symbol_list) - 1
        while True:
            rows = core.take_download(rid, self._dur_nano == 0, legs, cols)
            if rows is None:
                return
            for dt, values in rows:
                row = [self._nano_to_str(dt), dt]
                for i, v in enumerate(values):
                    row.extend(["#N/A"] * len(cols) if v is None else
                               [round(x, decs[i]) if c in PRICE_KEYS else x for c, x in zip(cols, v)])
                yield row
                self._current_dt_nano = dt

    def _get_headers(self):
        cols = self._get_data_cols()
        return ["datetime", "datetime_nano"] + [f"{s}.{c}" for s in self._symbol_list for c in cols]

    def _get_data_cols(self):
        if self._dur_nano != 0:
            return ["open", "high", "low", "close", "volume", "open_oi", "close_oi"]
        cols = ["last_price", "highest", "lowest", "average", "volume", "amount", "open_interest"]
        levels = 5 if any(s.split(".")[0] in {"SHFE", "INE", "SSE", "SZSE"} for s in self._symbol_list) else 1
        for i in range(levels):
            cols.extend(f"{x}{i + 1}" for x in ["bid_price", "bid_volume", "ask_price", "ask_volume"])
        return cols

    @staticmethod
    def _nano_to_str(nano):
        dt = datetime.datetime.fromtimestamp(nano // 1000000000, tz=_cst_tz)
        return "%d-%02d-%02d %02d:%02d:%02d.%09d" % (dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second,
                                                     int(nano) % 1000000000)
