"""精确整数出口。

返回的活 DataFrame 与兼容入口的列名和顺序相同；`datetime`、`id`、成交量、各档盘口量是 int64，价格和持仓量是
float64。int64 列直接指向核心的列分配，所以只在指针绑定下提供；不支持多合约和复权。参数校验、等待与
`is_changing`、用户列、修复与失败重做的规则都与兼容入口相同。
"""
import tqsdk_rs


def _check(symbol):
    if tqsdk_rs.binding_mode() != "pointer":
        raise NotImplementedError("精确整数出口只在指针绑定下提供：它的 int64 列直接指向核心的列分配，"
                                  "当前环境用的是复制绑定")
    if isinstance(symbol, list):
        raise NotImplementedError("精确整数出口不支持多合约 K 线")


def get_kline_serial_exact(api, symbol, duration_seconds, data_length=200):
    _check(symbol)
    return api.get_kline_serial(symbol, duration_seconds, data_length, _exact=True)


def get_tick_serial_exact(api, symbol, data_length=200):
    _check(symbol)
    return api.get_tick_serial(symbol, data_length, _exact=True)
