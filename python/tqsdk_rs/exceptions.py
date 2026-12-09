"""异常类型，照 Python 3.10.4 `tqsdk.exceptions`。"""


class TqTimeoutError(Exception):
    """获取数据超时会抛出此例外。"""

    def __init__(self, message):
        super().__init__(message)
        self.message = message


class TqRiskRuleError(Exception):
    """风控触发的报错。"""

    def __init__(self, message):
        super().__init__(message)
        self.message = message


class TqBacktestPermissionError(Exception):
    """没有回测权限报错。照原版导出；3.10.4 里只在 `connect.TqConnect._run` 捕获，没有任何地方抛出，本实现同样不抛出。"""
    def __init__(self, message):
        super().__init__(message)
        self.message = message
class BacktestFinished(Exception):
    """回测结束会抛出此例外（照 Python 3.10.4 `tqsdk.exceptions.BacktestFinished`）。

    第一次构造时替换 `sys.excepthook`：脚本没有捕获这个异常而退出时关闭 api、不打印调用栈，其他异常仍交给原来的
    钩子。"""
    _orig_excepthook = None

    def __init__(self, api):
        message = "回测结束"
        super().__init__(message)
        if BacktestFinished._orig_excepthook is None:
            import sys
            BacktestFinished._orig_excepthook = sys.excepthook

            def _except_catcher(type, value, traceback):
                if type is BacktestFinished:
                    if not api._loop.is_closed():
                        api.close()
                    sys.exit()
                BacktestFinished._orig_excepthook(type, value, traceback)
            sys.excepthook = _except_catcher
