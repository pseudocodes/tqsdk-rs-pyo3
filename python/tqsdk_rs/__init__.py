"""tqsdk_rs：Rust 内核的天勤 SDK。
导入时按随包分发的准入表 `_support.json` 选择绑定路径：活 DataFrame 的指针绑定
改写 ndarray 的 data 指针，依赖 NumPy、pandas 的内部布局，只在准入测试通过的组合上使用。
"""
import json as _json
import platform as _platform
import sys as _sys
import sysconfig as _sysconfig
from pathlib import Path as _Path


def _select_binding():
    """按准入表选择绑定路径：CPython 小版本、平台、NumPy 与 pandas 的完整版本都与指针绑定已验证的
    一行相同时用指针绑定（`TQSDK_RS_BINDING=copy` 时改用复制绑定）；否则 CPython 小版本与平台相同、
    NumPy 与 pandas 的"主.次"版本与复制绑定已验证的一行相同时用复制绑定；都不满足时抛出 ImportError，列出
    受支持的组合（没有绕过的途径）。"""
    import os
    import numpy
    import pandas
    if _sysconfig.get_config_var("Py_GIL_DISABLED"):
        raise ImportError("tqsdk_rs 不支持 free-threaded 构建的 CPython")
    rows = _json.loads((_Path(__file__).with_name("_support.json")).read_text(encoding="utf-8"))["rows"]
    here = {"platform": f"{_sys.platform}-{_platform.machine()}", "python": "%d.%d" % _sys.version_info[:2],
            "numpy": numpy.__version__, "pandas": pandas.__version__}
    cpython = _platform.python_implementation() == "CPython"
    minor = lambda version: version.split(".")[:2]  # noqa: E731
    pointer = cpython and any(r["pointer"] and all(r[k] == v for k, v in here.items()) for r in rows)
    copy = cpython and any(r["copy"] and r["platform"] == here["platform"] and r["python"] == here["python"]
                           and minor(r["numpy"]) == minor(here["numpy"]) and minor(r["pandas"]) == minor(here["pandas"])
                           for r in rows)
    if pointer:
        return "copy" if os.environ.get("TQSDK_RS_BINDING") == "copy" else "pointer"
    if copy:
        return "copy"
    def describe(r):
        paths = "、".join(p for p, ok in (("指针绑定", r["pointer"]), ("复制绑定", r["copy"])) if ok)
        return f"{r['platform']} CPython {r['python']}、NumPy {r['numpy']}、pandas {r['pandas']}（{paths}）"
    supported = "；".join(describe(r) for r in rows) or "无"
    found = (f"{here['platform']} {_platform.python_implementation()} {_platform.python_version()}、"
             f"NumPy {here['numpy']}、pandas {here['pandas']}")
    raise ImportError(f"tqsdk_rs 只支持准入表里的组合：{supported}。当前环境是 {found}")


_BINDING = _select_binding()

from tqsdk_rs import _core  # noqa: E402

_core._set_binding(_BINDING)  # 复制绑定时做导入自检，不通过时抛出 ImportError


def binding_mode():
    """当前使用的绑定路径："pointer" 或 "copy"。"""
    return _BINDING

from tqsdk_rs.api import TqApi, set_client_info_provider  # noqa: E402
from tqsdk_rs.backtest import TqBacktest  # noqa: E402
from tqsdk_rs.auth import TqAuth  # noqa: E402
from tqsdk_rs.channel import TqChan  # noqa: E402
# 照原版 `tqsdk/api.py` 的模块级语句：导入时输出免责条款提示。
print("在使用天勤量化之前，默认您已经知晓并同意以下免责条款，如果不同意请立即停止使用：https://www.shinnytech.com/blog/disclaimer/",
      file=_sys.stderr)
from tqsdk_rs.exceptions import BacktestFinished, TqBacktestPermissionError, TqRiskRuleError, TqTimeoutError  # noqa: E402
from tqsdk_rs.lib import InsertOrderTask, InsertOrderUntilAllTradedTask, TargetPosTask, TqNotify  # noqa: E402
from tqsdk_rs.objs import TqDataFrame  # noqa: E402
from tqsdk_rs.sim import TqSim  # noqa: E402
from tqsdk_rs.tradeable import TqAccount, TqKq, TqMultiAccount  # noqa: E402

__all__ = ["BacktestFinished", "InsertOrderTask", "InsertOrderUntilAllTradedTask", "TargetPosTask", "TqAccount", "TqApi",
           "TqBacktest", "TqAuth", "TqChan", "TqDataFrame", "TqKq", "TqMultiAccount", "TqNotify",
           "TqBacktestPermissionError", "TqRiskRuleError", "TqSim", "TqTimeoutError", "set_client_info_provider"]

# Python 3.10.4 导出、本版本不支持的账户类。
_UNSUPPORTED_ACCOUNTS = {"TqKqStock", "TqSimStock", "TqZq", "TqCtp", "TqRohon", "TqJees", "TqYida", "TqO32",
                         "O32Account", "TqIS", "ISAccount", "TqXuntou", "TqTradingUnit"}


def __getattr__(name):
    if name in _UNSUPPORTED_ACCOUNTS:
        raise AttributeError(f"本版本不支持 {name}")
    raise AttributeError(f"module 'tqsdk_rs' has no attribute {name!r}")
