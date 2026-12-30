"""活 DataFrame 的组装、核对与修复。由 `_core` 在绑定阶段调用，不执行用户代码。

使用的 pandas 内部接口包括：BlockPlacement、make_block、BlockManager、DataFrame._from_mgr、
DataFrame._mgr、DataFrame._item_cache；它们只在 已验证的版本上使用。
"""

from weakref import ref as _weakref

import numpy as np
import pandas as pd
from pandas._libs.internals import BlockPlacement
from pandas.core.internals.api import make_block
from pandas.core.internals.managers import BlockManager

from tqsdk_rs.objs import TqDataFrame




class _UnconsolidatedManager(BlockManager):
    """不合并同类型块的块管理器。合并会把各列复制进一个新的二维数组，内置列就不再由登记的 ndarray 支撑。"""

    def __init__(self, *args, **kwargs):
        BlockManager.__init__(self, *args, **kwargs)
        self._is_consolidated = False
        self._known_consolidated = False

    def _consolidate_inplace(self):
        pass


def _numeric_frame(names, arrays, width, cls=pd.DataFrame):
    # 每列一个块：块的 values 就是登记的 (1, width) ndarray。
    blocks = [make_block(a, placement=BlockPlacement(slice(i, i + 1)), ndim=2) for i, a in enumerate(arrays)]
    mgr = _UnconsolidatedManager(blocks, [pd.Index(names), pd.RangeIndex(0, width)])
    return cls._from_mgr(mgr, axes=mgr.axes)


def assemble(names, arrays, constants, width):
    """数值列之后是与 Python `_init_serial` 相同的常量列（单合约 symbol、duration；多合约
    symbol、symbol1……、duration）。数值列的块管理器直接交给 TqDataFrame（`_from_mgr`，不复制、不另建块；经
    `DataFrame.__init__` 的浅复制会多出一份块，使引用计数与基线不符），之后再加常量列。
    `_api`、`_task` 由 TqApi 随后填入。"""
    df = _numeric_frame(names, arrays, width, TqDataFrame)
    df.__dict__["_api"] = None
    df.__dict__["_task"] = None
    for name, value in constants:
        df[name] = value
    return df


def verify(df, names, arrays, addresses):
    """核对 pandas 布局：块的 values 就是登记的 ndarray；从 DataFrame 取列得到的数组首地址等于预期地址。"""
    mgr = df._mgr
    for i, (name, array, address) in enumerate(zip(names, arrays, addresses)):
        if mgr.blocks[mgr.blknos[i]].values is not array:
            raise Exception(f"列 {name} 的布局核对失败：块管理器中该列的块不是登记的 ndarray")
        if df[name].to_numpy().ctypes.data != address:
            raise Exception(f"列 {name} 的布局核对失败：从 DataFrame 取到的数组首地址不是预期地址")


def clear_cache(df):
    """缓存的列对象持有旧窗口位置的视图。"""
    df._item_cache.clear()


def intact(df, names, arrays, builtin, width):
    """只检查布局，保持独立调用时的列缓存。"""
    return _layout_check(arrays, builtin, width, clear=False)(df)


def _layout_check(arrays, builtin, width, clear=True):
    """保存登记列的弱引用，每轮仍按当前管理器核对列名、位置和数组身份。"""
    columns = tuple(builtin)
    n = len(columns)
    names = frozenset(columns)
    refs = tuple(map(_weakref, arrays))

    def intact(df):
        index = df.index
        if type(index) is not pd.RangeIndex or (index.start, index.stop, index.step) != (0, width, 1):
            return False
        current = tuple(df.columns)
        if current[:n] != columns or (len(current) > n and not names.isdisjoint(current[n:])):
            return False
        mgr = df._mgr
        blocks, numbers, offsets = mgr.blocks, mgr.blknos, mgr.blklocs
        for i, get in enumerate(refs):
            if blocks[numbers[i]].values is not get() or offsets[i] != 0:
                return False
        if clear:
            df._item_cache.clear()
        return True

    return intact


def repair(df, names, arrays, constants, width):
    """用登记的 ndarray、常量列和当前的用户列重建块管理器，换入同一个 DataFrame。
    用户对内置列整列赋的值被丢弃。用户列的长度不等于窗口长度时无法重建，抛出异常。"""
    builtin = set(names) | {name for name, _ in constants}
    user = [(c, df[c].array) for c in df.columns if c not in builtin]
    rebuilt = assemble(names, arrays, constants, width)
    for column, values in user:
        if len(values) != width:
            raise Exception(f"活 DataFrame 无法修复：用户列 {column} 的长度 {len(values)} 不等于序列长度 {width}")
        rebuilt[column] = values
    df._mgr = rebuilt._mgr
    df._item_cache.clear()


def _fill_value(dtype):
    # 顺序同 Python 3.10.4 `_update_serial_single`：timedelta64 也是 np.integer 的子类型，先判断。
    if np.issubdtype(dtype, np.timedelta64):
        return np.timedelta64("nat")
    if np.issubdtype(dtype, np.integer):
        return 0
    if np.issubdtype(dtype, np.floating):
        return np.nan
    if np.issubdtype(dtype, np.object_):
        return None
    if np.issubdtype(dtype, np.bool_):
        return False
    if np.issubdtype(dtype, np.datetime64):
        return np.datetime64("nat")
    return np.nan
