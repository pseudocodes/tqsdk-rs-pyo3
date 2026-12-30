"""扩展入口：精确整数出口；本地快照的生成与固定委托回放。

精确整数出口：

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


def prepare_case(path, series, symbols, holidays, continuous, *, bindings=None):
    """生成本地快照目录，供 `TqBacktest(..., source=path)` 与 `replay_orders` 使用。

    series：{(合约, 周期秒): DataFrame 或 Parquet 路径}，周期 0 为 Tick。DataFrame 要有 `id` 与 `datetime`（整数纳秒），
    其余列按核心的序列模式取（模式以外的列忽略）；`id` 必须连续；null 与 NaN 记为缺失。
    symbols：{合约: multi_symbol_info 的一项}；holidays：["YYYY-MM-DD", ...]；continuous：主连表（线上应答体的形状）。
    bindings：{(合约列表, 周期秒): DataFrame}，列为 `main_id` 与各副合约代码（副合约的行号，缺失为没有对应行）。
    `path` 不能已存在。先写进同目录下的临时目录，校验通过后改名为 `path`；失败时不留下目录。返回 `path`。"""
    import hashlib
    import json
    import os
    import shutil
    import tempfile
    import numpy as np
    import pandas as pd
    from tqsdk_rs import _core

    path = os.fspath(path)
    if os.path.exists(path):
        raise Exception(f"快照目录 {path} 已存在")
    tmp = tempfile.mkdtemp(prefix=".tqsdk_rs-case-", dir=os.path.dirname(os.path.abspath(path)))
    digests = {}

    def write(rel, data):
        full = os.path.join(tmp, rel)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "wb") as f:
            f.write(data)
        digests[rel] = hashlib.sha256(data).hexdigest()
        return {"sha256": digests[rel]}

    def column(rel, values, integer, what):
        values = pd.Series(values)
        missing = values.isna().to_numpy()
        if integer and pd.api.types.is_integer_dtype(values.dtype):
            data = values.fillna(0).to_numpy(dtype="<i8")  # 整数列原样写，不经过浮点（纳秒时间超过 2**53）
        elif integer:
            raw = values.to_numpy(dtype=float)
            bad = ~missing & (raw != np.round(raw))
            if bad.any():
                raise Exception(f"{what} 第 {int(np.argmax(bad))} 行不是整数：{raw[np.argmax(bad)]}")
            data = np.where(missing, 0, raw).astype("<i8")
        else:
            data = np.where(missing, 0.0, values.to_numpy(dtype=float)).astype("<f8")
        entry = write(f"{rel}.{'i64' if integer else 'f64'}", data.tobytes())
        if missing.any():
            entry["valid"] = write(f"{rel}.valid", (~missing).astype("u1").tobytes())
            entry["missing"] = int(missing.sum())
        return entry

    try:
        manifest_series = []
        for n, ((symbol, seconds), source) in enumerate(series.items()):
            df = _frame(source)
            duration = int(seconds) * 1_000_000_000
            what = f"{symbol} 周期 {seconds} 秒"
            ids = df["id"].to_numpy(dtype=np.int64)
            gaps = np.flatnonzero(np.diff(ids) != 1)
            if len(gaps):
                raise Exception(f"{what} 的 id 不连续：第 {int(gaps[0]) + 1} 行是 {ids[gaps[0] + 1]}，前一行是 {ids[gaps[0]]}")
            sub = f"series/{n}"
            columns = {}
            for name, kind in _core.case_columns(duration):
                if name in df.columns:
                    columns[name] = column(f"{sub}/{name}", df[name], kind == "i64", f"{what} 的 {name}")
            manifest_series.append({"symbol": symbol, "duration_ns": duration, "dir": sub,
                                    "first_id": int(ids[0]) if len(ids) else 0, "rows": len(ids), "columns": columns})
        manifest_bindings = []
        for n, ((ins_list, seconds), df) in enumerate((bindings or {}).items()):
            sub = f"bindings/{n}"
            write(f"{sub}/main_id.i64", np.asarray(df["main_id"], dtype="<i8").tobytes())
            legs = []
            for k, leg in enumerate(ins_list.split(",")[1:]):
                entry = column(f"{sub}/{k}", df[leg], True, f"{ins_list} 的 {leg}")
                legs.append({"symbol": leg, **({"valid": entry["valid"]} if "valid" in entry else {})})
            manifest_bindings.append({"ins_list": ins_list, "duration_ns": int(seconds) * 1_000_000_000, "dir": sub,
                                      "rows": len(df), "legs": legs})
        files = {name: write(f"{name}.json", json.dumps(value, ensure_ascii=False).encode())
                 for name, value in (("symbols", symbols), ("holidays", holidays), ("continuous", continuous))}
        listing = "".join(f"{rel} {digest}\n" for rel, digest in sorted(digests.items()))
        manifest = {"format": 1, "input_id": hashlib.sha256(listing.encode()).hexdigest(),
                    "series": manifest_series, "bindings": manifest_bindings, **files}
        with open(os.path.join(tmp, "manifest.json"), "w", encoding="utf-8") as f:
            json.dump(manifest, f, ensure_ascii=False, indent=1)
        _core.check_case(tmp)
        os.rename(tmp, path)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    return path


_COMMAND_COLUMNS = (("direction", str), ("offset", str), ("volume", int), ("price_type", str), ("limit_price", float),
                    ("time_condition", str), ("volume_condition", str))


def replay_orders(source, commands, *, start_dt, end_dt, symbol, duration_seconds=60, data_length=2,
                  init_balance=10_000_000.0, account_id="TQSIM", preload=(), commission=None, margin=None):
    """固定委托回放：在本地快照 `source` 上，按 `commands` 在每根 K 线开盘时
    下单，主循环在 Rust 里运行（期间释放 GIL）。

    commands：DataFrame 或 {列名: 序列}，列为 bar_id、bar_ns、seq、kind（Insert 或 Cancel）、order_id、direction、
    offset、volume、price_type、limit_price、time_condition、volume_condition；枚举取线上协议的写法（`ANY` 是市价）；
    撤单行只用前 5 列。起止的写法与 `TqBacktest` 相同。commission、margin：{合约: 值}，按顺序设置。
    返回 {"commands", "orders", "fills", "daily_accounts", "daily_positions": DataFrame, "stat": dict 或 None,
    "diagnostics": dict}。"""
    import os
    import pandas as pd
    from tqsdk_rs import _core
    from tqsdk_rs.api import _user_range_nano

    start, end = _user_range_nano(start_dt, end_dt)
    df = pd.DataFrame(commands)
    n = len(df)
    # 纳秒和行号在进入 Rust 前保持 int64。独立连续列同时适用于切片和扩展类型列。
    columns = {name: df[name].astype("int64", copy=False).to_numpy(copy=True)
               for name in ("seq", "bar_id", "bar_ns")}
    columns.update(kind=df["kind"].astype(str).tolist(), order_id=df["order_id"].astype(str).tolist())
    for name, cast in _COMMAND_COLUMNS:
        if name not in df:
            columns[name] = [None] * n
            continue
        values = df[name].tolist()
        if cast is int and df[name].dtype.kind in "iu" and not df[name].hasnans:
            columns[name] = values
        elif cast is str and _core._replay_text_ready(values):
            columns[name] = values
        else:
            columns[name] = [None if v is None or (isinstance(v, float) and v != v) else cast(v) for v in values]
    raw = _core.replay_orders(os.fspath(source), start, end, symbol, int(duration_seconds), int(data_length),
                              float(init_balance), account_id, list(preload), list((commission or {}).items()),
                              list((margin or {}).items()), columns)
    log = raw["trade_log"]
    accounts = [{"trading_day": day, **d["account"]} for day, d in log.items()]
    positions = [{"trading_day": day, "symbol": s, **p} for day, d in log.items() for s, p in d["positions"].items()]
    return {"commands": pd.DataFrame(raw["commands"], copy=False), "orders": pd.DataFrame(raw["orders"], copy=False),
            "fills": pd.DataFrame(raw["fills"], copy=False), "daily_accounts": pd.DataFrame(accounts),
            "daily_positions": pd.DataFrame(positions), "stat": raw["stat"], "diagnostics": raw["diagnostics"]}

def _frame(source):
    import os
    import pandas as pd
    if isinstance(source, pd.DataFrame):
        return source
    try:
        return pd.read_parquet(os.fspath(source))
    except ImportError as e:
        raise ImportError("prepare_case 读取 Parquet 文件需要安装 pyarrow") from e
