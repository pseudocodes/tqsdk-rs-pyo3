# tqsdk-rs-pyo3

Rust 内核的天勤量化（TqSdk）Python SDK。分发名为 `tqsdk-rs`，导入名为 `tqsdk_rs`；内核是 crates.io 上的 [tqsdk-rs](https://crates.io/crates/tqsdk-rs)。

接口与行为对标 [tqsdk-python](https://github.com/shinnytech/tqsdk-python) 3.10.4。已有策略把 `from tqsdk import ...` 改成 `from tqsdk_rs import ...` 就能运行。它可以和原版 `tqsdk` 装在同一个环境里。

![国内期货价量仓看板，展示各板块涨跌、合约分时走势和持仓变化](https://raw.githubusercontent.com/pseudocodes/tqsdk-rs-pyo3/main/docs/images/dashboard.png)

*应用示例 · 国内期货价量仓看板*

## 安装

从 [PyPI](https://pypi.org/project/tqsdk-rs/) 安装 `tqsdk-rs`。Linux x86_64（glibc 2.28 及以上）和 macOS arm64 支持 CPython 3.10～3.13，Windows x64 支持 CPython 3.12。Intel Mac 用户请使用 CPython 3.12 [从源码构建](#从源码构建)。

```sh
python -m pip install tqsdk-rs
```

安装后，用 `tqsdk_rs` 导入并检查绑定模式。输出 `pointer` 或 `copy` 表示加载成功。

```sh
python -c "import tqsdk_rs; print(tqsdk_rs.binding_mode())"
```

如需试用开发版，请从 [TestPyPI 的版本列表](https://test.pypi.org/project/tqsdk-rs/#history) 选择带有 `.dev` 后缀的版本，下载与平台和 CPython 版本匹配的 wheel，再用 `python -m pip install <wheel 文件路径>` 安装。

## 特色

- **接口与原版一致。** `TqApi`、`TqSim`、`TqBacktest`、`TqAuth`、`TqAccount`、`TqKq`、`TqMultiAccount`、`TqNotify`、`ta`、`tafunc`、`DataDownloader`，以及目标持仓与追单任务，参数、返回值、打印和异常文案都照 3.10.4。
- **业务逻辑在 Rust 内核里。** 协议解码与数据合并、行情和 K 线/Tick 序列、交易对象、本地风控、模拟账户、回测撮合，以及目标持仓与追单任务的状态机都在 Rust 中实现。Python 一侧主要是门面、事件循环调度和 `ta`、`tafunc`。
- **DataFrame 直接指向内核数据。** `get_kline_serial`、`get_tick_serial` 返回的 DataFrame，其数值列直接指向内核里的列存储。每轮更新在原处写入，不复制整个窗口。
- **按已验证的环境选择绑定。** 直接指向内核数据的方式（指针绑定）依赖 NumPy 和 pandas 的内部布局，只在发行前测试通过的版本组合上启用。其他相近版本自动改用复制绑定；完全不支持的环境在导入时报错，并列出可用的组合。
- **严格的协议校验。** 格式有误的报文整包拒绝，不会只并入一部分。
- **精确整数列。** 为了兼容原版，`get_kline_serial` 的列是 float64。需要精确整数时，可以用 `tqsdk_rs.ext.get_kline_serial_exact` 和 `get_tick_serial_exact`，这两个函数只在指针绑定下可用。

## 示例

tqsdk-python 的教程回测，改从 `tqsdk_rs` 导入：

```python
import os
from datetime import date

from tqsdk_rs import BacktestFinished, TargetPosTask, TqApi, TqAuth, TqBacktest

api = TqApi(backtest=TqBacktest(start_dt=date(2018, 5, 1), end_dt=date(2018, 10, 1)),
            auth=TqAuth(os.environ["TQ_AUTH_USER"], os.environ["TQ_AUTH_PASS"]))
klines = api.get_kline_serial("DCE.m1901", 5 * 60, data_length=15)
target_pos = TargetPosTask(api, "DCE.m1901")
try:
    while True:
        api.wait_update()
        if api.is_changing(klines):
            ma = sum(klines.close.iloc[-15:]) / 15
            if klines.close.iloc[-1] > ma:
                target_pos.set_target_volume(5)   # 最新价高于 MA15：多头 5 手
            elif klines.close.iloc[-1] < ma:
                target_pos.set_target_volume(0)   # 低于 MA15：空仓
except BacktestFinished:
    api.close()
```

运行时需要[天勤量化账户](https://account.shinnytech.com/)，回测还需要账户有回测权限。

## 支持的环境

| 平台                 | CPython    | NumPy                       | pandas       |
| -------------------- | ---------- | --------------------------- | ------------ |
| macOS arm64          | 3.10～3.13 | 1.26.4、2.2.6、2.4.6、2.5.5 | 2.2.3、2.3.3 |
| macOS x86_64（Intel）| 3.12       | 1.26.4、2.2.6、2.4.6、2.5.5 | 2.2.3、2.3.3 |
| Linux x86_64         | 3.10～3.13 | 1.26.4、2.2.6、2.4.6、2.5.5 | 2.2.3、2.3.3 |
| Windows x64          | 3.12       | 2.2.6                       | 2.2.3        |

- macOS arm64 和 Linux 各 24 个组合，macOS x86_64 8 个组合，每个组合在两种绑定下都通过了全部测试。NumPy 自身不提供 wheel 的组合除外：NumPy 1.26 不支持 CPython 3.13，2.4 起不再支持 3.10，2.5 起不再支持 3.11。逐行清单见[兼容表](https://github.com/pseudocodes/tqsdk-rs-pyo3/blob/main/python/tqsdk_rs/_support.json)。
- 不支持 pandas 3、CPython 3.14 和 free-threaded 构建；macOS x86_64 只支持 CPython 3.12，且不提供预编译的 wheel，需要按下文从源码构建（maturin 加 `--target x86_64-apple-darwin`）。
- 导入时自动选择绑定：
  1. 环境与兼容表中某一行完全相同时，用指针绑定；
  2. CPython 小版本和平台相同，NumPy 与 pandas 的"主.次"版本也相同时，改用复制绑定；
  3. 两者都不满足时，导入报错。

  `tqsdk_rs.binding_mode()` 返回当前用的绑定（`"pointer"` 或 `"copy"`）。设置环境变量 `TQSDK_RS_BINDING=copy` 可以强制使用复制绑定。

## 与 tqsdk-python 的主要不同

- 内置的数值列只读。
- 指针绑定下，事先保存的列（例如 `close = df["close"]`）不跟随窗口滚动；一直持有这样的列，长期运行后 `wait_update` 会报资源超限。需要保存列时请用 `df["close"].copy()`。
- 不支持 `TqApi.copy`、证券账户、专用柜台、调度算法、情景试算与复盘、网页界面，调用时抛出 `NotImplementedError`。回测只支持一个 `TqSim` 账户。
- `api.close()` 之后再调用 `insert_order` 会抛出 `RuntimeError`；原版返回一个没有发出的委托。

## 从源码构建

需要 Rust 和 CPython。Rust 内核的版本固定在 Cargo.lock 里。以下命令在 CPython 3.12 虚拟环境和仓库根目录运行：

```sh
python -m pip install "maturin>=1.10,<2"
maturin build --release --locked --interpreter python --out dist
python -m pip install --no-index --find-links dist --no-deps tqsdk-rs
python -m pip install "numpy==2.2.6" "pandas==2.2.3" scipy
python -I -c "import tqsdk_rs; print(tqsdk_rs.binding_mode())"
```

## 相关项目

- [tqsdk-rs](https://github.com/pseudocodes/tqsdk-rs)：Rust 内核，也可以直接在 Rust 程序里使用。
- [tqsdk-python](https://github.com/shinnytech/tqsdk-python)：天勤量化官方的 Python SDK。

## 许可证

本项目以 [Apache License 2.0](https://github.com/pseudocodes/tqsdk-rs-pyo3/blob/main/LICENSE) 发布。`ta.py`、`tafunc.py` 及它们用到的日期函数来自 tqsdk-python，内置的下市合约表转换自 tqsdk-python 随包分发的数据；它们的版权归信易科技（Shinnytech）所有，同样以 Apache License 2.0 分发，归属说明见 `python/tqsdk_rs/` 下的 `NOTICE-tqsdk` 和 `NOTICE.expired_instruments`。

## 免责声明

本项目仅供学习和研究使用，不提供任何明示或暗示的担保，作者和贡献者不对使用本项目造成的任何直接或间接损失承担责任。

期货、期权等衍生品交易风险很高，可能损失全部本金。用本项目进行交易或投资的一切风险由使用者自行承担。实盘交易前，请先在模拟账户或回测中充分验证策略。

使用本项目访问天勤量化的服务，即视为同意[天勤量化的免责条款](https://www.shinnytech.com/blog/disclaimer/)。
