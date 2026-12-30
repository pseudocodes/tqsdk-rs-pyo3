# tqsdk-rs-pyo3

Rust 内核的天勤量化（TqSdk）Python SDK。分发名为 `tqsdk-rs`，导入名为 `tqsdk_rs`；内核是 crates.io 上的 [tqsdk-rs](https://crates.io/crates/tqsdk-rs)。

接口与行为对标 [tqsdk-python](https://github.com/shinnytech/tqsdk-python) 3.10.6。已有策略把 `from tqsdk import ...` 改成 `from tqsdk_rs import ...` 就能运行。它可以和原版 `tqsdk` 装在同一个环境里。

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

- **接口与原版一致。** `TqApi`、`TqSim`、`TqBacktest`、`TqAuth`、`TqAccount`、`TqKq`、`TqMultiAccount`、`TqNotify`、`ta`、`tafunc`、`DataDownloader`，以及目标持仓与追单任务，参数、返回值、打印和异常文案都照 3.10.6，包括 3.10.5、3.10.6 新增的移仓指令 `is_swap_order` 和结算单查询 `get_settlement_info`。
- **业务逻辑在 Rust 内核里。** 协议解码与数据合并、行情和 K 线/Tick 序列、交易对象、本地风控、模拟账户、回测撮合，以及目标持仓与追单任务的状态机都在 Rust 中实现。Python 一侧主要是门面、事件循环调度和 `ta`、`tafunc`。
- **DataFrame 直接指向内核数据。** `get_kline_serial`、`get_tick_serial` 返回的 DataFrame，其数值列直接指向内核里的列存储。每轮更新在原处写入，不复制整个窗口。
- **按已验证的环境选择绑定。** 直接指向内核数据的方式（指针绑定）依赖 NumPy 和 pandas 的内部布局，只在发行前测试通过的版本组合上启用。其他相近版本自动改用复制绑定；完全不支持的环境在导入时报错，并列出可用的组合。
- **本地快照回测。** `TqBacktest(start_dt, end_dt, source=目录)` 用本地快照代替天勤的行情服务回测，不联网、不登录，策略代码不用改。固定指令的策略还可以用 `tqsdk_rs.ext.replay_orders` 整段回放。见[本地快照与固定委托回放](#本地快照与固定委托回放)。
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

## 回测性能

上面这个教程回测共 79,907 轮 `wait_update`、1,305 笔成交。用录下来的真实行情在本机按天勤的协议回放，不经过网络；测试机为 macOS arm64（Apple M1 Max），CPython 3.12.4、NumPy 1.26.4、pandas 2.2.3，指针绑定。时间从构造 `TqApi` 算到关闭，每个版本各自启动独立进程，表中是中位数。

|          | tqsdk-python 3.10.6 | tqsdk-rs 0.1.1 | tqsdk-rs 0.1.2 |
| -------- | ------------------: | -------------: | -------------: |
| 耗时     |              56.7 s |          9.4 s |          2.9 s |
| CPU 时间 |              42.2 s |          9.2 s |          2.9 s |
| 峰值内存 |             366 MiB |        351 MiB |        286 MiB |

原版测 3 次，tqsdk-rs 两版交替各测 5 次。三者的打印逐行相同，只是 tqsdk-rs 少了原版因数据回收重复打印的两处；两版 tqsdk-rs 的打印、成交和期末权益完全相同。0.1.2 的提速来自 Rust 内核的回测路径：提前请求下一页历史数据，日内分钟线按紧凑的数值行保存并按时刻成批接纳，模拟账户按字段更新账户、持仓和委托。

## 本地快照与固定委托回放

快照是一个目录，存放回测要用的 K 线或 Tick、合约信息、节假日表和主连表。用 `tqsdk_rs.ext.prepare_case` 生成一次，之后可以反复使用：

```python
from datetime import date
from tqsdk_rs import TqApi, TqBacktest, TqSim
from tqsdk_rs.ext import prepare_case

# klines：一分钟线的 DataFrame（或 Parquet 文件路径），要有连续的 id 和纳秒 datetime 列
# symbols：{合约: 合约信息}；holidays：["YYYY-MM-DD", ...]；continuous：主连表
prepare_case("cases/ag2612", {("SHFE.ag2612", 60): klines}, symbols, holidays, continuous)

api = TqApi(TqSim(), backtest=TqBacktest(date(2026, 9, 1), date(2026, 9, 30), source="cases/ag2612"))
```

- 快照模式下不需要 `TqAuth`，也不访问网络。回测请求的数据早于快照的第一根，或用到快照里没有的合约、周期时会报错，并写明缺什么。
- `tqsdk_rs.ext.replay_orders(source, commands, start_dt=..., end_dt=..., symbol=...)` 适合信号事先算好、不依赖账户回报的策略：`commands` 列出每根 K 线开盘时的委托和撤单，主循环在 Rust 里运行。撮合、手续费和结算与 `TqSim` 相同，返回委托、成交、逐日资金与持仓的 DataFrame 和统计报告。各参数的含义见函数的文档字符串。
- 这两项是本项目的扩展，原版没有。读 Parquet 需要另装 pyarrow。

## 支持的环境

| 平台                 | CPython    | NumPy                       | pandas       |
| -------------------- | ---------- | --------------------------- | ------------ |
| macOS arm64          | 3.10～3.13 | 1.26.4、2.2.6、2.4.6、2.5.5 | 2.2.3、2.3.3 |
| macOS x86_64（Intel）| 3.12       | 1.26.4、2.2.6、2.4.6、2.5.5 | 2.2.3、2.3.3 |
| Linux x86_64         | 3.10～3.13 | 1.26.4、2.2.6、2.4.6、2.5.5 | 2.2.3、2.3.3 |
| Windows x64          | 3.12       | 2.2.6                       | 2.2.3        |

- 兼容表中，macOS arm64 和 Linux 各 24 个组合、macOS x86_64 8 个组合在发行 0.1.0 前（2026-12-09～12-11）的准入测试中两种绑定都通过了全部测试。NumPy 自身不提供 wheel 的组合除外：NumPy 1.26 不支持 CPython 3.13，2.4 起不再支持 3.10，2.5 起不再支持 3.11。0.1.2 在 macOS arm64、CPython 3.12、NumPy 1.26.4、pandas 2.2.3 上两种绑定跑了全部测试，其余发布的 wheel 在 CI 上做了安装与导入检查。逐行清单见[兼容表](https://github.com/pseudocodes/tqsdk-rs-pyo3/blob/main/python/tqsdk_rs/_support.json)。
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
- 回测中，如果 KQ 指数合约的第一笔委托发出时，模拟账户还没有拿到主连及其标的的合约信息，原版会推进一根 K 线、按下一根的报价撮合，本项目在当根撮合。
- `TqAccount` 增加 `read_only=True`：交易通道只登录和接收推送，不确认结算、不下单。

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
