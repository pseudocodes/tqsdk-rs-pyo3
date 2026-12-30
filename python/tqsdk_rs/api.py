"""TqApi。参数表与 Python 3.10.4 相同，另加私有参数 `_fixture`（离线回放）
和只供测试的 `_core_options`。"""

import asyncio
import datetime
import functools
import json
import logging
import os
import random
import re
import sys
import time
import uuid

import pandas as pd

from tqsdk_rs import _core, calendar
from tqsdk_rs.auth import TqAuth
from tqsdk_rs.channel import TqChan
from tqsdk_rs.backtest import TqBacktest
from tqsdk_rs.exceptions import BacktestFinished, TqRiskRuleError, TqTimeoutError
from tqsdk_rs.objs import Collection, Notice, QueryView, QuoteList, _Detached, _Entity, _Group, wrap
from tqsdk_rs.objs_not_entity import (SymbolLevelList, SymbolList, TqEdbIndexDataFrame, TqMdSettlementDataFrame,
                                    TqOptionGreeksDataFrame, TqSymbolDataFrame, TqSymbolRankingDataFrame)
from tqsdk_rs.risk_rule import TqRiskRule
from tqsdk_rs.scheduler import Scheduler
from tqsdk_rs.sim import TqSim
from tqsdk_rs.tradeable import TqAccount, TqKq, TqMultiAccount

_UNSUPPORTED = "本版本不支持"
_SELECT = "多账户模式下, 需要指定账户实例 account"
# 穿透式监管信息的提供者，`set_client_info_provider` 设置；返回 (client_app_id, client_system_info)。
_client_info_provider = None
# 通知表的上限，等于核心 Notify 近期窗口的默认条数。
_NOTIFY_LIMIT = 256
# 内部任务的通知范围：每一轮业务更新都投递。合约不存在、没有权限这类结果不产生对象变化。
_EVERY_ROUND = object()
_KLINE_COLUMNS = ("datetime", "id", "open", "high", "low", "close", "volume", "open_oi", "close_oi",
                  "symbol", "duration")
_CST = datetime.timezone(datetime.timedelta(hours=8))
# 交易日的计算照 Python 3.10.4 `datetime._get_trading_day_from_timestamp`、`_get_trading_day_end_time`。
_DAY_NS = 86400_000_000_000
_EIGHTEEN_NS = 64800_000_000_000
_EPOCH_1990_NS = 631123200_000_000_000  # 1990-01-01 00:00 北京时间，星期一
# 原版 `constants.FUTURE_EXCHANGES`。
_FUTURE_EXCHANGES = ["CFFEX", "SHFE", "DCE", "CZCE", "INE", "GFEX"]
# 原版 `query_all_level_finance_options` 接受的标的；前三个是股指期权的标的。
_FINANCE_UNDERLYINGS = ["SSE.000300", "SSE.510050", "SSE.510300", "SZSE.159919", "SZSE.159915", "SZSE.159922",
                        "SSE.510500", "SSE.000016", "SSE.000852", "SSE.588000", "SSE.588080", "SZSE.159901"]
_INDEX_OPTION_UNDERLYINGS = ["SSE.000300", "SSE.000852", "SSE.000016"]


def set_client_info_provider(provider):
    """登录前调用 `provider()` 取得期货公司账户登录包的 client_app_id 与 client_system_info。"""
    if provider is not None and not callable(provider):
        raise TypeError("客户端信息提供者必须可调用")
    global _client_info_provider
    _client_info_provider = provider


def _collector(account):
    """未配置应用身份时不自动填充。显式提供者优先。"""
    if account._client_info_provider is not None:
        return account._client_info_provider
    if _client_info_provider is not None:
        return _client_info_provider
    app_id = os.getenv("TQSDK3_CTP_APP_ID")
    if not app_id:
        return None
    try:
        from tqsdk_ctpse import get_system_info
    except ImportError:
        raise RuntimeError("已设置 TQSDK3_CTP_APP_ID，但未安装当前平台的 tqsdk_ctpse") from None
    return lambda: (app_id, get_system_info())


def _trading_day(now_ns):
    """`now_ns` 所属的交易日（当天 0 点）：18 点之后算下一天，周末移到星期一。"""
    days, rest = divmod(now_ns - _EPOCH_1990_NS, _DAY_NS)
    days += rest >= _EIGHTEEN_NS
    if days % 7 >= 5:
        days += 7 - days % 7
    return _EPOCH_1990_NS + days * _DAY_NS


def _trading_day_end(now_ns):
    """`now_ns` 所属交易日的结束时间：交易日结束于当天 18 点前 1 纳秒。"""
    return _trading_day(now_ns) + _EIGHTEEN_NS - 1


def _trading_day_start(trading_day):
    """照原版 `datetime._get_trading_day_start_time`：前一天 18 点；星期一的交易日从上周五 18 点开始。"""
    start = trading_day - 6 * 3600_000_000_000
    week_day = (start - _EPOCH_1990_NS) // _DAY_NS % 7
    if week_day >= 5:
        start -= _DAY_NS * (week_day - 4)
    return start


def _cst_nano(dt):
    """照原版 `datetime._convert_to_cst_datetime`、`_datetime_to_timestamp_nano`：无时区的时间按北京时间，
    日期取当天 0 点；精度为微秒。"""
    if isinstance(dt, datetime.datetime):
        dt = dt.replace(tzinfo=_CST) if dt.tzinfo is None else dt.astimezone(_CST)
    else:
        dt = datetime.datetime(dt.year, dt.month, dt.day, tzinfo=_CST)
    return int(dt.timestamp() * 1000000) * 1000


def _user_range_nano(start_dt, end_dt):
    """照原版 `datetime._convert_user_input_to_nano`：日期换成该交易日的起止时间。"""
    if isinstance(start_dt, datetime.datetime):
        start = _cst_nano(start_dt)
    elif isinstance(start_dt, datetime.date):
        start = _trading_day_start(_cst_nano(start_dt))
    else:
        raise Exception(f"start_dt 参数类型 {type(start_dt)} 错误, 只支持 datetime / date 类型，请检查是否正确")
    if isinstance(end_dt, datetime.datetime):
        end = _cst_nano(end_dt)
    elif isinstance(end_dt, datetime.date):
        end = _cst_nano(end_dt) + 64799999999999
    else:
        raise Exception(f"end_dt 参数类型 {type(end_dt)} 错误, 只支持 datetime / date 类型，请检查是否正确")
    return start, end


def _generate_uuid(prefix):
    return f"{prefix}_{uuid.uuid4().hex}"


def _wire_extras(obj, name):
    """仅投影报文中的未建模键，按首次出现的顺序。"""
    values = dict(obj._live._extras())
    return list(values) if name is None else values.get(name)


def _sim_extras(obj, name):
    """模拟对象共用读取函数，每次按对象所属账户读取当前辅助键。"""
    values = {}
    for key in type(obj)._EXTRA:
        value = obj._api._core.sim_extra(obj._index, obj._live, key)
        if value is not None:
            values[key] = value
    values.update(obj._live._extras())
    return list(values) if name is None else values.get(name)


def _margin_rate(margin, volume_multiple, pre_settlement):
    # 照原版 `TqApi._get_margin_rate` 的 `_calculate_margin_rate`。
    if margin > 0 and volume_multiple > 0 and pre_settlement > 0:
        return round(margin / (volume_multiple * pre_settlement), 2)
    return 0.0


def _deprecated_chart_id(*expect_args):
    """照 Python 3.10.4 `utils.deprecated_chart_id`：忽略关键字 `chart_id`；位置参数比 `expect_args` 多一个时，
    倒数第二个是旧的 chart_id，去掉它。"""
    def decorator(f):
        @functools.wraps(f)
        def wrapper(self, *args, **kwargs):
            kwargs.pop("chart_id", None)
            if len(args) == len(expect_args) + 1:
                args = args[:-2] + args[-1:]
            return f(self, *args, **kwargs)
        return wrapper
    return decorator


def _timestamp_nano_to_str(nano, fmt="%Y-%m-%d %H:%M:%S.%f"):
    # 照 Python 3.10.4 `datetime._timestamp_nano_to_str`。
    return datetime.datetime.fromtimestamp((nano // 1000) / 1000000, tz=_CST).strftime(fmt)


def _auth_error(e):
    """登录失败的文案换成原版的 "用户权限认证失败 (状态码,应答内容)"，应答内容是解析后的 JSON。"""
    m = re.fullmatch(r"用户权限认证失败 \((\d+),(.*)\)", str(e), re.S)
    if m is None:
        return e
    try:
        body = json.loads(m.group(2))
    except ValueError:
        body = m.group(2)
    return Exception("用户权限认证失败 (%d,%s)" % (int(m.group(1)), body))


def _no_reentry(name):
    """风控规则的回调执行期间不能再调用这些入口。"""
    def decorator(f):
        @functools.wraps(f)
        def wrapper(self, *args, **kwargs):
            if self._in_rule:
                raise Exception(f"不能在风控规则的回调中调用 {name}")
            return f(self, *args, **kwargs)
        return wrapper
    return decorator


_CHANGELOG_DONE = False


def _changelog_notification():
    """照 Python 3.10.4 `tqsdk/changelog_notification.py`：一个进程只做一次；
    取版本公告，基准版本 3.10.4 低于公告的版本时打印变更说明，有广播时打印广播，都输出到 stderr；任何失败都忽略。"""
    global _CHANGELOG_DONE
    if _CHANGELOG_DONE:
        return
    _CHANGELOG_DONE = True
    try:
        import urllib.request
        url = "https://shinny-tqsdk.oss-cn-shanghai.aliyuncs.com/tqsdk_metadata.json"
        with urllib.request.urlopen(url, timeout=10) as rsp:
            meta = json.loads(rsp.read())
        def parse(v):
            return tuple(int(x) if x.isdigit() else 0 for x in str(v).split("."))
        if meta.get("tqsdk_changelog") and parse("3.10.4") < parse(meta.get("tqsdk_version", "0.0.0")):
            print(meta["tqsdk_changelog"], file=sys.stderr)
        if meta.get("tqsdk_notify"):
            print(meta["tqsdk_notify"], file=sys.stderr)
    except Exception:
        pass


class TqApi:
    def __init__(self, account=None, auth=None, url=None, backtest=None, web_gui=False, debug=None, loop=None,
                 disable_print=False, _stock=True, _ins_url=None, _md_url=None, _td_url=None, _fixture=None,
                 _core_options=None, _http_urls=None):
        self._closed = True  # 会话建立之前失败时 close 不做事
        self._in_rule = False  # 风控规则回调中
        # TqBacktest 给出本地快照时不联网、不登录。
        source = getattr(backtest, "_source", None)
        if source is not None and _fixture is not None:
            raise Exception("TqBacktest 的 source 与 _fixture 不能同时给出")
        if _fixture is None and source is None:  # 照原版：第一次构造时打印版本变更与广播信息；离线不外联
            _changelog_notification()
        self.disable_print = disable_print
        # auth 的解析照 Python 3.10.4 `TqApi.__init__`。
        if isinstance(auth, TqAuth):
            self._auth = auth
        elif isinstance(auth, str):
            comma_index = auth.find(',')
            if comma_index == -1:
                raise Exception(f"不能正确解析 auth=\"{auth}\", 请填写正确的 auth 参数，以英文逗号分隔用户名和密码，例如：\"tianqin@qq.com,123456\"。")
            user_name, pwd = auth[:comma_index], auth[comma_index + 1:]
            self._auth = TqAuth(user_name, pwd)
        else:
            self._auth = None
        if (backtest is not None and not isinstance(backtest, TqBacktest)) or web_gui or debug is True \
                or isinstance(debug, str) or not _stock or isinstance(account, TqApi):
            raise NotImplementedError(_UNSUPPORTED + "：TqReplay 等回测类型、web_gui、debug 日志、_stock=False 与 slave 模式")
        # 回测只支持一个 TqSim（缺省账户）。
        if backtest is not None and not (account is None or isinstance(account, TqSim)):
            raise NotImplementedError(_UNSUPPORTED + f"：回测下的账户类型 {type(account).__name__}")
        self._backtest = backtest
        self._backtest_finished = False
        self._clear_rounds = 0  # HTTP 结果表读完后的清除包，各算一轮（原版两包、wait_update 两次返回 True）
        account = TqSim() if account is None else account
        listed = account._account_list if isinstance(account, TqMultiAccount) else [account]
        unsupported = [a for a in listed if not isinstance(a, (TqSim, TqAccount, TqKq))]
        if unsupported:
            raise NotImplementedError(_UNSUPPORTED + f"：账户类型 {type(unsupported[0]).__name__}")
        multi = account if isinstance(account, TqMultiAccount) else TqMultiAccount([account])
        self._account = multi
        self._accounts = list(multi._account_list)
        # 地址照原版 `TqApi.__init__`：url 对本地模拟账户是行情地址，对远端账户是交易地址。
        md_url = os.getenv("TQ_MD_URL", None)
        td_url = os.getenv("TQ_TD_URL", None)
        if url and isinstance(account, TqSim):
            md_url = url
        elif url and isinstance(account, (TqAccount, TqKq)):
            td_url = url
        elif url:
            raise Exception("交易服务器地址需在创建账户实例时单独指定")
        if _md_url:
            md_url = _md_url
        if _td_url:
            td_url = _td_url
        if source is not None:
            self._auth = None
        elif _fixture is None and self._auth is None:
            raise Exception("请输入 auth （快期账户）参数，快期账户是使用 tqsdk 的前提，如果没有请点击注册，注册地址：https://account.shinnytech.com/。")
        for i, a in enumerate(self._accounts):
            a._attach(self, i)
        # 与上游 TqBaseApi 一致。Windows 的默认 ProactorEventLoop 每次进入
        # run_forever 都会 call_soon 自读回调，调度器会一直把它计作新任务。
        self._loop = loop if loop is not None else asyncio.SelectorEventLoop()
        self._scheduler = Scheduler(self._loop)
        login = None if self._auth is None else (self._auth._user_name, self._auth._password)
        auth_url = None if self._auth is None else self._auth._auth_url
        # chart_id 中的会话标识由宿主生成（CoreOptions.session_nonce）。
        specs = [a._spec(_collector(a) if isinstance(a, TqAccount) else None) for a in self._accounts]
        # 原版支持两个环境变量；`_http_urls` 只供测试覆盖全部地址。缓存格式与目录。
        http_urls = {k: os.environ[e] for k, e in (("holidays", "TQ_CHINESE_HOLIDAY_URL"),
                                                   ("cont_table", "TQ_CONT_TABLE_URL")) if os.getenv(e)}
        http_urls.update(_http_urls or {})
        history_cache = (os.getenv("TQSDK3_HISTORY_CACHE", "native"), os.getenv("TQSDK3_HISTORY_CACHE_DIR"))
        self._core = _core.Core(os.urandom(8).hex(), specs, None if _fixture is None else os.fspath(_fixture), login,
                                md_url, td_url, auth_url, _core_options, "TQSDK_RUN_TEST" in os.environ, http_urls,
                                history_cache,
                                None if backtest is None else (backtest._start_dt, backtest._end_dt), source)
        for a in self._accounts:
            if isinstance(a, TqSim):
                a._apply_config()
        self._inline_metadata = backtest is not None and loop is None
        self._idling = False
        if not self._core.offline():
            # 后台线程上的唤醒回调让正在等待输入的事件循环停下。
            self._core.set_waker(lambda: self._loop.call_soon_threadsafe(self._on_wake))
        # 通知表：id → 字典，按到达顺序；本轮有新条目时 `_notify_changed` 为真。
        self._notify_table = {}
        self._notify_changed = False
        self._links = {}  # 来源（行情为 None，账户为序号）→ [已建立过, 已尝试过连接]
        self._objects = {}  # 对象键 → 包装对象
        self._wrappers = {}  # LiveObject → 包装对象；对象被删除时换成退役对象
        self._members = {}  # （账户序号，种类）→ {成员键: 包装对象}，按首次出现的顺序
        self._member_seq = {}  # （账户序号，种类）→ 已同步的核心成员的最大出现序号
        self._collections = {}
        self._risk_rules = []  # 本地风控规则
        self._trading_day_end = 0  # 原版的初始值是 0
        self._requests = {}  # 请求 → (窗口号, DataFrame)
        self._serials = {}  # id(DataFrame) → (窗口号, 各合约, 周期秒)
        self._update_chans = []  # (通道, 对象列表或 None)
        self._task_objects = {}  # 核心的任务号 → 任务类的门面对象
        self._task_errors = {}  # 句柄 → 任务动作抛出的异常
        self._request_waiters = {}  # 请求号 → 等待它进入终态的 future
        self._query_views = {}  # query_id → QueryView
        self._margin_rates = {}  # （账户序号，合约，方向）→ 保证金率
        self._closed = False
        self.create_task(self._notify_watcher())  # 打印通知
        try:
            self._wait_until(self._core.ready, 60, "接收数据超时，请检查客户端及网络是否正常")
        except Exception as e:
            if isinstance(e, TqTimeoutError) and not self._core.offline():
                e = TqTimeoutError(self._core.describe_pending())
            self.close()
            raise _auth_error(e) from None
        # 截面数据不算更新。
        self._core.clear_changes(True)
        self._scheduler.run_until_idle()
        # 只在剩余天数已经取得时提醒，构造过程不为此发请求。
        a = self._auth
        if a is not None and a._expire_days_left is not None and a._product_type is not None \
                and a._expire_days_left < 30:
            self._print(f"TqSdk {a._product_type} 版剩余 {a._expire_days_left} 天到期，如需续费或升级请访问 "
                        f"https://account.shinnytech.com/ 或联系相关工作人员。")

    # ------------------------------------------------------------------
    # 生命周期

    @_no_reentry("close")
    def close(self) -> None:
        if self._closed:
            return
        if self._loop.is_running():
            raise Exception("不能在协程中调用 close, 如需关闭 api 实例需在 wait_update 返回后再关闭")
        self._closed = True
        # 照原版 `TqApi.close`：先关闭任务（运行到空闲、取消根任务、运行到它们结束，期间的任务异常
        # 从 close 抛出），再关闭会话（其中执行最终结算和报告）并打印报告文本，最后关闭事件循环。任务异常时
        # 报告照常打印，事件循环不关闭（原版的 `_close_loop` 同样不执行）。
        try:
            self._close_tasks()
        finally:
            self._core.close()
            self._print_sim_events()
            for a in self._accounts:
                if isinstance(a, TqSim):
                    self._report(a)
        self._loop.close()

    def _quiet_sim(self):
        # 用户替换的输出方法仍按原顺序收取每条委托和最终报告。
        return self.disable_print is True and getattr(self._print, "__func__", None) is _DEFAULT_PRINT

    def _report(self, sim):
        """照 Python 3.10.4 `TqSim._report`：trade_log 为空时不输出。"""
        if self._quiet_sim():
            return
        trade_log, name = sim.trade_log, sim._account_name
        if not trade_log:
            return
        date_keys = sorted(trade_log.keys())
        self._print(f"模拟交易成交记录, 账户: {name}")
        for d in date_keys:
            for t in trade_log[d]["trades"]:
                symbol = t["exchange_id"] + "." + t["instrument_id"]
                self._print(f"时间: {_timestamp_nano_to_str(t['trade_date_time'])}, 合约: {symbol}, "
                            f"开平: {t['offset']}, 方向: {t['direction']}, 手数: {t['volume']}, 价格: {t['price']:.3f},"
                            f"手续费: {t['commission']:.2f}")
        self._print(f"模拟交易账户资金, 账户: {name}")
        for d in date_keys:
            account = trade_log[d]["account"]
            self._print(
                f"日期: {d}, 账户权益: {account['balance']:.2f}, 可用资金: {account['available']:.2f}, "
                f"浮动盈亏: {account['float_profit']:.2f}, 持仓盈亏: {account['position_profit']:.2f}, "
                f"平仓盈亏: {account['close_profit']:.2f}, 市值: {account['market_value']:.2f}, "
                f"保证金: {account['margin']:.2f}, 手续费: {account['commission']:.2f}, "
                f"风险度: {account['risk_ratio'] * 100:.2f}%")
        stat = sim.tqsdk_stat
        self._print(
            f"胜率: {stat['winning_rate'] * 100:.2f}%, 盈亏额比例: {stat['profit_loss_ratio']:.2f}, "
            f"收益率: {stat['ror'] * 100:.2f}%, 年化收益率: {stat['annual_yield'] * 100:.2f}%, "
            f"最大回撤: {stat['max_drawdown'] * 100:.2f}%, 年化夏普率: {stat['sharpe_ratio']:.4f},"
            f"年化索提诺比率: {stat['sortino_ratio']:.4f}")

    def _print_sim_events(self):
        """每个委托事件一行，文案照 Python 3.10.4 `TqSim._handle_on_alive`、`_handle_on_finished`。"""
        if self._quiet_sim():
            self._core.discard_sim_events()
            return
        for index, finished, order in self._core.take_sim_events():
            name = self._accounts[index]._account_name
            if finished:
                self._print(f"模拟交易委托单 {name}, {order['order_id']}: {order['last_msg']}")
            else:
                symbol = f"{order['exchange_id']}.{order['instrument_id']}"
                self._print(
                    f"模拟交易下单 {name}, {order['order_id']}: 时间: {_timestamp_nano_to_str(order['insert_date_time'])}, "
                    f"合约: {symbol}, 开平: {order['offset']}, 方向: {order['direction']}, 手数: {order['volume_left']}, "
                    f"价格: {order.get('limit_price', '市价')}")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    # ------------------------------------------------------------------
    # 推进

    @_no_reentry("wait_update")
    def wait_update(self, deadline=None, _task=None) -> bool:
        if self._loop.is_running():
            raise Exception("不能在协程中调用 wait_update, 如需在协程中等待业务数据更新请使用 register_update_notify")
        return self._wait_update(deadline, _task)

    def _wait_update(self, deadline, _task=None, internal=False):
        if self._backtest_finished:
            # 原版的回测任务抛出后已经结束，不再有更新；任务照常运行，到期限返回 False，
            # 没有期限时一直等待。
            while deadline is None or time.time() < deadline:
                self._run_tasks()
                self._idle(deadline)
            return self._deliver(self._core.publish(False, internal))
        internal = internal or _task is not None
        if self._clear_rounds:  # 清除包的一轮，业务对象都不算变化
            self._clear_rounds -= 1
            self._core.clear_changes(not internal)
            self._deliver(False)
            return True
        if self._core.has_pending():  # 先重做未完成的绑定并交付
            return self._deliver(self._core.publish(True, internal))
        tasks = None if _task is None else (_task if isinstance(_task, list) else [_task])
        while True:
            # 运行已就绪的任务直到空闲，任务未捕获的异常在这里抛出；等待的任务已经全部完成时
            # 直接返回，不读取新报文。
            self._run_tasks()
            if tasks is not None and all(t.done() for t in tasks):
                return True
            outcome = self._core.pump(deadline)  # 交易来源的出站命令由会话交给传输层
            self._wake_requests()
            if outcome == "updated":
                return self._deliver(self._core.publish(True, internal))
            if outcome == "finished":
                # 原版 `_generator_diffs`：打印"回测结束"，运行任务直到空闲，然后抛出。
                self._print("回测结束")
                self._run_tasks()
                self._backtest_finished = True
                raise BacktestFinished(self)
            if outcome == "connection":  # 不发布，业务对象都不算变化；连接通知进入通知表
                self._core.clear_changes(not internal)
                self._deliver(False)
                return True
            if outcome == "request":  # 返回 True，业务对象都不算变化
                self._core.clear_changes(not internal)
                self._deliver(False)
                return True
            if outcome == "deadline":
                return self._deliver(self._core.publish(False, internal))
            self._idle(deadline)

    def _deliver(self, updated):
        """换掉被删除对象的包装，把连接事件和服务端通知写入通知表；模拟委托事件的
        文本在这次推进中输出；业务更新之后判断交易日切换；向通知通道投递。都不调用用户代码，
        内部任务在下一次调度点运行。"""
        self._notify_changed = False
        self._retire()
        self._collect_connection_events()
        for index, notify_id, notify in self._core.take_notifies():
            if index is not None:
                notify["_account_name"] = self._accounts[index]._account_name
            self._add_notify(notify_id, notify)
        self._print_sim_events()
        if updated:
            self._settle_rules()
        if updated or self._notify_changed:
            self._notify(updated)
        return updated

    def _idle(self, deadline):
        """联网时尚无输入，运行事件循环直到唤醒回调、deadline 或任务状态变化（调度器让循环停下）。"""
        timer = None if deadline is None else self._loop.call_later(max(0.0, deadline - time.time()), self._on_wake)
        timeout = self._core.task_timeout()  # 追单任务等下单任务的超时
        task_timer = None if timeout is None else self._loop.call_later(timeout, self._on_wake)
        self._idling = True
        try:
            self._loop.run_forever()
        finally:
            self._idling = False
            for t in (timer, task_timer):
                if t is not None:
                    t.cancel()

    def _on_wake(self):
        if self._idling:
            self._loop.stop()

    def _wait_until(self, ready, timeout_seconds, message):
        """getter 的内部等待：deadline 按虚拟时钟换算，同步范围累加。"""
        deadline = self._core.now() + timeout_seconds
        while not ready():
            if not self._wait_update(deadline, internal=True):
                raise TqTimeoutError(message)

    def _wait_tasks(self, tasks, timeout_seconds, message):
        """getter 的内部等待：直到等待的任务全部完成；任务的异常由 `_wait_update` 抛出。超时照原版只抛出
        TqTimeoutError，任务与它等待的核心请求继续（照原版）。"""
        deadline = self._core.now() + timeout_seconds
        while not all(t.done() for t in tasks):
            if not self._wait_update(deadline, _task=tasks):
                raise TqTimeoutError(message)

    def _wake_requests(self):
        """`pump` 之后取出进入终态的请求，唤醒等待它们的任务；任务在下一次调度点运行。"""
        for rid in self._core.take_completed_requests():
            waiter = self._request_waiters.pop(rid, None)
            if waiter is not None and not waiter.done():
                waiter.set_result(None)

    async def _request(self, rid):
        """等待核心请求进入终态；失败时抛出它的错误。任务被取消时取消核心请求。"""
        if self._core.request_state(rid) == "pending":
            waiter = self._loop.create_future()
            self._request_waiters[rid] = waiter
            try:
                await waiter
            except asyncio.CancelledError:
                self._request_waiters.pop(rid, None)
                if not self._closed:
                    self._core.cancel_request(rid)
                raise
        if self._core.request_state(rid) == "failed":
            raise Exception(self._core.take_request_error(rid))

    async def _until(self, check, result):
        """内部任务的主体：每轮业务更新之后检查一次，`check()` 为真时返回 `result`；它抛出的异常结束任务。"""
        if check():
            return result
        chan = TqChan(self, last_only=True)
        self._update_chans.append((chan, _EVERY_ROUND))
        async with chan:
            async for _ in chan:
                if check():
                    return result

    # ------------------------------------------------------------------
    # 通知

    def _add_notify(self, notify_id, notify):
        self._notify_table[notify_id] = Notice(notify)
        if len(self._notify_table) > _NOTIFY_LIMIT:
            del self._notify_table[next(iter(self._notify_table))]
        self._notify_changed = True

    def _collect_connection_events(self):
        """各来源的连接事件映射成本地连接通知，代码、级别与文案照 Python 3.10.4
        `connect.TqConnect._run`。交易来源的通知带账户名（原版 `BaseOtg` 给交易连接上的通知加 `_account_name`）。"""
        for index, kind, _ in self._core.take_connection_events():
            link = self._links.setdefault(index, [False, False])
            url = self._core.endpoint(index)
            if kind == "ready" and not link[0]:
                link[0] = True
                code, level, content = 2019112901, "INFO", "与 %s 的网络连接已建立" % url
            elif kind == "reconnected":
                code, level, content = 2019112902, "WARNING", "与 %s 的网络连接已恢复" % url
            elif kind == "connecting":
                attempted, link[1] = link[1], True
                if not attempted:
                    continue
                code, level, content = 2019112910, "WARNING", f"开始与 {url} 重新建立网络连接"
            elif kind == "disconnected":
                code, level = 2019112911, "WARNING"
                content = f"与 {url} 的网络连接断开，请检查客户端及网络是否正常"
                now = datetime.datetime.fromtimestamp(self._core.now(), _CST)
                if now.hour == 19 and 0 <= now.minute <= 30:
                    content += '，每日 19:00-19:30 为日常运维时间，请稍后再试'
            else:
                continue
            # 交易状态连接的 conn_id 是 "ts"（原版 `TqTradingStatus._create_ts_run`），通知不带账户名。
            conn_id = "md" if index is None else "ts" if index == -1 else f"td_{index}"
            notify = {"type": "MESSAGE", "level": level, "code": code, "conn_id": conn_id, "content": content,
                      "url": url}
            if index is not None and index >= 0:
                notify["_account_name"] = self._accounts[index]._account_name
            self._add_notify(uuid.uuid4().hex, notify)

    async def _notify_watcher(self):
        """照 Python 3.10.4 `TqApi._notify_watcher`：每条新通知打印一次，级别无法识别时按 INFO。"""
        processed = set()
        async with self.register_update_notify(self._notify_table) as chan:
            async for _ in chan:
                current = list(self._notify_table)
                for n in current:
                    if n in processed:
                        continue
                    notify = self._notify_table[n]
                    level = getattr(logging, str(notify.get("level")), None)
                    level = logging.getLevelName(level) if isinstance(level, int) else "INFO"
                    self._print(f"通知 {notify.get('_account_name', '')}: {notify['content']}", level)
                processed = set(current)

    def _print(self, msg="", level="INFO"):
        if self.disable_print:
            return
        # 回测下没有时间前缀（原版 `TqApi._print`）。
        dt = "" if self._backtest else datetime.datetime.fromtimestamp(self._core.now(), _CST).strftime(
            '%Y-%m-%d %H:%M:%S')
        print(f"{(dt + ' - ') if dt else ''}{level:>8} - {msg}")

    def _auth_user_name(self):
        """快期模拟账户的账户名用快期用户名（原版 `TqKq._account_name`）；离线回放没有 auth 时为空串。"""
        return "" if self._auth is None else self._auth._user_name

    # ------------------------------------------------------------------
    # 账户选择与对象

    def _account_index(self, account):
        """账户在本 api 账户列表里的序号，选不出时为 None。"""
        return self._account._check_valid(account)

    def _select(self, account):
        index = self._account_index(account)
        if index is None:
            raise Exception(_SELECT)
        return index

    def _object(self, key, make, index=None):
        """同一身份只有一个包装对象。`key` 是（种类，账户序号，成员键）或（"quote"，合约）。"""
        obj = self._objects.get(key)
        if obj is None:
            live = make()
            obj = self._wrappers.get(live)
            if obj is None:
                obj = self._wrap(live, index, key)
                self._wrappers[live] = obj
            self._objects[key] = obj
        if index is not None:
            # 带 key 的 getter 建立的对象也是集合成员。
            self._members.setdefault((index, key[0]), {}).setdefault(key[2], obj)
        return obj

    def _wrap(self, live, index, key):
        simulated = index is not None and isinstance(self._accounts[index], TqSim)
        obj = wrap(live, _sim_extras if simulated else _wire_extras)
        object.__setattr__(obj, "_api", self)
        object.__setattr__(obj, "_index", index)
        object.__setattr__(obj, "_key", key)
        return obj

    def _member(self, kind, index, key, live=None):
        if key not in self._members.get((index, kind), ()):
            self._members_of(index, kind)  # 新键排在核心中已有的成员之后
        return self._object((kind, index, key), lambda: live or getattr(self._core, kind)(index, key), index)

    def _members_of(self, index, kind):
        """核心中存在的成员加上带 key 的 getter 建立过的占位对象，按首次出现的顺序。
        只取上次同步之后新出现的核心成员：出现序号在会话内递增，删除后重新出现取新号，所以序号不大于已同步最大值的
        成员都已在表里（被删除的由 `_retire` 移出）。每次全量同步时，成本随累计的委托、成交数增长。"""
        fresh = self._core.members(index, kind, self._member_seq.get((index, kind)))
        for _, key, live in fresh:
            self._object((kind, index, key), lambda live=live: live, index)
        if fresh:
            self._member_seq[(index, kind)] = fresh[-1][0]
        return self._members.setdefault((index, kind), {})

    def _collection(self, index, kind):
        c = self._collections.get((index, kind))
        if c is None:
            c = self._collections[(index, kind)] = Collection(self, index, kind)
        return c

    def _retire(self):
        """被核心删除的成员，已交出的包装对象换成退役对象，并移出集合；同一个键再出现时是新的包装对象。"""
        for current, retired in self._core.take_retired():
            obj = self._wrappers.pop(current, None)
            if obj is None:
                continue
            object.__setattr__(obj, "_live", retired)
            kind, index, key = obj._key
            if self._objects.get(obj._key) is obj:
                del self._objects[obj._key]
            members = self._members.get((index, kind), {})
            if members.get(key) is obj:
                del members[key]

    def _related(self, obj, method):
        """`Position.orders`、`Order.trade_records`。"""
        if obj._index is None:
            return {}
        kind = "order" if method == "position_orders" else "trade"
        arg = f"{obj.exchange_id}.{obj.instrument_id}" if kind == "order" else obj.order_id
        related = (self._member(kind, obj._index, live._get(f"{kind}_id"), live)
                   for live in getattr(self._core, method)(obj._index, arg))
        return {o[f"{kind}_id"]: o for o in related}

    def _ensure_symbol(self, symbol):
        """照原版 `_ensure_symbol`：请求合约信息（`symbol` 是一个或一组合约）；同步调用时等待它就绪，合约不存在时
        抛出原版异常。"""
        if (self._inline_metadata and type(symbol) is str and not self._backtest_finished
                and not self._clear_rounds and not self._core.has_pending() and self._scheduler.can_inline()):
            # 与 _ensure_symbol_async 一样先登记。已就绪时 _until 会立即完成，仍运行同一调度点的任务。
            self._core.ensure_metadata(symbol)
            if self._core.metadata_ready(symbol):
                self._run_tasks()
                return
        task = self.create_task(self._ensure_symbol_async(symbol), _caller_api=True)
        if self._loop.is_running():
            return
        self._wait_tasks([task], 30, f"获取 {symbol} 的合约信息超时，请检查客户端及网络是否正常，且合约代码填写正确")

    async def _ensure_symbol_async(self, symbol):
        symbols = symbol if isinstance(symbol, list) else [symbol]
        for s in symbols:
            self._core.ensure_metadata(s)
        await self._until(lambda: all(self._core.metadata_ready(s) for s in symbols), None)

    def _quote(self, symbol):
        quote = self._objects.get(("quote", symbol))
        if quote is None:
            quote = self._object(("quote", symbol), lambda: self._core.quote(symbol))
            # 照原版 `QuoteList.__init__`：每个 Quote 一个内部任务，只等待、不报错。
            quote._task = self.create_task(self._until(lambda: self._core.quote_ready(quote._live, False), quote),
                                           _caller_api=True)
        return quote

    def get_quote(self, symbol: str):
        if symbol == "":
            raise Exception("get_quote 中请求合约代码不能为空字符串")
        return self.get_quote_list([symbol])[0]

    def get_quote_list(self, symbols):
        # 照 Python 3.10.4 `TqApi.get_quote_list`。
        if any([s == "" for s in symbols]):
            raise Exception(f"get_quote_list 中请求合约代码不能为空字符串 {symbols}")
        quote_list = QuoteList(self, [self._quote(s) for s in symbols])
        if not self._loop.is_running():
            timeout = 30
            if self._backtest:
                if len(quote_list) > 100:
                    raise Exception("get_quote_list 请求合约长度超过限制。回测中最多支持长度为 100。")
                timeout = 25 + 60 * len(quote_list)  # 原版：回测时的行情需要下载 K 线，加长超时时间
            self._wait_tasks([quote_list._task], timeout, f"获取 {symbols} 的行情信息超时，请检查客户端及网络是否正常")
        return quote_list

    def get_account(self, account=None):
        index = self._select(account)
        return self._object(("account", index, "CNY"), lambda: self._core.account(index, "CNY"), index)

    def get_position(self, symbol=None, account=None):
        index = self._select(account)
        if not symbol:
            return self._collection(index, "position")
        self._ensure_symbol(symbol)
        return self._member("position", index, symbol)

    def get_order(self, order_id=None, account=None):
        return self._trade_object("order", order_id, account)

    def get_trade(self, trade_id=None, account=None):
        return self._trade_object("trade", trade_id, account)

    def _trade_object(self, kind, key, account):
        index = self._account_index(account)
        if index is None:  # 不检查账户，返回不与任何账户关联的空对象
            detached = self._objects.setdefault(("detached", kind), {})
            if not key:
                return detached
            if key not in detached:
                detached[key] = self._wrap(_Detached(kind), None, None)
            return detached[key]
        return self._member(kind, index, key) if key else self._collection(index, kind)

    def get_risk_management_rule(self, exchange_id=None, account=None):
        # 照原版：不检查账户，选不出账户时与 get_order 相同。
        if exchange_id and exchange_id not in ["SSE", "SZSE"]:
            raise Exception(f"{exchange_id} 不支持设置风控规则，只有 SSE，SZSE 支持")
        return self._trade_object("risk_rule", exchange_id, account)

    def get_risk_management_data(self, symbol=None, account=None):
        return self._trade_object("risk_data", symbol, account)

    def set_risk_management_rule(self, exchange_id, enable, count_limit=None, insert_order_count_limit=None,
                                 cancel_order_count_limit=None, cancel_order_percent_limit=None,
                                 trade_units_limit=None, trade_position_ratio_limit=None, account=None):
        # 照原版 `TqApi.set_risk_management_rule`。
        if account is not None and type(account) is not TqAccount:
            self._print('模拟账户不支持设置风控规则', 'WARNING')
            return None
        if exchange_id not in ['SSE', 'SZSE']:
            raise Exception(f'{exchange_id} 不支持设置风控规则，只有 SSE，SZSE 支持')
        index = self._account_index(account)
        if index is None:
            # 照原版：选不出账户时原版发出 account_key 为 None 的请求，规则对象永远等不到回显，同步调用
            # 30 秒后超时；协程中返回不与任何账户关联的空对象（与 get_risk_management_rule 相同）。
            rule = self._trade_object("risk_rule", exchange_id, None)
            if not self._loop.is_running():
                self._wait_until(lambda: False, 30, "设置风控规则超时请检查客户端及网络是否正常")
            return rule
        ints = lambda v: None if v is None else int(v)  # noqa: E731
        floats = lambda v: None if v is None else float(v)  # noqa: E731
        live, update = self._core.set_risk_rule(
            index, exchange_id, bool(enable), ints(count_limit), ints(insert_order_count_limit),
            ints(cancel_order_count_limit), floats(cancel_order_percent_limit), ints(trade_units_limit),
            floats(trade_position_ratio_limit))
        rule = self._member("risk_rule", index, exchange_id, live)
        if not self._loop.is_running():
            self._wait_until(lambda: self._core.risk_applied(update), 30, "设置风控规则超时请检查客户端及网络是否正常")
        return rule

    # ------------------------------------------------------------------
    # 交易与本地风控

    @_no_reentry("get_settlement_info")
    def get_settlement_info(self, trading_day: int, account=None):
        """返回指定交易日的期货账户结算单原文。未出单时返回空字符串。"""
        if type(trading_day) is not int:
            raise Exception("trading_day 参数必须是 int")
        if self._loop.is_running():
            raise Exception("事件循环运行中不支持同步查询结算单信息")
        if self._backtest:
            raise Exception("回测模式下, 不支持查询结算单信息")
        index = self._select(account)
        if not isinstance(self._accounts[index], TqAccount):
            raise Exception("当前账户类型不支持查询结算单信息")
        rid = self._core.begin_settlement_info(index, trading_day)
        try:
            self._wait_until(lambda: self._core.request_state(rid) != "pending", 30, "获取结算单超时")
            return self._core.take_settlement_info(rid)
        except Exception:
            self._core.cancel_request(rid)
            raise

    @_no_reentry("insert_order")
    def insert_order(self, symbol: str, direction: str, offset: str = "", volume: int = 0, limit_price=None,
                     advanced=None, order_id=None, account=None, offset_leg2: str = "", is_swap_order: bool = False):
        if type(is_swap_order) is not bool:
            raise Exception("is_swap_order 参数类型必须为 bool")
        return self._insert_order(symbol, direction, offset, volume, limit_price, advanced, order_id, account,
                                  offset_leg2, self._loop.is_running(), is_swap_order)

    def _insert_order(self, symbol, direction, offset, volume, limit_price, advanced, order_id, account, offset_leg2,
                      in_task, is_swap_order=False):
        """`in_task` 为真时走协程路径：任务状态机的下单也走这条路径，与原版在协程
        里调用 `insert_order` 相同。"""
        # 参数检查的顺序和文案照 Python 3.10.4 `TqApi.insert_order`；本版本没有股票账户，必须给出开平。
        (exchange_id, instrument_id) = symbol.split(".", 1)
        index = self._select(account)
        if direction not in ("BUY", "SELL"):
            raise Exception("下单方向(direction) %s 错误, 请检查 direction 参数是否填写正确" % (direction))
        volume = int(volume)
        if volume <= 0:
            raise Exception("下单数量(volume) %s 错误, 请检查 volume 是否填写正确" % (volume))
        if limit_price != limit_price:
            raise Exception(f"limit_price 参数不支持设置为 {limit_price}。")
        acct = self._accounts[index]
        if isinstance(acct, TqAccount) and exchange_id == "KQ":
            raise Exception(f"账户 {acct._broker_id}, {acct._account_id} 不支持交易合约 {symbol}。")
        if isinstance(acct, TqKq) and exchange_id in ["SSE", "SZSE"] and len(instrument_id) == 6:
            raise Exception("快期模拟暂不支持股票交易，股票交易请使用 TqKqStock。")
        if not (advanced is None or advanced in ["FAK", "FOK"]):
            raise Exception("advanced 参数错误，只支持以下选项之一 'FAK', 'FOK', None。")
        if offset_leg2 not in ("", "OPEN", "CLOSE", "CLOSETODAY"):
            raise Exception("第二腿开平标志(offset_leg2) %s 错误, 请检查 offset_leg2 是否填写正确" % (offset_leg2))
        order_id = order_id if order_id else "PYSDK_insert_" + uuid.uuid4().hex
        if offset not in ("OPEN", "CLOSE", "CLOSETODAY"):
            raise Exception("开平标志(offset) %s 错误, 请检查 offset 是否填写正确" % (offset))
        # 照原版 `_get_insert_order_future_pack` 映射价格类型与时间、数量条件；依赖合约信息的校验在核心。
        if limit_price == "BEST" or limit_price == "FIVELEVEL":
            price_type, price, time_condition = limit_price, None, "IOC"
        elif limit_price is None:
            price_type, price, time_condition = "ANY", None, "IOC"
        else:
            price_type, price, time_condition = "LIMIT", float(limit_price), "IOC" if advanced else "GFD"
        args = (index, symbol, direction, offset, volume, price_type, price, time_condition,
                "ALL" if advanced == "FOK" else "ANY", order_id, offset_leg2 or None, is_swap_order)
        local = {"order_id": order_id, "exchange_id": exchange_id, "instrument_id": instrument_id,
                 "direction": direction, "volume_orign": volume, "volume_left": volume, "status": "ALIVE"}
        if in_task:
            # 立即返回，内部任务等待合约信息后准备、运行风控规则、提交；提交之前字段来自绑定层。
            order = self._member("order", index, order_id)
            if offset:
                local["offset"] = offset
            if offset_leg2:
                local["offset_leg2"] = offset_leg2
            if order._live._present():
                order.update(local)  # 已有对象时原版的 `order.update` 是对字典的赋值
            else:
                object.__setattr__(order, "_local", local)
            self.create_task(self._insert_order_async(symbol, args), _caller_api=True)
            return order
        self._ensure_symbol(symbol)
        existing = self._core.order(index, order_id)._present()
        live = self._submit(self._core.prepare_insert(*args), index, True)
        order = self._member("order", index, order_id, live)
        if existing:
            # 照原版同步路径的 `order.update`（`limit_price` 取下单包，没有时为 NaN）。
            local.update(limit_price=float("nan") if price is None else price, price_type=price_type, offset=offset,
                         volume_condition=args[8], time_condition=time_condition)
            if offset_leg2:
                local["offset_leg2"] = offset_leg2
            order.update(local)
        return order

    async def _insert_order_async(self, symbol, args):
        self._core.ensure_metadata(symbol)
        await self._until(lambda: self._core.metadata_ready(symbol), None)
        self._submit(self._core.prepare_insert(*args), args[0], True)

    @_no_reentry("cancel_order")
    def cancel_order(self, order_or_order_id, account=None):
        # 照原版 `TqApi.cancel_order`。
        index = self._select(account)
        order_id = order_or_order_id.order_id if isinstance(order_or_order_id, _Entity) else order_or_order_id
        self._submit(self._core.prepare_cancel(index, order_id), index, False)

    def _submit(self, prepared, index, insert):
        """回调桥。全部规则的检查 → 全部规则的计数 → 提交；检查拒绝或回调抛出异常时放弃凭证，
        命令不发出，已经执行的计数回调不回滚（与原版相同）。"""
        if self._risk_rules:
            wire = prepared.wire()
            pack = {"aid": wire.pop("aid"), "account_key": self._accounts[index]._account_key, **wire}
            could, on = ("_could_insert_order", "_on_insert_order") if insert else \
                ("_could_cancel_order", "_on_cancel_order")
            self._in_rule = True
            try:
                for rule in list(self._risk_rules):
                    is_valid, err_msg = getattr(rule, could)(pack)
                    if not is_valid:
                        raise TqRiskRuleError(err_msg)
                for rule in list(self._risk_rules):
                    getattr(rule, on)(pack)
            except BaseException:
                prepared.abort()
                raise
            finally:
                self._in_rule = False
        return self._core.commit(prepared)

    def add_risk_rule(self, rule):
        # 照原版 `TqApi.add_risk_rule`、`TqRiskManager.append`。
        if not self._core.has_feature("tq_lc_rk"):
            raise Exception("本地风控功能仅限专业版用户使用，如需购买专业版或者申请试用，请访问 https://www.shinnytech.com/tqsdk-buy/")
        if not isinstance(rule, TqRiskRule):
            raise Exception("传入参数对象必须是 TqRiskRule 的类型")
        if rule not in self._risk_rules:
            self._risk_rules.append(rule)

    def delete_risk_rule(self, rule):
        if not isinstance(rule, TqRiskRule):
            raise Exception("传入参数对象必须是 TqRiskRule 的类型")
        if rule in self._risk_rules:
            self._risk_rules.remove(rule)

    def _settle_rules(self):
        """照原版 `TqRiskManager._on_recv_data`：有业务输入的推进之后，业务时间越过交易日结束时间时
        按列表顺序调用 `_on_settle`。构造期间的第一次判断发生时还没有规则。"""
        now = self._business_time_ns()
        if now > self._trading_day_end:
            self._trading_day_end = _trading_day_end(now)
            for rule in list(self._risk_rules):
                rule._on_settle()

    def _set_margin(self, sim, symbol, margin):
        """核心立即返回一轮更新时按一次内部等待交付；没有返回、而该合约已在模拟账户中使用（最新价无效）时，
        内部等待到持仓的 future_margin 等于新值，没有超时（与原版 `_wait_update_until` 相同）。"""
        if self._core.sim_set_margin(sim._index, symbol, margin):
            self._deliver(self._core.publish(True, True))
            return
        position = self._member("position", sim._index, symbol)
        if position._extra_value("future_margin") is None or self._loop.is_running():
            return
        while position._extra_value("future_margin") != margin:
            self._wait_update(None, internal=True)

    # ------------------------------------------------------------------
    # 序列

    @_deprecated_chart_id("symbol", "duration_seconds", "data_length", "adj_type")
    def get_kline_serial(self, symbol, duration_seconds, data_length=200, adj_type=None, **kwargs):
        exact = kwargs.get("_exact", False)  # `tqsdk_rs.ext` 的精确整数出口
        # 参数校验与归一化照 Python 3.10.4 `TqApi.get_kline_serial`。
        if not isinstance(symbol, list):
            symbol = [symbol]
        if any([s == "" for s in symbol]):
            raise Exception("参数错误，合约代码不能为空字符串")
        duration_seconds = int(duration_seconds)
        if duration_seconds <= 0 or duration_seconds > 86400 and duration_seconds % 86400 != 0:
            raise Exception("K线数据周期 %d 错误, 请检查K线数据周期值是否填写正确" % (duration_seconds))
        data_length = int(data_length)
        if data_length <= 0:
            raise Exception("K线数据序列长度 %d 错误, 请检查序列长度是否填写正确" % (data_length))
        if adj_type not in [None, "F", "B", "FORWARD", "BACK"]:
            raise Exception("adj_type 参数只支持 None (不复权) ｜ 'F' (前复权) ｜ 'B' (后复权)")
        adj_type = adj_type[0] if adj_type else adj_type
        if adj_type and len(symbol) > 1:
            raise Exception("参数错误，多合约 K 线序列不支持复权。")
        if data_length > 10000:
            data_length = 10000
        request = ("klines", tuple(symbol), duration_seconds, data_length, adj_type, exact)
        if len(symbol) > 1:
            make = lambda: self._core.multi_kline_serial(symbol, duration_seconds * 1000000000, data_length)  # noqa: E731
        else:
            make = lambda: self._core.kline_serial(symbol[0], duration_seconds * 1000000000, data_length,  # noqa: E731
                                                   adj_type, exact)
        df = self._serial(request, symbol, duration_seconds, make)
        if not self._loop.is_running():
            if len(symbol) > 1:
                message = "获取 %s (%d) 的K线超时，请检查客户端及网络是否正常，或任一副合约在主合约行情的最后 %d 秒内无可对齐的K线" % (
                    symbol, duration_seconds, 10000 * duration_seconds)
            else:
                message = "获取 %s (%d) 的K线超时，请检查客户端及网络是否正常" % (symbol, duration_seconds)
            self._wait_tasks([df.__dict__["_task"]], 25 + 60 * len(symbol), message)
        return df

    @_deprecated_chart_id("symbol", "data_length", "adj_type")
    def get_tick_serial(self, symbol, data_length=200, adj_type=None, **kwargs):
        exact = kwargs.get("_exact", False)  # `tqsdk_rs.ext` 的精确整数出口
        # 参数校验照 Python 3.10.4 `TqApi.get_tick_serial`。
        if symbol == "":
            raise Exception("参数错误，合约代码不能为空字符串")
        data_length = int(data_length)
        if data_length <= 0:
            raise Exception("K线数据序列长度 %d 错误, 请检查序列长度是否填写正确" % (data_length))
        if adj_type not in [None, "F", "B", "FORWARD", "BACK"]:
            raise Exception("adj_type 参数只支持 None (不复权) ｜ 'F' (前复权) ｜ 'B' (后复权)")
        adj_type = adj_type[0] if adj_type else adj_type
        if data_length > 10000:
            data_length = 10000
        request = ("ticks", symbol, data_length, adj_type, exact)
        df = self._serial(request, [symbol], 0, lambda: self._core.tick_serial(symbol, data_length, adj_type, exact))
        if not self._loop.is_running():
            self._wait_tasks([df.__dict__["_task"]], 30 + 128,
                             "获取 %s 的Tick超时，请检查客户端及网络是否正常，且合约代码填写正确" % (symbol))
        return df

    def _serial(self, request, symbols, duration, make):
        df = self._requests.get(request)
        if df is None:
            window, df = make()
            self._requests[request] = df
            self._serials[id(df)] = (window, symbols, duration)
            df.__dict__["_api"] = self
            # 序列就绪后完成并返回 DataFrame 本身；合约不存在或没有权限时以异常结束。
            df.__dict__["_task"] = self.create_task(self._until(lambda: self._serial_ready(df), df),
                                                    _caller_api=True)
        return df

    def _serial_ready(self, df):
        window, symbols, _ = self._serials[id(df)]
        if len(symbols) > 1:
            return self._core.multi_readiness(window)
        return self._core.series_readiness(window)

    def is_serial_ready(self, obj) -> bool:
        window, symbols, _ = self._serials[id(obj)]
        if len(symbols) > 1:
            return self._core.multi_readiness(window)
        return self._core.series_ready(window)


    # ------------------------------------------------------------------
    # 查询。参数校验的顺序与文案照 Python 3.10.4 `api.py` 的同名函数。

    def query_graphql(self, query: str, variables: dict, query_id=None):
        for k, v in variables.items():
            if v == "" or isinstance(v, list) and (any([s == "" for s in v]) or len(v) == 0):
                raise Exception(f"variables 中变量值不支持空字符串、空列表或者列表中包括空字符串。")
        query_id = _generate_uuid("PYSDK_api") if query_id is None else query_id
        rid = self._core.begin_graphql(query, json.dumps(variables), query_id)
        if self._core.request_state(rid) == "ready":  # 等价请求缓存命中，返回已有的视图，不再并入
            query_id, node_json = self._core.take_graphql(rid)
            view = self._query_views.get(query_id)
            return self._query_view(query_id, node_json) if view is None else view
        view = self._query_views.setdefault(query_id, QueryView())
        task = self.create_task(self._fill_query_view(rid), _caller_api=True)
        if not self._loop.is_running():
            self._wait_tasks([task], 60, "查询合约服务 %s 超时，请检查客户端及网络是否正常 %s" % (query, query_id))
        return view

    async def _fill_query_view(self, rid):
        await self._request(rid)
        self._query_view(*self._core.take_graphql(rid))

    def _query_view(self, query_id, node_json):
        view = self._query_views.setdefault(query_id, QueryView())
        view._fill(json.loads(node_json))
        return view

    def _symbol_list(self, rid, text, take, cls=SymbolList):
        """容器的内部任务等待请求，完成后用 `take()` 的结果填入。"""
        async def fill():
            await self._request(rid)
            return take()
        result = cls(self, fill)
        if not self._loop.is_running():
            self._wait_tasks([result._task], 30, f"查询合约服务 {text} 超时，请检查客户端及网络是否正常")
        return result

    def query_quotes(self, ins_class=None, exchange_id=None, product_id=None, expired=None, has_night=None):
        classes = exchanges = products = None
        if ins_class is not None:
            if ins_class == "":
                raise Exception("ins_class 参数不能为空字符串。")
            classes = [ins_class] if isinstance(ins_class, str) else list(ins_class)
        local = False
        if exchange_id is not None:
            if exchange_id == "":
                raise Exception("exchange_id 参数不能为空字符串。")
            # 主连和指数请求全部，在本地按交易所筛选（原版的判断只对字符串形式成立）。
            local = ins_class in ["INDEX", "CONT"] and exchange_id in _FUTURE_EXCHANGES
            exchanges = [exchange_id] if isinstance(exchange_id, str) else list(exchange_id)
        if product_id is not None:
            if product_id == "":
                raise Exception("product_id 参数不能为空字符串。")
            products = [product_id] if isinstance(product_id, str) else list(product_id)
        rid, text = self._core.begin_symbols(classes, exchanges, products, expired, has_night, local)
        return self._symbol_list(rid, text, lambda: self._core.take_symbols(rid))

    def query_cont_quotes(self, exchange_id=None, product_id=None, has_night=None):
        # 原版的筛选按真值判断交易所和品种。
        rid, text = self._core.begin_cont_symbols(exchange_id or None, product_id or None, has_night)
        return self._symbol_list(rid, text, lambda: self._core.take_symbols(rid))

    def _option_chain(self, underlying_symbol):
        if underlying_symbol == "":
            raise Exception("underlying_symbol 不能为空字符串。")
        return self._core.begin_option_chain(underlying_symbol)

    def query_options(self, underlying_symbol, option_class=None, exercise_year=None, exercise_month=None,
                      strike_price=None, expired=None, has_A=None, has_MS=None, **kwargs):
        rid, text = self._option_chain(underlying_symbol)

        def take():
            chain = self._core.take_option_chain(rid)
            if option_class not in (None, "CALL", "PUT"):  # 原版按相等比较，其他取值筛不出期权
                return []
            return chain.filter(option_class, exercise_year if exercise_year else kwargs.get("delivery_year"),
                                exercise_month if exercise_month else kwargs.get("delivery_month"), strike_price,
                                expired, has_A, has_MS).symbols()
        return self._symbol_list(rid, text, take)

    @staticmethod
    def _check_option_class(option_class, exercise_year, exercise_month):
        if option_class not in ['CALL', 'PUT']:
            raise Exception("option_class 参数错误，option_class 必须是 'CALL' 或者 'PUT'")
        if exercise_year and exercise_month and not (isinstance(exercise_year, int) and isinstance(exercise_month, int)):
            raise Exception("exercise_year / exercise_month 类型错误")

    def query_atm_options(self, underlying_symbol, underlying_price, price_level, option_class, exercise_year=None,
                          exercise_month=None, has_A=None, has_MS=None):
        price_level = price_level if type(price_level) is list else [price_level]
        if not all([pl in range(-100, 101, 1) for pl in price_level]):
            raise Exception("price_level 必须为 -100 ~ 100 之间的整数")
        self._check_option_class(option_class, exercise_year, exercise_month)
        rid, text = self._option_chain(underlying_symbol)

        def take():
            chain = self._core.take_option_chain(rid).filter(option_class, exercise_year, exercise_month, None, None,
                                                             has_A, has_MS)
            return chain.atm(underlying_price, [int(pl) for pl in price_level], option_class)
        return self._symbol_list(rid, text, take)

    def query_all_level_options(self, underlying_symbol, underlying_price, option_class, exercise_year=None,
                                exercise_month=None, has_A=None, has_MS=None):
        self._check_option_class(option_class, exercise_year, exercise_month)
        rid, text = self._option_chain(underlying_symbol)

        def take():
            chain = self._core.take_option_chain(rid).filter(option_class, exercise_year, exercise_month, None, None,
                                                             has_A, has_MS)
            return chain.levels(underlying_price, option_class)
        return self._symbol_list(rid, text, take, SymbolLevelList)

    def query_all_level_finance_options(self, underlying_symbol, underlying_price, option_class, nearbys, has_A=None):
        if underlying_symbol not in _FINANCE_UNDERLYINGS:
            raise Exception("不支持的标的合约")
        if option_class not in ['CALL', 'PUT']:
            raise Exception("option_class 参数错误，option_class 必须是 'CALL' 或者 'PUT'")
        nearbys = nearbys if isinstance(nearbys, list) else [nearbys]
        if underlying_symbol in _INDEX_OPTION_UNDERLYINGS:
            if any([i not in [0, 1, 2, 3, 4, 5] for i in nearbys]):
                raise Exception(f"股指期权标的为：{underlying_symbol}，exercise_date 参数应该是在 [0, 1, 2, 3, 4, 5] 之间。")
        elif any([i not in [0, 1, 2, 3] for i in nearbys]):
            raise Exception(f"ETF 期权标的为：{underlying_symbol}，exercise_date 参数应该是在 [0, 1, 2, 3] 之间。")
        rid, text = self._option_chain(underlying_symbol)

        def take():
            chain = self._core.take_option_chain(rid).filter(option_class, None, None, None, None, has_A, None,
                                                             [int(i) for i in nearbys])
            return chain.levels(underlying_price, option_class)
        return self._symbol_list(rid, text, take, SymbolLevelList)

    def _wait_frame(self, df, message):
        if not self._loop.is_running():
            self._wait_tasks([df.__dict__["_task"]], 30, message)
        return df

    def query_symbol_info(self, symbol):
        if isinstance(symbol, str):
            symbol_list = [symbol]
        else:
            if len(symbol) == 0:
                raise Exception("symbol 参数不能为空列表。")
            symbol_list = symbol
        if any([s == "" for s in symbol_list]):
            raise Exception(f"symbol 参数 {symbol} 中不能有空字符串。")
        return self._wait_frame(TqSymbolDataFrame(self, symbol_list),
                                f"获取 {symbol} 的行情信息超时，请检查客户端及网络是否正常")

    def query_option_greeks(self, symbol, v=None, r=0.025):
        symbol_list = [symbol] if isinstance(symbol, str) else symbol
        if len(symbol_list) <= 0 or any([s == "" or s is None for s in symbol_list]):
            raise Exception(f"symbol 参数 {symbol} 不能为空列表，以及不能有空字符串或者 None。")
        v_list = [v] if isinstance(v, float) else v
        if not (v_list is None or len(v_list) == len(symbol_list)):
            raise Exception(f"v 参数 {v} 数量与 symbol 参数 {symbol} 数量不同。")
        return self._wait_frame(TqOptionGreeksDataFrame(self, symbol_list, v_list=v_list, r=r),
                                f"获取 {symbol} 的行情信息超时，请检查客户端及网络是否正常")

    def query_symbol_settlement(self, symbol, days: int = 1, start_dt: datetime.date = None):
        if self._backtest:
            raise Exception("query_symbol_settlement 不支持回测模式。请在实盘模式先下载所需区间数据，再在回测中自行使用该 DataFrame。")
        if not (isinstance(symbol, (str, list))):
            raise Exception(f"symbol 参数类型 {type(symbol)} 错误。")
        if not (start_dt is None or isinstance(start_dt, datetime.date)):
            raise Exception(f"start_dt 参数类型 {type(start_dt)} 错误。")
        if not isinstance(days, int) or days < 1:
            raise Exception(f"days 参数 {days} 错误。")
        return self._wait_frame(TqMdSettlementDataFrame(self, symbol, days, start_dt),
                                "获取每日结算价信息超时，请检查客户端及网络是否正常")

    def query_symbol_ranking(self, symbol: str, ranking_type: str, days: int = 1, start_dt: datetime.date = None,
                             broker: str = None):
        if self._backtest:
            raise Exception("query_symbol_ranking 不支持回测模式。请在实盘模式先下载所需区间数据，再在回测中自行使用该 DataFrame。")
        if not isinstance(symbol, str) or symbol == "":
            raise Exception(f"symbol 参数应该填入有效的合约代码。")
        if ranking_type not in ['VOLUME', 'LONG', 'SHORT']:
            raise Exception(f"ranking_type 参数只支持以下值： 'VOLUME', 'LONG', 'SHORT'。")
        if not (start_dt is None or isinstance(start_dt, datetime.date)):
            raise Exception(f"start_dt 参数类型 {type(start_dt)} 错误。")
        if not (isinstance(days, int) or days <= 1):  # 原版的条件如此
            raise Exception(f"days 参数 {days} 错误。")
        if not (broker is None or isinstance(broker, str)):
            raise Exception(f"str 参数类型 {type(str)} 错误。")
        return self._wait_frame(TqSymbolRankingDataFrame(self, symbol, ranking_type, days, start_dt, broker),
                                f"获取 {symbol}, {ranking_type} 持仓排名信息信息超时，请检查客户端及网络是否正常")

    def query_edb_data(self, ids, start_dt, end_dt, align=None, fill=None):
        if self._backtest:
            raise Exception("query_edb_data 不支持回测模式。请在实盘模式先下载所需区间数据，再在回测中自行使用该 DataFrame。")
        if not isinstance(ids, list) or len(ids) == 0:
            raise Exception("ids 不能为空。")
        if not isinstance(start_dt, datetime.date) or not isinstance(end_dt, datetime.date):
            raise Exception("start_dt 和 end_dt 必须为 date 类型。")
        if start_dt > end_dt:
            raise Exception("start_dt 必须小于等于 end_dt。")
        if align not in (None, "day"):
            raise Exception(f"align 参数 {align} 错误，仅支持 None 或 'day'")
        if fill not in (None, "ffill", "bfill"):
            raise Exception(f"fill 参数 {fill} 错误，仅支持 None/'ffill'/'bfill'")
        return self._wait_frame(TqEdbIndexDataFrame(self, ids, start_dt, end_dt, align=align, fill=fill),
                                "获取 EDB 指标取值超时，请检查客户端及网络是否正常")

    def get_trading_calendar(self, start_dt, end_dt):
        if isinstance(start_dt, datetime.datetime):
            start_dt = start_dt.date()
        elif not isinstance(start_dt, datetime.date):
            raise Exception(f"start_dt 参数类型 {type(start_dt)} 错误, 只支持 datetime / date 类型，请检查是否正确")
        if isinstance(end_dt, datetime.datetime):
            end_dt = end_dt.date()
        elif not isinstance(end_dt, datetime.date):
            raise Exception(f"end_dt 参数类型 {type(end_dt)} 错误, 只支持 datetime / date 类型，请检查是否正确")
        first_date, latest_date = calendar._init_chinese_rest_days(self._core)
        if start_dt < first_date or end_dt > latest_date:
            raise Exception(f"交易日历可以处理的范围为 {first_date.strftime('%Y-%m-%d')} ～ "
                            f"{latest_date.strftime('%Y-%m-%d')}，请修改参数")
        return calendar._get_trading_calendar(self._core, start_dt, end_dt)

    def _business_time_ns(self):
        """回测业务时间随行情推进，等待期限仍用宿主时钟。"""
        if self._backtest is not None:
            return self._core.backtest_time()
        return int(self._core.now() * 1e9)

    def query_his_cont_quotes(self, symbol, n: int = 200):
        symbols = symbol if isinstance(symbol, list) else [symbol]
        if any([s == "" for s in symbols]):
            raise Exception("参数错误，合约代码不能为空字符串")
        if n <= 0:
            raise Exception(f"参数错误，n={n} 应该是大于等于 1 的整数")
        # 当前交易日往前 n*2+30 个自然日。
        end_dt = datetime.datetime.fromtimestamp(_trading_day(self._business_time_ns()) / 1e9, _CST)
        df = calendar._cont_calendar(self._core, (end_dt - datetime.timedelta(days=n * 2 + 30)).date(),
                                     end_dt.date(), symbols)
        df = df.loc[df._cst_date.le(end_dt), ['date'] + symbols]
        df = df.iloc[-n:]
        df.reset_index(inplace=True, drop=True)
        return df

    def get_kline_data_series(self, symbol, duration_seconds: int, start_dt, end_dt, adj_type=None):
        if duration_seconds <= 0 or duration_seconds > 86400 and duration_seconds % 86400 != 0:
            raise Exception("K线数据周期 %d 错误, 请检查K线数据周期值是否填写正确" % duration_seconds)
        return self._get_data_series("get_kline_data_series", symbol, duration_seconds, start_dt, end_dt, adj_type)

    def get_tick_data_series(self, symbol, start_dt, end_dt, adj_type=None):
        return self._get_data_series("get_tick_data_series", symbol, 0, start_dt, end_dt, adj_type)

    def _get_data_series(self, call_func, symbol_list, duration_seconds, start_dt, end_dt, adj_type=None):
        """等待的每一轮重新计时 30 秒（原版 `_get_data_series`）。"""
        if self._loop.is_running():
            raise Exception(f"不支持在协程中调用 {call_func} 接口")
        if not self._core.has_feature("tq_dl"):
            raise Exception(
                f"{call_func} 数据获取方式仅限专业版用户使用，如需购买专业版或者申请试用，请访问 https://www.shinnytech.com/tqsdk-buy/")
        if self._backtest:
            raise Exception(f"不支持在回测中调用 {call_func} 接口")
        dur_nano = duration_seconds * 1000000000
        symbol_list = symbol_list if isinstance(symbol_list, list) else [symbol_list]
        if len(symbol_list) != 1:
            raise Exception(f"{call_func} 数据获取方式暂不支持多合约请求")
        self._ensure_symbol(symbol_list)
        start_ns, end_ns = _user_range_nano(start_dt, end_dt)
        if adj_type not in [None, "F", "B"]:
            raise Exception("adj_type 参数只支持 None (不复权) ｜ 'F' (前复权) ｜ 'B' (后复权) ")
        message = f"{call_func} 获取数据 ({symbol_list, duration_seconds, start_dt, end_dt}) 超时，请检查客户端及网络是否正常。"
        symbol = symbol_list[0]
        end_ns += 1  # 结束时间那一行包含在结果里
        rid = self._core.begin_history(symbol, dur_nano, start_ns, end_ns)
        # 照原版：超时只抛出 TqTimeoutError，下载在后台继续（原版 DataSeries 的任务不取消）。
        self._wait_rounds(lambda: self._core.history_state(rid) == "pending", message)
        factors = None
        if adj_type and self.get_quote(symbol).ins_class in ["STOCK", "FUND"]:
            factors = self._core.begin_factors(symbol, start_ns, end_ns)
            self._wait_rounds(lambda: self._core.request_state(factors) == "pending", message)
            if self._core.request_state(factors) == "failed":
                self._core.cancel_history(rid)
                raise Exception(self._core.take_request_error(factors))
        if dur_nano:
            fields = ["open", "high", "low", "close", "volume", "open_oi", "close_oi"]
        else:  # 照原版 `DataSeries._get_data_cols`
            fields = ["last_price", "highest", "lowest", "average", "volume", "amount", "open_interest"]
            levels = 5 if symbol.split('.')[0] in {"SHFE", "SSE", "SZSE"} else 1
            for i in range(1, levels + 1):
                fields.extend(f"{x}{i}" for x in ["bid_price", "bid_volume", "ask_price", "ask_volume"])
        columns = self._core.take_history(rid, dur_nano == 0, fields, adj_type if factors is not None else None,
                                          factors)
        df = pd.DataFrame()
        if len(columns[0][1]) == 0:  # 范围内没有数据
            return df
        for name, values in columns:
            df[name] = values
        df["symbol"] = symbol
        df["duration"] = dur_nano
        return df

    def _wait_rounds(self, pending, message):
        while pending():
            if not self._wait_update(self._core.now() + 30, internal=True):
                raise TqTimeoutError(message)

    def get_trading_status(self, symbol: str):
        if symbol == "":
            raise Exception(f"get_trading_status 中合约代码不能为空字符串")
        if not self._core.has_feature('tq_trading_status'):
            raise Exception(f"您的账户不支持查看交易状态信息，需要购买后才能使用。升级网址：https://www.shinnytech.com/tqsdk-buy/")
        if self._backtest:
            raise Exception('回测不支持查看交易状态信息')
        ts = self._object(("trading_status", symbol), lambda: self._core.trading_status(symbol))
        # 照原版 `_handle_trading_status`：每次调用一个新任务，状态值出现后完成。
        object.__setattr__(ts, "_task", self.create_task(self._until(lambda: ts.trade_status != "", ts),
                                                         _caller_api=True))
        if not self._loop.is_running():
            self._wait_tasks([ts._task], 30, f"获取 {symbol} 的合约交易状态信息超时，请检查客户端及网络是否正常")
        return ts

    def _get_margin_rate(self, quote, direction: str, account) -> float:
        """每手保证金不是公开的 Quote 字段，取自核心的合约元数据（原版读 `quote.margin`）。"""
        def fallback():
            return _margin_rate(self._core.metadata_margin(quote.instrument_id), quote.volume_multiple,
                                quote.pre_settlement)
        if isinstance(account, TqSim):
            return fallback()
        index = self._select(account)
        symbol = quote.instrument_id
        cache_key = (index, symbol, direction)
        if cache_key in self._margin_rates:
            return self._margin_rates[cache_key]
        rid = self._core.begin_preview(index, symbol, direction)
        deadline = self._core.now() + 5
        while self._core.request_state(rid) == "pending":
            if not self._wait_update(deadline, internal=True):
                self._core.cancel_request(rid)  # 清理消息照发
                break
        state = self._core.request_state(rid)
        pre_margin = self._core.take_preview(rid) if state == "ready" else None
        if state == "failed":
            self._core.take_request_error(rid)
        if pre_margin is not None and pre_margin > 0.0:
            rate = self._margin_rates[cache_key] = _margin_rate(pre_margin, quote.volume_multiple,
                                                                quote.pre_settlement)
            return rate
        self._print(f"获取实盘合约{symbol}的保证金率失败，降级到使用 Quote 中的 margin 信息", "WARNING")
        return fallback()

    # ------------------------------------------------------------------
    # 变化查询

    def is_changing(self, obj, key=None) -> bool:
        if obj is None:
            return False
        # 照 Python 3.10.4，非列表的 key 包成单元素列表，假值按整体查询，不抛出异常。
        if not isinstance(key, list):
            key = [key] if key else []
        in_task = self._loop.is_running()
        if isinstance(obj, list):
            return any(self._is_obj_changing(o, key, in_task) for o in obj)
        return bool(self._is_obj_changing(obj, key, in_task))

    def _is_obj_changing(self, obj, key, in_task):
        try:
            if isinstance(obj, pd.DataFrame):
                # 带 key 查询整个 DataFrame 恒为 False（DataFrame 的 index 是行号）。
                if key:
                    return False
                found = self._serials.get(id(obj))
                if found is not None:
                    _, symbols, duration = found
                else:  # DataFrame 的副本：按第一行的各 symbol* 列和 duration 定位分区
                    if len(obj) == 0:
                        return False
                    symbols = [obj[k].iloc[0] for k in obj.keys() if k.startswith("symbol")]
                    duration = int(obj["duration"].iloc[0])
                return self._core.frame_changing([str(s) for s in symbols], duration, in_task)
            if isinstance(obj, pd.Series):  # DataFrame 的一行，照 Python `_is_obj_changing`
                # 标准单合约行只读三个定位值，旧行和副本同样取传入的行。
                # 列名或顺序变化（包括用户增加的 symbol* 列）时走完整解析。
                if (type(obj) is pd.Series and type(key) is list and len(key) == 1
                        and type(key[0]) is str and key[0] == "datetime"
                        and type(obj.index) is pd.Index and obj.dtype == object):
                    cols = tuple(obj.index)
                    if cols == _KLINE_COLUMNS and all(type(k) is str for k in cols):
                        values = obj.values
                        symbol = str(values[9])
                        row_id = int(values[1])
                        return self._core._row_datetime(symbol, int(values[10]), row_id, in_task)
                symbols = [str(v) for k, v in obj.items() if k.startswith("symbol")]
                id_columns = ["id" if i == 0 else f"id{i}" for i in range(len(symbols))]
                ids = [int(obj[c]) if c in obj.index else -1 for c in id_columns]
                keys = [str(k) for k in key if k in obj.index]  # 不在这一行字段中的 key 被跳过
                return self._core.row_changing(symbols, int(obj["duration"]), ids, keys, bool(key), in_task)
            if isinstance(obj, _Entity):
                if isinstance(obj._live, _Detached):  # 永不更新
                    return False
                return self._core.changing(obj._live, [str(k) for k in key], in_task)
            if isinstance(obj, _Group):  # 嵌套对象的任一字段，或其中给出的字段
                if isinstance(obj._parent._live, _Detached):
                    return False
                names = [f"{obj._group}.{k}" for k in key] if key else [obj._group]
                return self._core.changing(obj._parent._live, names, in_task)
            if isinstance(obj, Collection):
                if not key:
                    return self._core.collection_changing(obj._index, obj._kind, None, in_task)
                return any(self._core.collection_changing(obj._index, obj._kind, str(k), in_task) for k in key)
        except (KeyError, IndexError, ValueError, TypeError):
            return False
        # 其他对象照原版取 `obj["_path"]`：只有 KeyError、IndexError 当作 False，其余异常照原版抛出（列表里的 None
        # 抛出 TypeError）。
        try:
            obj["_path"]
        except (KeyError, IndexError):
            pass
        return False

    # ------------------------------------------------------------------
    # 调度

    def create_task(self, coro, _caller_api=False):
        return self._scheduler.create_task(coro, _caller_api)

    def _run_tasks(self):
        """运行已就绪的任务直到空闲。事件循环上的任务与核心里的任务状态机（目标持仓与追单任务）交替运行，直到两边都没有可做的事：状态机的动作会让事件循环上的任务就绪（通道投递、协程路径的
        下单），反之亦然（用户协程设置目标手数）。"""
        while True:
            self._scheduler.run_until_idle()
            if not self._drive_tasks():
                return

    def _drive_tasks(self):
        """执行任务状态机交出的动作，直到没有可做的事；返回是否做了事。需要结果的动作抛出的异常交给核心（照原版，
        它结束所在的任务），根任务的异常在这里抛出（照原版的调度器）。"""
        core, acted = self._core, False
        while True:
            action = core.task_action()
            if action is None:
                return acted
            acted = True
            kind, args = action[0], action[1:]
            ask = _TASK_ASKS.get(kind)
            if ask is not None:
                try:
                    reply = ask(self, *args)
                except Exception as e:
                    handle = id(e)
                    self._task_errors[handle] = e
                    reply = ("failed", handle)
                core.task_reply(*reply)
            else:
                _TASK_ACTS[kind](self, *args)

    def _task_price(self, task, direction):
        return "price", float(self._task_objects[task]._price(direction))

    def _task_random(self, low, high):
        return "random", random.randint(low, high)

    def _task_insert(self, index, symbol, direction, offset, volume, limit_price):
        order_id = "PYSDK_target_" + uuid.uuid4().hex
        self._insert_order(symbol, direction, offset, volume, limit_price, None, order_id, self._accounts[index], "",
                           True)
        return "inserted", order_id

    def _task_cancel(self, index, order_id):
        self.cancel_order(order_id, account=self._accounts[index])
        return "done", None

    def _task_quote(self, symbol):
        self._quote(symbol)

    def _task_warn(self, text):
        self._print(text, level="WARNING")

    def _task_traded(self, task, volume):
        self._task_objects[task]._trade_chan.send_nowait(volume)

    def _task_trade_objs(self, task, index, order_id, trade_ids):
        records = self.get_order(order_id, account=self._accounts[index]).trade_records
        for trade_id in trade_ids:
            self._task_objects[task]._trade_objs_chan.send_nowait(_entity_snapshot(records[trade_id]))

    def _task_snapshot(self, task, index, order_id):
        self._task_objects[task]._on_snapshot(self.get_order(order_id, account=self._accounts[index]))

    def _task_target_done(self, task, volume):
        self._task_objects[task]._target_volume_chan.send_nowait(volume)

    def _task_finished(self, task, kind, error, raise_it):
        obj = self._task_objects[task]
        if not hasattr(obj, "_finished"):  # 目标持仓任务等结束处理（exited）之后才移出
            del self._task_objects[task]
        exc = None
        if kind == "failed":
            exc = self._task_errors.pop(error) if isinstance(error, int) else Exception(error)
        obj._task._finish(kind, exc, raise_it)
        if raise_it:
            raise exc

    def _task_exited(self, task):
        self._task_objects.pop(task)._on_exit()

    def _close_tasks(self):
        """照原版 `TqBaseApi._close_tasks`：运行到空闲，取消根任务（事件循环上的与任务状态机里的），一直运行到它们都
        结束；期间的任务异常从 close 抛出。追单任务等下单任务的超时由定时器唤醒事件循环。"""
        scheduler = self._scheduler
        self._run_tasks()
        for task in list(scheduler._tasks):
            task.cancel()
        self._core.cancel_root_tasks()
        while True:
            # 根任务都结束后直接返回，不再运行到空闲（原版同样如此：之后再调用 wait_update 时事件循环已关闭）。
            self._drive_tasks()
            if not (scheduler._tasks or self._core.root_tasks_alive()):
                return
            timeout = self._core.task_timeout()
            timer = None if timeout is None else self._loop.call_later(timeout, self._loop.stop)
            try:
                scheduler._run_once()
            finally:
                if timer is not None:
                    timer.cancel()

    def register_update_notify(self, obj=None, chan=None):
        if chan is None:
            chan = TqChan(self, last_only=True)
        if not isinstance(obj, list):
            obj = [obj] if obj is not None else None
        self._update_chans.append((chan, obj))
        return chan

    def _notify(self, updated):
        """一轮绑定完成后向通道投递；被唤醒的任务在下一次 wait_update 开始时运行。通知表的新条目算作
        一次变化（原版的通知也是一包 diff）。"""
        # 常见情形只有内置的通知表监听，且这一轮没有新增通知。保留原通道，
        # 任务状态机仍在同一交付点收到本轮的 updated 与变化标志。
        if not self._notify_changed and len(self._update_chans) == 1:
            chan, objs = self._update_chans[0]
            if (type(chan) is TqChan and not chan._closed and type(objs) is list
                    and len(objs) == 1 and objs[0] is self._notify_table):
                self._core.tasks_round(self._core.round_changed(), updated)
                return
        alive = []
        for chan, objs in self._update_chans:
            if chan._closed:
                continue
            alive.append((chan, objs))
            if objs is _EVERY_ROUND:
                hit = updated
            elif objs is None:
                hit = self._core.round_changed() or self._notify_changed
            else:
                hit = any(self._notify_changed if o is self._notify_table else self._is_obj_changing(o, [], True)
                          for o in objs)
            if hit:
                chan.send_nowait(True)
        self._update_chans = alive
        # 任务状态机的通知：不带对象的通知、Quote 就绪的检查与行情时间的记录。
        self._core.tasks_round(self._core.round_changed() or self._notify_changed, updated)


_DEFAULT_PRINT = TqApi._print


def _entity_snapshot(obj):
    """业务对象去掉下划线开头的键之后的字典（原版 `InsertOrderTask` 的快照）。"""
    return {k: v for k, v in obj.items() if not k.startswith("_")}


# 任务状态机的动作：需要结果的与不需要结果的。
_TASK_ASKS = {"price": TqApi._task_price, "random": TqApi._task_random, "insert": TqApi._task_insert,
              "cancel": TqApi._task_cancel}
_TASK_ACTS = {"quote": TqApi._task_quote, "warn": TqApi._task_warn, "traded": TqApi._task_traded,
              "trade_objs": TqApi._task_trade_objs, "snapshot": TqApi._task_snapshot,
              "target_done": TqApi._task_target_done, "finished": TqApi._task_finished,
              "exited": TqApi._task_exited}
