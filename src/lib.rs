//! tqsdk_rs 的扩展模块 `tqsdk_rs._core`。只使用核心 crate 的公开接口。

mod changes;
mod frame;
mod project;
mod ptr;
mod query;
mod replay;

use std::collections::{BTreeMap, HashMap};
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pyo3::exceptions::{PyException, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use tqsdk_rs::component::auth::{AuthAccess, AuthRequest, Provider, ServiceKind};
use tqsdk_rs::component::sim::{SimEventCause, SimValue};
use tqsdk_rs::component::transport::{
    FixtureHttpExecutor, FixtureScript, FixtureTransport, IoRequest, Rejected, Transport,
    TransportEvent, VirtualClock,
};
use tqsdk_rs::component::{
    AdjustKind, BacktestSpec, CoreOptions, DividendTable, GraphqlRequest, HistoryCache,
    HistoryCacheFormat, HistoryCacheOptions, HttpQuery, MetadataMode, OfflineCase, PumpOutcome,
    RequestId, RequestState, Session, SessionOptions, SymbolFilter,
};
use tqsdk_rs::component::{
    ChaseSpec, InsertSpec, TargetPosSpec, TaskAction, TaskChannels, TaskClock, TaskError, TaskId,
    TaskOutcome, TaskPrice, TaskReply,
};
use tqsdk_rs::*;

use changes::Scope;
use frame::{AdjustContext, ColumnPin, DerivedPin, Frame, MultiWindow, Series, Window};
use project::Obj;

fn core_err(e: tqsdk_rs::Error) -> PyErr {
    match e {
        Error::InvalidRequest(m) => PyValueError::new_err(m),
        // 文案由 Python 侧换成原版的形式。
        Error::Authentication(m) => PyException::new_err(m),
        other => PyException::new_err(other.to_string()),
    }
}

/// 合约信息与行情权限的失败，文案照原版：合约不存在时是核心给出的"查询合约服务报错 …"，
/// 没有权限时照 `TqAuth._has_md_grants`。
fn md_err(e: tqsdk_rs::Error) -> PyErr {
    match e {
        Error::Rejected(m) => PyException::new_err(m),
        Error::PermissionDenied { target, .. } => PyException::new_err(format!(
            "您的账户不支持查看 {target} 的行情数据，需要购买后才能使用。升级网址：https://www.shinnytech.com/tqsdk-buy/"
        )),
        other => core_err(other),
    }
}

/// 交易权限的失败，文案照 `TqAuth._has_td_grants`；其余同 `core_err`。
fn td_err(e: tqsdk_rs::Error) -> PyErr {
    match e {
        Error::PermissionDenied { target, .. } => PyException::new_err(format!(
            "您的账户不支持交易 {target}，需要购买后才能使用。升级网址：https://www.shinnytech.com/tqsdk-buy/"
        )),
        other => core_err(other),
    }
}

fn sim_value(py: Python<'_>, value: SimValue) -> PyResult<Py<PyAny>> {
    Ok(match value {
        SimValue::F64(v) => v.into_pyobject(py)?.into_any().unbind(),
        SimValue::Bool(v) => v.into_pyobject(py)?.to_owned().into_any().unbind(),
        SimValue::I64(v) => v.into_pyobject(py)?.into_any().unbind(),
        SimValue::Str(v) => v.into_pyobject(py)?.into_any().unbind(),
    })
}

/// 模拟账户的记录投影成 Python 字典，键与顺序照 Python SimTrade。
fn sim_dict<'py>(
    py: Python<'py>,
    items: Vec<(&'static str, SimValue)>,
) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    for (key, value) in items {
        out.set_item(key, sim_value(py, value)?)?;
    }
    Ok(out)
}

fn parse<T: Copy>(table: &[(&str, T)], what: &str, value: &str) -> PyResult<T> {
    table
        .iter()
        .find(|(name, _)| *name == value)
        .map(|(_, v)| *v)
        .ok_or_else(|| PyValueError::new_err(format!("{what} 取值错误：{value}")))
}

const DIRECTIONS: &[(&str, Direction)] = &[("BUY", Direction::Buy), ("SELL", Direction::Sell)];
const OFFSETS: &[(&str, Offset)] = &[
    ("OPEN", Offset::Open),
    ("CLOSE", Offset::Close),
    ("CLOSETODAY", Offset::CloseToday),
];

fn task_price(price: &str) -> PyResult<TaskPrice> {
    parse(
        &[
            ("ACTIVE", TaskPrice::Active),
            ("PASSIVE", TaskPrice::Passive),
            ("CUSTOM", TaskPrice::Custom),
        ],
        "price",
        price,
    )
}

fn seconds_ns(seconds: f64) -> i64 {
    (seconds * 1e9) as i64
}

/// 任务的时钟：本机时间同 Python `time.time()`；单调时钟只用于任务自己的超时，起点是第一次
/// 读取的时刻。
fn task_clock() -> TaskClock {
    static ORIGIN: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let origin = *ORIGIN.get_or_init(Instant::now);
    let wall = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    TaskClock {
        wall_ns: wall.as_nanos() as i64,
        monotonic_ns: origin.elapsed().as_nanos() as i64,
    }
}

/// 复制绑定：`tqsdk_rs` 导入时按准入表选定后设置一次，之后新建的窗口都用它。
static COPY_BINDING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// 精确整数出口的窗口按 `exact()` 登记，其余按 `python_compat()`。
fn export_schema(exact: bool) -> ColumnExportSchema {
    match exact {
        true => ColumnExportSchema::exact(),
        false => ColumnExportSchema::python_compat(),
    }
}

fn copy_binding() -> bool {
    COPY_BINDING.load(std::sync::atomic::Ordering::Relaxed)
}

/// `tqsdk_rs` 导入时调用：`mode` 是 "pointer" 或 "copy"。
#[pyfunction]
fn _set_binding(py: Python<'_>, mode: &str) -> PyResult<()> {
    let copy = match mode {
        "pointer" => false,
        "copy" => true,
        _ => return Err(PyValueError::new_err(format!("未知的绑定路径 {mode}"))),
    };
    if copy {
        frame::copy_selftest(py)?;
    }
    COPY_BINDING.store(copy, std::sync::atomic::Ordering::Relaxed);
    Ok(())
}

/// 一个标量对象的稳定入口。Python 的 Quote、Account 等包装对象持有它（`tqsdk_rs.objs`）。
/// `frozen` 不为 None 时是退役对象：只读删除前最后一份已发布的值。
#[pyclass(frozen, module = "tqsdk_rs._core")]
pub struct LiveObject {
    live: Live,
    frozen: Option<Frozen>,
    /// 照原版：用户对字段的赋值，按赋值顺序。线上之后再给出这个键时被覆盖，见
    /// `Core::settle_overlays`。
    overlay: Mutex<Vec<(String, Obj)>>,
}

impl LiveObject {
    fn new(live: Live) -> Self {
        Self::with(live, None, Vec::new())
    }
    fn with(live: Live, frozen: Option<Frozen>, overlay: Vec<(String, Obj)>) -> Self {
        Self {
            live,
            frozen,
            overlay: Mutex::new(overlay),
        }
    }
    fn overlaid(&self, py: Python<'_>, name: &str) -> Option<Obj> {
        let overlay = self.overlay.lock().expect("不跨线程持有");
        overlay
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone_ref(py))
    }

    /// 核心中最近一次发布的值，不看用户的赋值。
    fn value(&self, py: Python<'_>, name: &str) -> PyResult<Option<Obj>> {
        if let Some(frozen) = &self.frozen {
            return Ok(match frozen {
                Frozen::Account(v) => project::account_field(py, v.value(), name),
                Frozen::Position(v) => project::position_field(py, v.value(), name),
                Frozen::Order(v) => project::order_field(py, v.value(), true, name),
                Frozen::Trade(v) => project::trade_field(py, v.value(), true, name),
                Frozen::ExchangeRisk(v) => project::risk_rule_field(py, v.value(), name),
                Frozen::SymbolRisk(v) => project::risk_data_field(py, v.value(), name),
            });
        }
        Ok(match &self.live {
            Live::Quote(r) => match QuoteField::from_name(name) {
                Some(field) => Some(r.with(|q| project::quote_field(py, q, field))?),
                None => None,
            },
            Live::Account(r) => r.with(|a| project::account_field(py, a, name)),
            Live::Position(r) => r.with(|p| project::position_field(py, p, name)),
            Live::Order(r) => {
                let present = r.is_present();
                r.with(|o| project::order_field(py, o, present, name))
            }
            Live::Trade(r) => {
                let present = r.is_present();
                r.with(|t| project::trade_field(py, t, present, name))
            }
            Live::ExchangeRisk(r) => r.with(|x| project::risk_rule_field(py, x, name)),
            Live::SymbolRisk(r) => r.with(|x| project::risk_data_field(py, x, name)),
            Live::TradingStatus(r) => {
                let present = r.is_present();
                r.with(|x| project::trading_status_field(py, x, present, name))
            }
        })
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Live {
    Quote(LiveRef<Quote>),
    Account(LiveRef<Account>),
    Position(LiveRef<Position>),
    Order(LiveRef<Order>),
    Trade(LiveRef<Trade>),
    ExchangeRisk(LiveRef<ExchangeRiskRule>),
    SymbolRisk(LiveRef<SymbolRiskState>),
    TradingStatus(LiveRef<TradingStatus>),
}

impl Live {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Live::Quote(_) => "quote",
            Live::Account(_) => "account",
            Live::Position(_) => "position",
            Live::Order(_) => "order",
            Live::Trade(_) => "trade",
            Live::ExchangeRisk(_) => "risk_rule",
            Live::SymbolRisk(_) => "risk_data",
            Live::TradingStatus(_) => "trading_status",
        }
    }

    /// 本轮线上给出了这个键（已建模的字段或未建模的键）。
    fn written(&self, pulse: &DataPulse, name: &str) -> bool {
        fn check<T: LiveModel>(r: &LiveRef<T>, pulse: &DataPulse, name: &str) -> bool {
            match T::field_named(name) {
                Some(field) => pulse.field_written(r, field),
                None => pulse.extra_written(r, name),
            }
        }
        match self {
            Live::Quote(r) => check(r, pulse, name),
            Live::Account(r) => check(r, pulse, name),
            Live::Position(r) => check(r, pulse, name),
            Live::Order(r) => check(r, pulse, name),
            Live::Trade(r) => check(r, pulse, name),
            Live::ExchangeRisk(r) => check(r, pulse, name),
            Live::SymbolRisk(r) => check(r, pulse, name),
            Live::TradingStatus(r) => check(r, pulse, name),
        }
    }

    /// 集合成员的（账户，键）；Quote 与 TradingStatus 不是集合成员。
    pub(crate) fn member(&self) -> Option<(AccountKey, String)> {
        fn read<T: SetMember>(r: &LiveRef<T>) -> (AccountKey, String) {
            r.with(|v| {
                let (a, k) = v.member_of();
                (a.clone(), k)
            })
        }
        Some(match self {
            Live::Position(r) => read(r),
            Live::Order(r) => read(r),
            Live::Trade(r) => read(r),
            Live::ExchangeRisk(r) => read(r),
            Live::SymbolRisk(r) => read(r),
            _ => return None,
        })
    }

    fn extra_fields(&self) -> Vec<(String, ExtraValue)> {
        fn read<T: LiveModel>(r: &LiveRef<T>) -> Vec<(String, ExtraValue)> {
            r.extra_fields()
        }
        match self {
            Live::Quote(r) => read(r),
            Live::Account(r) => read(r),
            Live::Position(r) => read(r),
            Live::Order(r) => read(r),
            Live::Trade(r) => read(r),
            _ => Vec::new(),
        }
    }
}

/// 退役对象的固定内容。
#[derive(Clone)]
pub(crate) enum Frozen {
    Account(VersionRef<Account>),
    Position(VersionRef<Position>),
    Order(VersionRef<Order>),
    Trade(VersionRef<Trade>),
    ExchangeRisk(VersionRef<ExchangeRiskRule>),
    SymbolRisk(VersionRef<SymbolRiskState>),
}

impl Frozen {
    fn extra_fields(&self) -> Vec<(String, ExtraValue)> {
        match self {
            Frozen::Account(v) => v.extra_fields(),
            Frozen::Position(v) => v.extra_fields(),
            Frozen::Order(v) => v.extra_fields(),
            Frozen::Trade(v) => v.extra_fields(),
            _ => Vec::new(),
        }
    }
}

fn extra_value(py: Python<'_>, v: &ExtraValue) -> PyResult<Obj> {
    Ok(match v {
        ExtraValue::Int(x) => x.into_pyobject(py)?.into_any().unbind(),
        ExtraValue::Float(x) => x.into_pyobject(py)?.into_any().unbind(),
        ExtraValue::Str(x) => x.into_pyobject(py)?.into_any().unbind(),
        ExtraValue::Bool(x) => x.into_pyobject(py)?.to_owned().into_any().unbind(),
        // 对象是 Entity 那样的映射，数组是列表（原版 `_merge_diff`）。
        ExtraValue::Json(text) => py
            .import("tqsdk_rs.objs")?
            .getattr("_from_json")?
            .call1((text.as_str(),))?
            .unbind(),
    })
}

#[pymethods]
impl LiveObject {
    /// 字段的当前值：用户赋过值时是赋的值，否则是核心中的值；不是该对象的字段时返回 None。
    fn _get(&self, py: Python<'_>, name: &str) -> PyResult<Option<Obj>> {
        match self.overlaid(py, name) {
            Some(v) => Ok(Some(v)),
            None => self.value(py, name),
        }
    }

    /// 附加字段：（键，值），按线上首次出现的顺序。
    fn _extras(&self, py: Python<'_>) -> PyResult<Vec<(String, Obj)>> {
        let fields = match &self.frozen {
            Some(f) => f.extra_fields(),
            None => self.live.extra_fields(),
        };
        fields
            .iter()
            .map(|(k, v)| Ok((k.clone(), extra_value(py, v)?)))
            .collect()
    }

    fn _retired(&self) -> bool {
        self.frozen.is_some()
    }

    fn __hash__(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        self.live.hash(&mut h);
        self.frozen.is_some().hash(&mut h);
        h.finish()
    }

    fn __eq__(&self, other: &LiveObject) -> bool {
        self.live == other.live && self.frozen.is_none() && other.frozen.is_none()
    }

    fn _field_deleted(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        if matches!(self.live, Live::ExchangeRisk(_) | Live::SymbolRisk(_)) {
            return Ok(self._get(py, name)?.is_none());
        }
        let Some(field) = OrderField::from_name(name) else {
            return Ok(false);
        };
        let deleted = match (&self.frozen, &self.live) {
            (Some(Frozen::Order(v)), _) => v.value().field_deleted(field),
            (None, Live::Order(r)) => r.with(|o| o.field_deleted(field)),
            _ => false,
        };
        Ok(deleted
            && !self
                .overlay
                .lock()
                .expect("overlay")
                .iter()
                .any(|(k, _)| k == name))
    }

    fn _keys(&self) -> Vec<&'static str> {
        project::keys(self.live.kind())
    }

    fn _present(&self) -> bool {
        if self.frozen.is_some() {
            return true;
        }
        match &self.live {
            Live::Quote(r) => r.is_present(),
            Live::Account(r) => r.is_present(),
            Live::Position(r) => r.is_present(),
            Live::Order(r) => r.is_present(),
            Live::Trade(r) => r.is_present(),
            Live::ExchangeRisk(r) => r.is_present(),
            Live::SymbolRisk(r) => r.is_present(),
            Live::TradingStatus(r) => r.is_present(),
        }
    }

    fn _kind(&self) -> &'static str {
        self.live.kind()
    }
}

/// 一个会话：离线回放时用 FixtureTransport 与它的虚拟时钟，否则用 YawcTransport。
/// 只能在创建它的线程使用。
#[pyclass(unsendable, module = "tqsdk_rs._core")]
pub struct Core {
    session: Session,
    /// 按最终构造的会话判断。虚拟时钟和回测模式彼此独立。
    is_backtest: bool,
    /// 上次联网回测的 pump 在等输入。只在下一次读入时允许传输线程执行 Python 唤醒。
    awaiting_input: bool,
    /// 离线回放的虚拟时钟；联网时为 None。
    clock: Option<VirtualClock>,
    accounts: Vec<AccountKey>,
    /// 最近一次成功交付的发布。
    last: Option<DataPulse>,
    /// 核心已发布、绑定尚未完成的一轮。
    pending: Option<DataPulse>,
    /// 活 DataFrame 的窗口，键是交给 Python 的窗口号。
    windows: BTreeMap<u64, Window>,
    /// 多合约活 DataFrame 的窗口，与 `windows` 共用窗口号。
    multis: BTreeMap<u64, MultiWindow>,
    /// 多合约视图（各合约，周期秒）→ 最近一轮业务更新追加的主合约行号范围。
    multi_appended: HashMap<(Vec<String>, i64), std::ops::Range<i64>>,
    /// 复权：合约 → 除权表，第一次需要时生成、之后不更新；合约 → 后复权累计因子。
    dividends: HashMap<String, DividendTable>,
    back_factors: HashMap<String, f64>,
    next_window: u64,
    /// 测试用的失败注入：下一次绑定在绑定完第 n 个列出的窗口之后、确认之前失败。
    fail_bind_at: Option<usize>,
    /// PyChangeWindow 的同步范围与异步范围。
    sync_scope: Scope,
    /// 外部等待的同步、异步范围相同，直接共享 sync_scope；内部等待才分开存储。
    async_scope: Option<Scope>,
    /// 各对象在上一次交付时是否存在（身份字段的变化判断，见 changes.rs）。
    presence: HashMap<Live, bool>,
    /// 各委托在上一次交付时是否已结束（Python 的 status 只有 ALIVE、FINISHED 两种，见 changes.rs）。
    finished: HashMap<Live, bool>,
    /// 各交易对象最近一次存在时的版本：对象被删除时据此生成退役对象。
    latest: HashMap<Live, Frozen>,
    /// 最近一轮被删除的对象与它的退役版本，Python 取走后换掉包装对象的入口。
    retired: Vec<(Live, Frozen)>,
    /// 有用户赋值的对象，每轮发布后核对。
    overlaid: Vec<Py<LiveObject>>,
    /// 最近一轮发布的服务端通知（来源账户的序号，行情为 None）。
    notifies: Vec<(Option<usize>, Arc<Notify>)>,
    /// 历史磁盘缓存，第一次调用历史入口时打开。
    history_cache: Option<HistoryCache>,
    history_options: HistoryCacheOptions,
    /// 交给 Python 的请求号（Python 的 int）与核心 RequestId 的对应。
    py_ids: HashMap<RequestId, u64>,
    core_ids: HashMap<u64, RequestId>,
    /// 离线回放的传输（测试读取出站消息）。
    fixture: Option<SharedFixture>,
}

/// `take_notifies` 的一项：（来源账户的序号，行情为 None；通知 id；字段字典）。
type NotifyEntry<'py> = (Option<usize>, String, Bound<'py, PyDict>);

/// 一次性交易凭证。`wire()` 给出 Python 风控规则的 pack 字典所需的字段。
#[pyclass(unsendable, module = "tqsdk_rs._core")]
pub struct Prepared(Option<PreparedTrade>);

#[pymethods]
impl Prepared {
    /// 照原版的 pack 字典（不含 account_key，由 Python 加上）。
    fn wire<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let prepared = self
            .0
            .as_ref()
            .ok_or_else(|| PyValueError::new_err("交易凭证已经用过"))?;
        let w = prepared.wire();
        let d = PyDict::new(py);
        d.set_item("aid", w.aid)?;
        d.set_item("user_id", &w.user_id)?;
        d.set_item("order_id", w.order_id.as_str())?;
        if w.aid == "insert_order" {
            let symbol = w.symbol.as_ref().expect("下单总有合约");
            d.set_item("exchange_id", symbol.exchange_id())?;
            d.set_item("instrument_id", symbol.instrument_id())?;
            d.set_item("direction", project::direction(w.direction.expect("下单")))?;
            d.set_item("offset", project::offset(w.offset.expect("下单")))?;
            d.set_item("volume", w.volume)?;
            if w.is_swap_order {
                d.set_item("is_swap_order", true)?;
            }
            if let Some(leg2) = w.offset_leg2 {
                d.set_item("offset_leg2", project::offset(leg2))?;
            }
            d.set_item(
                "price_type",
                project::price_type(w.price_type.expect("下单")),
            )?;
            if let Some(price) = w.limit_price {
                d.set_item("limit_price", price)?;
            }
            d.set_item(
                "time_condition",
                project::time_condition(w.time_condition.expect("下单")),
            )?;
            d.set_item(
                "volume_condition",
                project::volume_condition(w.volume_condition.expect("下单")),
            )?;
        }
        Ok(d)
    }

    /// 放弃这份凭证（风控规则拒绝或回调抛出异常时）。
    fn abort(&mut self) {
        self.0 = None;
    }
}

/// 一次设置风控规则的请求，供 `risk_applied` 判断完成。
#[pyclass(frozen, module = "tqsdk_rs._core")]
pub struct RiskUpdate(usize, ExchangeRiskUpdate);

/// Python 的账户描述字典 → TradingAccount。
fn account_of(d: &Bound<'_, PyDict>) -> PyResult<TradingAccount> {
    let get = |k: &str| -> PyResult<Option<Bound<'_, PyAny>>> { d.get_item(k) };
    let text = |k: &str| -> PyResult<Option<String>> {
        match get(k)? {
            Some(v) if !v.is_none() => Ok(Some(v.extract()?)),
            _ => Ok(None),
        }
    };
    let kind: String = text("kind")?.unwrap_or_default();
    let account = match kind.as_str() {
        "sim" => TradingAccount::local_sim_with(
            text("account_id")?.unwrap_or_else(|| "TQSIM".into()),
            get("init_balance")?.map_or(Ok(10_000_000.0), |v| v.extract())?,
        ),
        "broker" => {
            let mut a = TradingAccount::broker(
                text("broker_id")?.unwrap_or_default(),
                text("account_id")?.unwrap_or_default(),
                SecretString::new(text("password")?.unwrap_or_default()),
            )
            .map_err(core_err)?;
            if let (Some(b), Some(u)) = (text("front_broker")?, text("front_url")?) {
                a = a.with_front(b, u).map_err(core_err)?;
            }
            if let Some(url) = text("td_url")? {
                a = a.with_td_url(url).map_err(core_err)?;
            }
            let sm: bool = get("sm")?.map_or(Ok(false), |v| v.extract())?;
            a = a.with_sm(sm).map_err(core_err)?;
            if get("read_only")?.map_or(Ok(false), |v| v.extract::<bool>())? {
                a = a.read_only().map_err(core_err)?;
            }
            let mac_address = text("mac_address")?;
            if let Some(callback) = get("client_info_provider")? {
                let callback = callback.unbind();
                a.with_client_info_provider(move || {
                    Python::attach(|py| {
                        let result = callback
                            .call0(py)
                            .map_err(|_| Error::Authentication("客户端信息采集失败".into()))?;
                        let (app, system): (String, String) = result.extract(py).map_err(|_| {
                            Error::InvalidRequest(
                                "提供者应返回 (app_id, system_info) 字符串对".into(),
                            )
                        })?;
                        Ok(ClientInfo {
                            mac_address: mac_address.clone(),
                            app_id: Some(app),
                            system_info: Some(system),
                        })
                    })
                })
            } else {
                a.with_client_info(ClientInfo {
                    mac_address,
                    ..Default::default()
                })
            }
        }
        "kq" => {
            let number: Option<u8> = match get("number")? {
                Some(v) if !v.is_none() => Some(v.extract()?),
                _ => None,
            };
            let a = match number {
                Some(n) => TradingAccount::kq_sim_numbered(n).map_err(core_err)?,
                None => TradingAccount::kq_sim(),
            };
            match text("td_url")? {
                Some(url) => a.with_td_url(url),
                None => Ok(a),
            }
        }
        other => return Err(PyValueError::new_err(format!("未知的账户类型 {other}"))),
    };
    account.map_err(core_err)
}

/// 离线回放时报告的行情地址与交易地址（连接提示里出现）。
const FIXTURE_ENDPOINT: &str = "ws://fixture/md";
const FIXTURE_TD_ENDPOINT: &str = "ws://fixture/td";

fn adjust_kind(adj_type: Option<&str>) -> Option<AdjustKind> {
    match adj_type? {
        "F" => Some(AdjustKind::Forward),
        _ => Some(AdjustKind::Back),
    }
}

fn symbol(s: &str) -> PyResult<Symbol> {
    Symbol::new(s).map_err(core_err)
}

/// 原版 `ins_class` 的取值；未建模的值原样传给服务端。
fn class_of(c: &str) -> InstrumentClass {
    match c {
        "FUTURE" => InstrumentClass::Future,
        "OPTION" => InstrumentClass::Option,
        "COMBINE" => InstrumentClass::Combine,
        "FUTURE_COMBINE" => InstrumentClass::FutureCombine,
        "CONT" => InstrumentClass::Cont,
        "INDEX" => InstrumentClass::Index,
        "STOCK" => InstrumentClass::Stock,
        "FUND" => InstrumentClass::Fund,
        "FUTURE_OPTION" => InstrumentClass::FutureOption,
        other => InstrumentClass::Other(other.to_owned()),
    }
}

fn day(v: i32) -> PyResult<TradingDay> {
    TradingDay::try_from(v).map_err(core_err)
}

/// 回放传输的共享句柄：会话持有一份，`Core` 持有一份，供测试读取出站消息（`_sent`）。
#[derive(Clone)]
struct SharedFixture(Arc<Mutex<FixtureTransport>>);

impl Transport for SharedFixture {
    type Next<'a> = Pin<Box<dyn Future<Output = Result<Option<TransportEvent>>> + Send + 'a>>;
    fn submit(&mut self, request: IoRequest) -> std::result::Result<(), Rejected<IoRequest>> {
        self.0.lock().expect("锁未被毒化").submit(request)
    }
    fn next_event(&mut self) -> Self::Next<'_> {
        let inner = self.0.clone();
        Box::pin(poll_fn(move |cx| {
            let mut t = inner.lock().expect("锁未被毒化");
            let mut next = t.next_event();
            Pin::new(&mut next).poll(cx)
        }))
    }
}

/// 数据下载器的一行：主合约的 datetime，各合约的值列表（副合约没有对应行时为 None）。
type DownloadRow = (i64, Vec<Option<Vec<Py<PyAny>>>>);

#[pymethods]
impl Core {
    /// 只做本地校验和登记，不联网。`accounts` 是各账户的描述（字典的 `kind` 为 sim、broker、kq，
    /// 字段见 `account_of`），顺序就是 fixture 的 `trade:<序号>`；`login` 是快期账户（账号，密码），没有 fixture
    /// 时必须给出；`td_url` 是会话级的交易地址。`deterministic` 对应 `TQSDK_RUN_TEST`。
    /// `options` 只供测试调整导出相关的预算：`export_headroom_rows`、`max_retired_bytes`、`block_rows`。
    #[new]
    /// `http_urls` 覆盖五个 HTTP 地址与交易状态地址（键 settlement、ranking、edb、holidays、cont_table、
    /// trading_status）；`history_cache` 是（`native` 或 `python`，目录或 None）。
    /// `backtest` 是回测的起止（纳秒）。`offline` 是本地快照目录。
    #[pyo3(signature = (nonce, accounts, fixture=None, login=None, md_url=None, td_url=None, auth_url=None, options=None, deterministic=false, http_urls=None, history_cache=None, backtest=None, offline=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        nonce: &str,
        accounts: Vec<Bound<'_, PyDict>>,
        fixture: Option<&str>,
        login: Option<(String, String)>,
        md_url: Option<&str>,
        td_url: Option<&str>,
        auth_url: Option<String>,
        options: Option<&Bound<'_, PyDict>>,
        deterministic: bool,
        http_urls: Option<HashMap<String, String>>,
        history_cache: Option<(String, Option<String>)>,
        backtest: Option<(i64, i64)>,
        offline: Option<&str>,
    ) -> PyResult<Self> {
        let mut options_ = CoreOptions {
            session_nonce: nonce.to_owned(),
            sim_deterministic: deterministic,
            compat_queries: true, // Python 兼容入口
            backtest: backtest
                .map(|(start, end)| BacktestSpec::from_instants(start, end))
                .transpose()
                .map_err(core_err)?,
            ..CoreOptions::default()
        };
        let mut status_url = None;
        for (key, url) in http_urls.unwrap_or_default() {
            let e = &mut options_.http_endpoints;
            match key.as_str() {
                "settlement" => e.settlement = url,
                "ranking" => e.ranking = url,
                "edb" => e.edb = url,
                "holidays" => e.holidays = url,
                "cont_table" => e.continuous_table = url,
                "stock_dividend" => e.stock_dividend = url,
                "trading_status" => status_url = Some(url),
                other => return Err(PyValueError::new_err(format!("未知的地址 {other}"))),
            }
        }
        let history_options = HistoryCacheOptions {
            format: match history_cache.as_ref().map(|(f, _)| f.as_str()) {
                None | Some("native") => HistoryCacheFormat::Native,
                Some("python") => HistoryCacheFormat::PythonCompat,
                Some(other) => {
                    return Err(PyValueError::new_err(format!(
                        "TQSDK3_HISTORY_CACHE 只能是 native 或 python：{other}"
                    )));
                }
            },
            dir: history_cache
                .and_then(|(_, d)| d)
                .map(std::path::PathBuf::from),
            lock_timeout: None,
        };
        if let Some(options) = options {
            for (key, value) in options.iter() {
                let value: usize = value.extract()?;
                match key.extract::<String>()?.as_str() {
                    "export_headroom_rows" => options_.export_headroom_rows = value,
                    "max_retired_bytes" => options_.max_retired_bytes = value,
                    "block_rows" => options_.block_rows = value,
                    "max_backtest_batch_rows" => options_.max_backtest_batch_rows = value,
                    other => return Err(PyValueError::new_err(format!("未知的核心选项 {other}"))),
                }
            }
        }
        let accounts = accounts
            .iter()
            .map(account_of)
            .collect::<PyResult<Vec<_>>>()?;
        let mut fixture_handle = None;
        let (session, clock) = match (fixture, offline) {
            (Some(_), Some(_)) => {
                return Err(PyValueError::new_err("fixture 与离线快照不能同时给出"));
            }
            (None, Some(path)) => {
                let start = options_
                    .backtest
                    .as_ref()
                    .map(|s| s.start_ns)
                    .ok_or_else(|| {
                        PyValueError::new_err("离线快照只用于回测（TqBacktest 的 source）")
                    })?;
                let case = OfflineCase::open(path).map_err(core_err)?;
                let clock = VirtualClock::new(start);
                let provider = Provider::new(|_: AuthRequest| async {
                    Ok(AuthAccess::anonymous(FIXTURE_ENDPOINT.parse()?))
                });
                let mut options =
                    SessionOptions::new(ConnectOptions::new(AuthSource::Provider(provider)));
                options.core = options_;
                options.clock = Some(clock.clone());
                options.status_endpoint = status_url;
                let session =
                    Session::offline(options, &accounts, Arc::new(case)).map_err(core_err)?;
                (session, Some(clock))
            }
            (Some(path), None) => {
                let bytes = std::fs::read(path)
                    .map_err(|e| PyException::new_err(format!("无法读取 fixture {path}：{e}")))?;
                let mut script = FixtureScript::parse(&bytes).map_err(core_err)?;
                let base = std::path::Path::new(path)
                    .parent()
                    .and_then(|p| p.parent())
                    .map(std::path::Path::to_path_buf)
                    .unwrap_or_default();
                script.load_history(&base).map_err(core_err)?;
                options_.metadata_mode = if script.assume_metadata() {
                    MetadataMode::Assume
                } else {
                    MetadataMode::Query
                };
                // 授权结果里的权限会写入核心，所以脚本头的权限由 Provider 给出。
                let rights = script.rights().clone();
                let auth_id = script.auth_id().map(SecretString::new);
                options_.sim_deterministic = true; // fixture 回放默认确定性
                let http = FixtureHttpExecutor::new(
                    script.http_steps(),
                    options_.http_endpoints.clone(),
                    base,
                );
                let transport = FixtureTransport::from_script(script).map_err(core_err)?;
                let clock = transport.clock();
                let transport = SharedFixture(Arc::new(Mutex::new(transport)));
                fixture_handle = Some(transport.clone());
                let provider = Provider::new(move |request: AuthRequest| {
                    let rights = rights.clone();
                    let endpoint = match request.service {
                        ServiceKind::Trade => FIXTURE_TD_ENDPOINT,
                        _ => FIXTURE_ENDPOINT,
                    };
                    async move {
                        let mut access = AuthAccess::anonymous(endpoint.parse()?);
                        access.rights = rights;
                        Ok(access)
                    }
                });
                let mut options =
                    SessionOptions::new(ConnectOptions::new(AuthSource::Provider(provider)));
                options.core = options_;
                options.clock = Some(clock.clone());
                options.backoff_seed = Some(1);
                options.http_executor = Some(Arc::new(http));
                options.status_endpoint = status_url;
                let mut session =
                    Session::with_transport(options, &accounts, transport).map_err(core_err)?;
                if let Some(id) = auth_id {
                    session.core_mut().set_auth_id(id);
                }
                (session, Some(clock))
            }
            (None, None) => {
                let (user, password) =
                    login.ok_or_else(|| PyValueError::new_err("联网时必须给出 login"))?;
                let access = Access::UserPassword {
                    user,
                    password: SecretString::new(password),
                };
                let mut connect = ConnectOptions::new(AuthSource::Login(access));
                if let Some(url) = md_url {
                    connect.endpoints.market = Some(url.parse().map_err(core_err)?);
                }
                if let Some(url) = td_url {
                    connect.endpoints.trading = Some(url.parse().map_err(core_err)?);
                }
                let mut options = SessionOptions::new(connect);
                options.auth.backtest = options_.backtest.is_some();
                options.core = options_;
                options.auth.auth_url = auth_url;
                options.status_endpoint = status_url;
                (Session::new(options, &accounts).map_err(core_err)?, None)
            }
        };
        Ok(Self {
            is_backtest: session.core().backtest_status().is_ok(),
            awaiting_input: false,
            session,
            clock,
            accounts: accounts.iter().map(|a| a.key().clone()).collect(),
            last: None,
            pending: None,
            windows: BTreeMap::new(),
            multis: BTreeMap::new(),
            multi_appended: HashMap::new(),
            dividends: HashMap::new(),
            back_factors: HashMap::new(),
            next_window: 0,
            fail_bind_at: None,
            sync_scope: Scope::default(),
            async_scope: None,
            presence: HashMap::new(),
            finished: HashMap::new(),
            latest: HashMap::new(),
            retired: Vec::new(),
            overlaid: Vec::new(),
            notifies: Vec::new(),
            history_cache: None,
            history_options,
            fixture: fixture_handle,
            py_ids: HashMap::new(),
            core_ids: HashMap::new(),
        })
    }

    /// 当前墙钟，epoch 秒：离线回放时是虚拟时钟。
    fn now(&self) -> f64 {
        match &self.clock {
            Some(clock) => clock.now().wall_ns as f64 / 1e9,
            None => SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0.0, |d| d.as_secs_f64()),
        }
    }

    fn offline(&self) -> bool {
        self.clock.is_some()
    }
    /// 回测的阶段（preparing、running、finalizing、finished、failed）；不是回测时为 None。
    fn backtest_phase(&self) -> Option<&'static str> {
        use tqsdk_rs::component::BacktestPhase;
        self.session
            .core()
            .backtest_status()
            .ok()
            .map(|s| match s.phase {
                BacktestPhase::Preparing => "preparing",
                BacktestPhase::Running => "running",
                BacktestPhase::Finalizing => "finalizing",
                BacktestPhase::Finished => "finished",
                _ => "failed",
            })
    }
    /// 已发布的回测当前时间（纳秒）；不是回测时为 None。
    fn backtest_time(&self) -> Option<i64> {
        self.session
            .core()
            .backtest_status()
            .ok()
            .map(|s| s.current_ns)
    }

    /// 全部来源和账户都已就绪。
    fn ready(&self) -> bool {
        self.session.ready()
    }

    fn describe_pending(&self) -> String {
        self.session.describe_pending()
    }

    /// 来源当前使用的地址（不含凭据），用于连接提示。`account` 为 None 是行情来源，−1 是
    /// 交易状态来源。
    #[pyo3(signature = (account=None))]
    fn endpoint(&self, account: Option<isize>) -> PyResult<Option<String>> {
        let source = match account {
            Some(-1) => ConnectionSource::TradingStatus,
            other => self.source_of(other.map(|i| i as usize))?,
        };
        Ok(self.session.endpoint(&source))
    }

    /// 后台收到输入、授权完成或定时器到期时，在后台线程调用 `callback()`。
    fn set_waker(&mut self, callback: Py<PyAny>) {
        self.session.set_waker(Arc::new(move || {
            Python::attach(|py| {
                // 事件循环已经关闭时 call_soon_threadsafe 抛出异常；会话随后也会关闭。
                let _ = callback.call0(py);
            })
        }));
    }

    /// 取走连接事件：（来源账户的序号，行情为 None，交易状态为 −1；种类；是否重试）。种类是 connecting、
    /// authenticating、reconnected、disconnected、backing_off、ready、closed。
    fn take_connection_events(&mut self) -> Vec<(Option<isize>, &'static str, bool)> {
        let events = self.session.core_mut().take_connection_events();
        events
            .into_iter()
            .map(|(source, event)| {
                let index = match &source {
                    ConnectionSource::Trade(key) => self
                        .accounts
                        .iter()
                        .position(|k| k == key)
                        .map(|i| i as isize),
                    ConnectionSource::TradingStatus => Some(-1),
                    _ => None,
                };
                let (kind, retrying) = match event {
                    ConnectionEvent::Connecting => ("connecting", false),
                    ConnectionEvent::Authenticating => ("authenticating", false),
                    ConnectionEvent::Reconnected => ("reconnected", false),
                    ConnectionEvent::Disconnected { retrying } => ("disconnected", retrying),
                    ConnectionEvent::BackingOff { .. } => ("backing_off", true),
                    ConnectionEvent::Ready => ("ready", false),
                    _ => ("closed", false),
                };
                (index, kind, retrying)
            })
            .collect()
    }

    fn quote(&mut self, s: &str) -> PyResult<LiveObject> {
        let r = self
            .session
            .core_mut()
            .quote(&symbol(s)?)
            .map_err(core_err)?;
        Ok(LiveObject::new(Live::Quote(r)))
    }

    fn account(&mut self, i: usize, currency: &str) -> PyResult<LiveObject> {
        let key = self.key(i)?;
        let r = self
            .session
            .core_mut()
            .account(&key, currency)
            .map_err(core_err)?;
        Ok(LiveObject::new(Live::Account(r)))
    }

    fn position(&mut self, i: usize, s: &str) -> PyResult<LiveObject> {
        let key = self.key(i)?;
        let r = self
            .session
            .core_mut()
            .position(&key, &symbol(s)?)
            .map_err(core_err)?;
        Ok(LiveObject::new(Live::Position(r)))
    }

    fn order(&mut self, i: usize, id: &str) -> PyResult<LiveObject> {
        let key = self.key(i)?;
        let r = self
            .session
            .core_mut()
            .order(&key, &OrderId::from(id))
            .map_err(core_err)?;
        Ok(LiveObject::new(Live::Order(r)))
    }

    fn trade(&mut self, i: usize, id: &str) -> PyResult<LiveObject> {
        let key = self.key(i)?;
        let r = self
            .session
            .core_mut()
            .trade(&key, &TradeId::from(id))
            .map_err(core_err)?;
        Ok(LiveObject::new(Live::Trade(r)))
    }

    fn risk_rule(&mut self, i: usize, exchange: &str) -> PyResult<LiveObject> {
        let key = self.key(i)?;
        let r = self
            .session
            .core_mut()
            .exchange_risk(&key, &ExchangeId::from(exchange))
            .map_err(core_err)?;
        Ok(LiveObject::new(Live::ExchangeRisk(r)))
    }

    fn risk_data(&mut self, i: usize, s: &str) -> PyResult<LiveObject> {
        let key = self.key(i)?;
        let r = self
            .session
            .core_mut()
            .symbol_risk(&key, &symbol(s)?)
            .map_err(core_err)?;
        Ok(LiveObject::new(Live::SymbolRisk(r)))
    }

    /// 集合中出现序号大于 `after` 的成员：（序号，键，对象），按首次出现的顺序。`kind` 是 position、
    /// order、trade、risk_rule、risk_data。Python 记下见过的最大序号，每次只取之后新出现的成员。
    #[pyo3(signature = (i, kind, after=None))]
    fn members(
        &mut self,
        i: usize,
        kind: &str,
        after: Option<u64>,
    ) -> PyResult<Vec<(u64, String, LiveObject)>> {
        fn wrap<T: SetMember>(
            set: LiveSet<T>,
            live: fn(LiveRef<T>) -> Live,
            after: Option<u64>,
        ) -> Vec<(u64, String, LiveObject)> {
            set.members_after(after)
                .into_iter()
                .map(|(s, k, r)| (s, k, LiveObject::new(live(r))))
                .collect()
        }
        let key = self.key(i)?;
        let core = self.session.core_mut();
        Ok(match kind {
            "position" => wrap(
                core.positions(&key).map_err(core_err)?,
                Live::Position,
                after,
            ),
            "order" => wrap(core.orders(&key).map_err(core_err)?, Live::Order, after),
            "trade" => wrap(core.trades(&key).map_err(core_err)?, Live::Trade, after),
            "risk_rule" => wrap(
                core.exchange_risks(&key).map_err(core_err)?,
                Live::ExchangeRisk,
                after,
            ),
            "risk_data" => wrap(
                core.symbol_risks(&key).map_err(core_err)?,
                Live::SymbolRisk,
                after,
            ),
            other => return Err(PyValueError::new_err(format!("未知的集合 {other}"))),
        })
    }

    /// `Order.trade_records`。
    fn trade_records(&self, i: usize, order_id: &str) -> PyResult<Vec<LiveObject>> {
        let key = self.key(i)?;
        let trades = self
            .session
            .core()
            .trades_of_order(&key, &OrderId::from(order_id))
            .map_err(core_err)?;
        Ok(trades
            .into_iter()
            .map(|t| LiveObject::new(Live::Trade(t)))
            .collect())
    }

    /// `Position.orders`。
    fn position_orders(&self, i: usize, s: &str) -> PyResult<Vec<LiveObject>> {
        let key = self.key(i)?;
        let orders = self
            .session
            .core()
            .alive_orders_of(&key, &symbol(s)?)
            .map_err(core_err)?;
        Ok(orders
            .into_iter()
            .map(|o| LiveObject::new(Live::Order(o)))
            .collect())
    }

    /// 各账户的 AccountKey（`_account_key`），按构造时的顺序。
    fn account_keys(&self) -> Vec<String> {
        self.accounts.iter().map(|k| k.to_string()).collect()
    }

    /// 授权里有某项功能（本地风控需要 `tq_lc_rk`）。
    fn has_feature(&self, name: &str) -> bool {
        self.session.core().rights().has_feature(name)
    }

    /// 取走最近一轮被删除的对象：（现在的对象，退役对象），Python 据此换掉包装对象的入口。
    fn take_retired(&mut self) -> Vec<(LiveObject, LiveObject)> {
        std::mem::take(&mut self.retired)
            .into_iter()
            .map(|(live, frozen)| {
                // 退役对象保留用户的赋值（原版被删除的对象仍是原来那个字典）。
                let mut overlay = Vec::new();
                self.overlaid.retain(|o| {
                    let o = o.get();
                    if o.live != live {
                        return true;
                    }
                    overlay = std::mem::take(&mut *o.overlay.lock().expect("不跨线程持有"));
                    false
                });
                let current = LiveObject::new(live.clone());
                (current, LiveObject::with(live, Some(frozen), overlay))
            })
            .collect()
    }

    /// 取走最近一轮发布的服务端通知：（来源账户的序号或 None，字段字典）。字典只含线上给出的键。
    fn take_notifies<'py>(&mut self, py: Python<'py>) -> PyResult<Vec<NotifyEntry<'py>>> {
        std::mem::take(&mut self.notifies)
            .into_iter()
            .map(|(index, n)| {
                let d = PyDict::new(py);
                let text = |k: &str, v: &Option<Box<str>>| -> PyResult<()> {
                    if let Some(v) = v {
                        d.set_item(k, v.as_ref())?;
                    }
                    Ok(())
                };
                text("type", &n.kind)?;
                text("level", &n.level)?;
                if let Some(code) = n.code {
                    d.set_item("code", code)?;
                }
                text("content", &n.content)?;
                text("account_id", &n.account_id)?;
                text("broker_id", &n.broker_id)?;
                if let Some(id) = n.session_id {
                    d.set_item("session_id", id)?;
                }
                Ok((index, n.id.to_string(), d))
            })
            .collect()
    }

    /// 新建 K 线窗口并返回（窗口号，活 DataFrame）。`adj_type` 是 "F"、"B" 或 None。
    /// `exact` 为 True 时是精确整数出口：导出窗口按 `exact()` 登记，只在指针绑定下可用。
    #[pyo3(signature = (s, duration_ns, width, adj_type=None, exact=false))]
    fn kline_serial(
        &mut self,
        py: Python<'_>,
        s: &str,
        duration_ns: i64,
        width: usize,
        adj_type: Option<&str>,
        exact: bool,
    ) -> PyResult<(u64, Py<PyAny>)> {
        let key = KlineKey::new(symbol(s)?, duration_ns).map_err(core_err)?;
        let series = self
            .session
            .core_mut()
            .klines(&key, width)
            .map_err(core_err)?;
        // 复制绑定不登记导出窗口。
        let export = match copy_binding() {
            true => None,
            false => Some(
                self.session
                    .core_mut()
                    .register_export(&series, &export_schema(exact))
                    .map_err(core_err)?,
            ),
        };
        let duration = duration_ns / 1_000_000_000;
        self.open(
            py,
            Window::new(
                py,
                Series::Kline(series),
                export,
                width,
                s.to_owned(),
                duration,
                adjust_kind(adj_type),
                exact,
            )?,
        )
    }

    /// 新建多合约 K 线窗口并返回（窗口号，活 DataFrame）。`symbols[0]` 是主合约。
    fn multi_kline_serial(
        &mut self,
        py: Python<'_>,
        symbols: Vec<String>,
        duration_ns: i64,
        width: usize,
    ) -> PyResult<(u64, Py<PyAny>)> {
        let members = symbols.iter().map(|s| symbol(s)).collect::<PyResult<_>>()?;
        let spec = MultiKlineSpec::new(members, duration_ns, width).map_err(core_err)?;
        let view = self
            .session
            .core_mut()
            .multi_klines(&spec)
            .map_err(md_err)?;
        let window = MultiWindow::new(
            py,
            view,
            symbols,
            duration_ns / 1_000_000_000,
            copy_binding(),
        )?;
        self.open_multi(py, window)
    }

    /// 多合约视图是否已就绪；合约不存在或没有权限时抛出原版文案的异常。
    fn multi_readiness(&self, window: u64) -> PyResult<bool> {
        let view = &self.multi(window)?.view;
        let readiness = self.session.core().multi_readiness(view).map_err(md_err)?;
        Ok(readiness == Readiness::Ready)
    }

    /// 新建 Tick 窗口，同 `kline_serial`。
    #[pyo3(signature = (s, width, adj_type=None, exact=false))]
    fn tick_serial(
        &mut self,
        py: Python<'_>,
        s: &str,
        width: usize,
        adj_type: Option<&str>,
        exact: bool,
    ) -> PyResult<(u64, Py<PyAny>)> {
        let series = self
            .session
            .core_mut()
            .ticks(&TickKey::new(symbol(s)?), width)
            .map_err(core_err)?;
        // 复制绑定不登记导出窗口。
        let export = match copy_binding() {
            true => None,
            false => Some(
                self.session
                    .core_mut()
                    .register_export(&series, &export_schema(exact))
                    .map_err(core_err)?,
            ),
        };
        self.open(
            py,
            Window::new(
                py,
                Series::Tick(series),
                export,
                width,
                s.to_owned(),
                0,
                adjust_kind(adj_type),
                exact,
            )?,
        )
    }

    /// Quote 是否就绪。合约不存在或没有权限时：`strict` 为 True 抛出原版文案的异常，否则返回 False
    /// （原版 Quote 自己的任务只等待、不报错）。
    fn quote_ready(&self, obj: &LiveObject, strict: bool) -> PyResult<bool> {
        let Live::Quote(quote) = &obj.live else {
            return Err(PyValueError::new_err("不是 Quote"));
        };
        match self.session.core().quote_readiness(quote) {
            Ok(r) => Ok(r == Readiness::Ready),
            Err(_) if !strict => Ok(false),
            Err(e) => Err(md_err(e)),
        }
    }

    /// 序列是否已就绪；就绪之后不再变回未就绪。合约不存在或没有权限时抛出原版文案的异常。
    fn series_readiness(&self, window: u64) -> PyResult<bool> {
        let readiness = match &self.window(window)?.series {
            Series::Kline(s) => self.session.core().series_readiness(s),
            Series::Tick(s) => self.session.core().series_readiness(s),
        };
        Ok(readiness.map_err(md_err)? == Readiness::Ready)
    }

    /// 序列是否已初始化完成（chart 就绪）。
    fn series_ready(&self, window: u64) -> PyResult<bool> {
        self.window(window)?
            .series
            .ready(self.session.core())
            .map_err(core_err)
    }

    /// 一次 `Session::pump`。离线回放时按 deadline 拨动虚拟时钟，不睡眠；联网时立即到期，
    /// 等待由 Python 运行事件循环完成。返回 "updated"、"connection"、"deadline"（已到 deadline）
    /// 或 "idle"（联网时尚无输入）。fixture 用完且没有 deadline 时抛出异常。
    #[pyo3(signature = (deadline=None))]
    fn pump(&mut self, py: Python<'_>, deadline: Option<f64>) -> PyResult<&'static str> {
        let until = match self.offline() {
            true => deadline
                .map(|d| Instant::now() + Duration::from_secs_f64((d - self.now()).max(0.0))),
            false => Some(Instant::now()),
        };
        let outcome = if self.is_backtest && std::mem::take(&mut self.awaiting_input) {
            // 传输线程在 peek 写完后需取得 GIL 调用唤醒回调，
            // 此时让它能继续发送 set_chart。当前线程只准备候选，发布和绑定始终持有 GIL。
            let session = &mut self.session;
            py.detach(|| session.pump_backtest(until))
        } else if self.is_backtest {
            self.session.pump_backtest(until)
        } else {
            self.session.pump(until)
        };
        // 照原版 `TqSymbols._run`：合约服务报错时从这一次推进抛出。
        if let Some(text) = self
            .session
            .core_mut()
            .take_symbol_errors()
            .into_iter()
            .next()
        {
            return Err(PyException::new_err(text));
        }
        let outcome = outcome.map_err(|e| match e {
            // 照原版：原版 `TqBacktest._gen_serial` 在 Tick 序列没有数据时 `assert dur > 0`。
            Error::Protocol(m) if m.ends_with(" 没有任何 Tick 数据") => {
                pyo3::exceptions::PyAssertionError::new_err(())
            }
            other => core_err(other),
        })?;
        Ok(match outcome {
            PumpOutcome::Updated => "updated",
            PumpOutcome::Finished => "finished",
            PumpOutcome::Connection => "connection",
            PumpOutcome::Request => "request",
            _ if self.offline() || deadline.is_some_and(|d| self.now() >= d) => "deadline",
            _ => {
                self.awaiting_input = self.is_backtest;
                "idle"
            }
        })
    }

    /// 有核心已发布、绑定尚未完成的一轮。
    fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// 有待交付的一轮时重做它的绑定；否则发布一轮（`updated` 为 False 时是空超时）。
    /// 绑定后交付，返回是否是业务更新。`internal` 为 True 表示内部等待：同步范围累加而不是替换。
    #[pyo3(signature = (updated, internal=false))]
    fn publish(&mut self, py: Python<'_>, updated: bool, internal: bool) -> PyResult<bool> {
        if self.pending.is_none() {
            if self.session.core().export_pending() {
                // 上一次新建窗口时的绑定失败了：先完成它，否则 finish_update 不会安装。
                self.bind(py)?;
            }
            let state = if updated {
                WaitState::Updated
            } else {
                WaitState::TimedOut
            };
            self.pending = Some(self.session.finish(state));
        }
        self.bind(py)?;
        let pulse = self.pending.take().expect("上面已设置");
        let updated = pulse.state() == WaitState::Updated;
        if updated {
            self.track(&pulse);
            // 最近一轮的多合约追加范围，不随内部等待累加，两个范围共用。
            self.multi_appended = self
                .multis
                .values()
                .filter_map(|w| {
                    let range = pulse.multi_change(&w.view)?.appended_master_ids()?;
                    Some((w.key(), range))
                })
                .collect();
            let mut scope = Scope::of(
                py,
                &pulse,
                &self.windows,
                &self.multis,
                &mut self.presence,
                &mut self.finished,
            )?;
            self.settle_overlays(py, &pulse, &mut scope)?;
            if internal {
                self.sync_scope.merge(scope.clone());
                self.async_scope = Some(scope);
            } else {
                self.sync_scope = scope;
                self.async_scope = None;
            }
        }
        self.last = Some(pulse);
        Ok(updated)
    }

    /// is_changing 的对象包装形式。`in_task` 为 True 时查询异步范围。
    /// 退役对象恒为 False。
    /// 照原版 `Entity.__setattr__`：对字段或未建模的键赋值，之后读到赋的值，直到线上再给出这个键。
    fn assign(&mut self, py: Python<'_>, obj: Py<LiveObject>, name: String, value: Obj) {
        {
            let mut overlay = obj.get().overlay.lock().expect("不跨线程持有");
            match overlay.iter_mut().find(|(k, _)| *k == name) {
                Some(slot) => slot.1 = value,
                None => overlay.push((name, value)),
            }
        }
        if obj.get().frozen.is_none() && !self.overlaid.iter().any(|o| o.is(&obj)) {
            self.overlaid.push(obj.clone_ref(py));
        }
    }

    fn changing(&self, obj: &LiveObject, keys: Vec<String>, in_task: bool) -> bool {
        obj.frozen.is_none() && self.scope(in_task).object(&obj.live, &keys)
    }

    /// 集合视图：`key` 为 None 时该集合在范围内有成员新增、删除或字段变化；否则是这个成员有变化。
    #[pyo3(signature = (i, kind, key, in_task))]
    fn collection_changing(
        &self,
        i: usize,
        kind: &str,
        key: Option<String>,
        in_task: bool,
    ) -> PyResult<bool> {
        let account = self.key(i)?;
        Ok(self
            .scope(in_task)
            .collection(&account, kind, key.as_deref()))
    }

    /// is_changing 的 DataFrame 形式（不带字段）：`symbols` 是各 `symbol*` 列的值，`duration` 是周期秒
    /// （Tick 为 0）。活 DataFrame 与副本相同。
    fn frame_changing(&self, symbols: Vec<String>, duration: i64, in_task: bool) -> bool {
        self.scope(in_task).partitions(&symbols, duration)
    }

    /// 已确认标准单合约行及 datetime 字段。与普通查询使用相同的同步或异步范围。
    fn _row_datetime(&self, symbol: String, duration: i64, id: i64, in_task: bool) -> bool {
        self.scope(in_task).row_datetime(symbol, duration, id)
    }

    /// is_changing 的 DataFrame 一行（照 Python `_is_obj_changing`）。`ids[i]` 是该行第 i 个合约的行号
    /// （没有该列时为 −1）；`keys` 是已按该行的索引过滤后的字段，`keyed` 表示调用时给了字段。
    fn row_changing(
        &self,
        symbols: Vec<String>,
        duration: i64,
        ids: Vec<i64>,
        keys: Vec<String>,
        keyed: bool,
        in_task: bool,
    ) -> bool {
        // 多合约：新 K 线的数据可能分在几包里，先按最近一轮的追加范围判断，与字段无关。
        if symbols.len() > 1
            && self
                .multi_appended
                .get(&(symbols.clone(), duration))
                .is_some_and(|r| r.contains(&ids[0]))
        {
            return true;
        }
        let scope = self.scope(in_task);
        if !keyed {
            return (0..symbols.len()).any(|i| scope.row(&symbols[i], duration, ids[i], &[]));
        }
        // 字段末尾的数字小于合约数时指副合约的字段，否则是字段名本身的一部分（如 Tick 的盘口字段）。
        let mut groups: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for key in keys {
            let digits = key.len() - key.trim_end_matches(|c: char| c.is_ascii_digit()).len();
            let (base, member) = key.split_at(key.len() - digits);
            match member.parse::<usize>() {
                Ok(m) if m < symbols.len() => groups.entry(m).or_default().push(base.to_owned()),
                _ => groups.entry(0).or_default().push(key),
            }
        }
        groups
            .iter()
            .any(|(m, fields)| scope.row(&symbols[*m], duration, ids[*m], fields))
    }

    /// 清空变化范围：异步范围总是清空，`sync` 为 True 时同步范围也清空。用于构造完成时（截面数据不算更新）
    /// 和只有连接事件的一轮（外部等待时替换为空，内部等待时同步范围不变）。
    fn clear_changes(&mut self, sync: bool) {
        if sync {
            self.sync_scope = Scope::default();
        }
        self.async_scope = (!sync).then(Scope::default);
    }

    /// 最近一轮（异步范围）有任何变化。
    fn round_changed(&self) -> bool {
        self.scope(true).any()
    }

    /// 关闭之后不再改写指针；DataFrame 停在最后一次绑定的状态。释放 GIL：后台线程的唤醒回调
    /// 可能正在等 GIL，而关闭要等后台线程结束。
    fn close(&mut self, py: Python<'_>) {
        let session = &mut self.session;
        py.detach(|| session.close());
        self.windows.clear();
    }

    // ------------------------------------------------------------------
    // 请求。请求号是核心的 RequestId。

    #[pyo3(signature = (query, variables_json, query_id=None))]
    fn begin_graphql(
        &mut self,
        query: String,
        variables_json: String,
        query_id: Option<String>,
    ) -> PyResult<u64> {
        let request = GraphqlRequest {
            query,
            variables_json,
            query_id,
            use_cache: true,
            clear_after: false, // 实时模式不清除服务端节点
        };
        let id = self
            .session
            .core_mut()
            .begin_graphql(request)
            .map_err(core_err)?;
        Ok(self.rid(id))
    }

    fn begin_symbols(
        &mut self,
        ins_class: Option<Vec<String>>,
        exchange_id: Option<Vec<String>>,
        product_id: Option<Vec<String>>,
        expired: Option<bool>,
        has_night: Option<bool>,
        exchange_local: bool,
    ) -> PyResult<(u64, String)> {
        let filter = SymbolFilter {
            ins_class: ins_class.map(|v| v.iter().map(|c| class_of(c)).collect()),
            exchange_id: exchange_id.map(|v| v.into_iter().map(ExchangeId::from).collect()),
            product_id,
            expired,
            has_night,
            exchange_local,
        };
        let id = self
            .session
            .core_mut()
            .begin_symbols(&filter, None)
            .map_err(core_err)?;
        Ok((self.rid(id), component::symbols_query_text(&filter, None)))
    }

    fn begin_cont_symbols(
        &mut self,
        exchange_id: Option<String>,
        product_id: Option<String>,
        has_night: Option<bool>,
    ) -> PyResult<(u64, String)> {
        let exchange = exchange_id.map(ExchangeId::from);
        let id = self
            .session
            .core_mut()
            .begin_cont_symbols(exchange.as_ref(), product_id.as_deref(), has_night, None)
            .map_err(core_err)?;
        Ok((
            self.rid(id),
            component::cont_symbols_query_text(has_night, None),
        ))
    }

    /// 返回（请求号，查询文本）；文本用于原版的超时文案。
    fn begin_option_chain(&mut self, underlying: &str) -> PyResult<(u64, String)> {
        let underlying = symbol(underlying)?;
        let id = self
            .session
            .core_mut()
            .begin_option_chain(&underlying, None)
            .map_err(core_err)?;
        Ok((
            self.rid(id),
            component::option_chain_query_text(&underlying, None),
        ))
    }

    /// pending、ready、failed、cancelled；不存在（已取走）时为 None。
    fn request_state(&self, id: u64) -> Option<&'static str> {
        let id = self.req(id).ok()?;
        self.session
            .core()
            .request_status(id)
            .map(|s| match s.state {
                RequestState::Pending => "pending",
                RequestState::Ready => "ready",
                RequestState::Failed => "failed",
                RequestState::Cancelled => "cancelled",
            })
    }

    /// 进入终态的请求，每个只给出一次。
    fn take_completed_requests(&mut self) -> Vec<u64> {
        let done = self.session.core_mut().take_completed_requests();
        done.into_iter()
            .filter_map(|id| self.py_ids.get(&id).copied())
            .collect()
    }

    /// 失败的请求交出错误的文本并释放。
    fn take_request_error(&mut self, id: u64) -> Option<String> {
        let id = self.req(id).ok()?;
        self.session
            .core_mut()
            .take_request_error(id)
            .map(|e| match e {
                Error::Rejected(m) => m,
                other => other.to_string(),
            })
    }

    /// 超时、`close` 时取消，清理照常进行。
    fn cancel_request(&mut self, id: u64) -> PyResult<()> {
        let id = self.req(id)?;
        self.session.core_mut().cancel_request(id).map_err(core_err)
    }

    /// （query_id，节点的 JSON 文本）；结果来自缓存时节点与先前的槽相同。
    fn take_graphql(&mut self, id: u64) -> PyResult<(String, String)> {
        let id = self.req(id)?;
        let slot = self.session.core_mut().take_graphql(id).map_err(core_err)?;
        Ok((slot.query_id().to_owned(), slot.node_json().to_owned()))
    }

    fn take_symbols(&mut self, id: u64) -> PyResult<Vec<String>> {
        let id = self.req(id)?;
        let symbols = self.session.core_mut().take_symbols(id).map_err(core_err)?;
        Ok(symbols.into_iter().map(|s| s.to_string()).collect())
    }

    fn take_option_chain(&mut self, id: u64) -> PyResult<query::OptionChain> {
        let id = self.req(id)?;
        Ok(query::OptionChain(
            self.session
                .core_mut()
                .take_option_chain(id)
                .map_err(core_err)?,
        ))
    }

    /// 合约信息就绪后的 35 个值。
    fn symbol_info<'py>(&self, py: Python<'py>, s: &str) -> PyResult<Bound<'py, PyDict>> {
        let info = self
            .session
            .core()
            .instrument_info(&symbol(s)?)
            .map_err(md_err)?;
        query::symbol_info(py, &info)
    }

    /// 回测下 `query_symbol_info` 的带时间戳查询。
    fn begin_symbol_infos(&mut self, symbols: Vec<String>, timestamp: i64) -> PyResult<u64> {
        let symbols = symbols
            .iter()
            .map(|s| symbol(s))
            .collect::<PyResult<Vec<_>>>()?;
        let id = self
            .session
            .core_mut()
            .begin_symbol_infos(&symbols, timestamp)
            .map_err(core_err)?;
        Ok(self.rid(id))
    }

    fn take_symbol_infos<'py>(
        &mut self,
        py: Python<'py>,
        id: u64,
    ) -> PyResult<Vec<Bound<'py, PyDict>>> {
        let id = self.req(id)?;
        let infos = self
            .session
            .core_mut()
            .take_symbol_infos(id)
            .map_err(core_err)?;
        infos.iter().map(|i| query::symbol_info(py, i)).collect()
    }

    #[pyo3(signature = (symbols, days, start=None))]
    fn begin_settlement(
        &mut self,
        symbols: Vec<String>,
        days: u32,
        start: Option<i32>,
    ) -> PyResult<u64> {
        let query = HttpQuery::Settlement {
            symbols: symbols.iter().map(|s| symbol(s)).collect::<PyResult<_>>()?,
            days,
            start: start.map(day).transpose()?,
        };
        let id = self
            .session
            .core_mut()
            .begin_http(query)
            .map_err(core_err)?;
        Ok(self.rid(id))
    }

    fn take_settlement(&mut self, id: u64) -> PyResult<Vec<(String, String, f64)>> {
        let id = self.req(id)?;
        Ok(query::settlement(
            self.session
                .core_mut()
                .take_settlement(id)
                .map_err(core_err)?,
        ))
    }

    #[pyo3(signature = (s, days=None, start=None, broker=None))]
    fn begin_ranking(
        &mut self,
        s: &str,
        days: Option<u32>,
        start: Option<i32>,
        broker: Option<String>,
    ) -> PyResult<u64> {
        let query = HttpQuery::Ranking {
            symbol: symbol(s)?,
            days,
            start: start.map(day).transpose()?,
            broker,
        };
        let id = self
            .session
            .core_mut()
            .begin_http(query)
            .map_err(core_err)?;
        Ok(self.rid(id))
    }

    fn take_ranking<'py>(&mut self, py: Python<'py>, id: u64) -> PyResult<Vec<Bound<'py, PyDict>>> {
        let id = self.req(id)?;
        query::ranking(
            py,
            self.session.core_mut().take_ranking(id).map_err(core_err)?,
        )
    }

    fn begin_edb(&mut self, ids: Vec<i64>, start: i32, end: i32) -> PyResult<u64> {
        let query = HttpQuery::Edb {
            ids,
            start: day(start)?,
            end: day(end)?,
        };
        let id = self
            .session
            .core_mut()
            .begin_http(query)
            .map_err(core_err)?;
        Ok(self.rid(id))
    }

    #[allow(clippy::type_complexity)]
    fn take_edb(&mut self, id: u64) -> PyResult<(Vec<String>, Vec<Vec<Option<f64>>>)> {
        let id = self.req(id)?;
        Ok(query::edb(
            self.session.core_mut().take_edb(id).map_err(core_err)?,
        ))
    }

    /// 节假日表（同步下载，不经过 wait_update）；`YYYY-MM-DD`，升序。
    fn holidays(&mut self, py: Python<'_>) -> PyResult<Vec<String>> {
        let session = &mut self.session;
        let id = py
            .detach(|| session.run_http(HttpQuery::Holidays, Duration::from_secs(30)))
            .map_err(core_err)?;
        let table = self
            .session
            .core_mut()
            .take_holidays(id)
            .map_err(core_err)?;
        Ok(query::holidays(&table))
    }

    /// 历史主连表：主连代码 → [(`YYYYMMDD`，标的)]。
    #[allow(clippy::type_complexity)]
    fn continuous(&mut self, py: Python<'_>) -> PyResult<Vec<(String, Vec<(String, String)>)>> {
        let session = &mut self.session;
        let id = py
            .detach(|| session.run_http(HttpQuery::ContinuousTable, Duration::from_secs(30)))
            .map_err(core_err)?;
        let table = self
            .session
            .core_mut()
            .take_continuous_table(id)
            .map_err(core_err)?;
        Ok(query::continuous(&table))
    }

    /// 经磁盘缓存的历史请求；`duration_ns` 为 0 是 Tick。
    fn begin_history(
        &mut self,
        s: &str,
        duration_ns: i64,
        start_ns: i64,
        end_ns: i64,
    ) -> PyResult<u64> {
        if self.history_cache.is_none() {
            self.history_cache =
                Some(HistoryCache::open(self.history_options.clone()).map_err(core_err)?);
        }
        let request = HistoryRequest {
            symbol: symbol(s)?,
            duration_ns,
            start_ns,
            end_ns,
        };
        let cache = self.history_cache.as_ref().expect("刚打开");
        let id = self
            .session
            .begin_cached_history(cache, request)
            .map_err(core_err)?;
        Ok(self.rid(id))
    }

    /// 数据下载器的请求：单合约是普通的历史请求，多合约是对齐的历史请求；都不使用
    /// 磁盘缓存。`end_ns` 不含。
    fn begin_download(
        &mut self,
        symbols: Vec<String>,
        duration_ns: i64,
        start_ns: i64,
        end_ns: i64,
    ) -> PyResult<u64> {
        let list = symbols
            .iter()
            .map(|s| symbol(s))
            .collect::<PyResult<Vec<_>>>()?;
        let core = self.session.core_mut();
        let id = if list.len() == 1 {
            let request = HistoryRequest {
                symbol: list[0].clone(),
                duration_ns,
                start_ns,
                end_ns,
            };
            core.begin_history(request)
        } else {
            core.begin_aligned_history(AlignedHistoryRequest {
                symbols: list,
                duration_ns,
                start_ns,
                end_ns,
            })
        }
        .map_err(core_err)?;
        Ok(self.rid(id))
    }

    /// 取走数据下载器已收集的行：每行是（主合约的 datetime，各合约按 `fields` 的值列表；副合约没有对应行时为
    /// None）。没有新行时为 None；请求完成且行已取完时释放请求。持仓量与量是整数。
    fn take_download(
        &mut self,
        py: Python<'_>,
        id: u64,
        tick: bool,
        legs: usize,
        fields: Vec<String>,
    ) -> PyResult<Option<Vec<DownloadRow>>> {
        let rid = self.req(id)?;
        let core = self.session.core_mut();
        let ready = core
            .request_status(rid)
            .is_some_and(|s| s.state == RequestState::Ready);
        let mut out = Vec::new();
        if legs > 0 {
            let Some(page) = core.take_aligned_history_page(rid).map_err(core_err)? else {
                return Ok(None);
            };
            for i in 0..page.len() {
                let row = (0..=legs)
                    .map(|leg| {
                        page.row(i, leg)
                            .map(|k| kline_values(py, &k, &fields))
                            .transpose()
                    })
                    .collect::<PyResult<Vec<_>>>()?;
                out.push((page.row(i, 0).expect("主合约").datetime_ns, row));
            }
            return Ok(Some(out));
        }
        if tick {
            match core.take_history_page::<Tick>(rid).map_err(core_err)? {
                Some(page) => {
                    for i in 0..page.len() {
                        let t = page.row(i);
                        out.push((t.datetime_ns, vec![Some(tick_values(py, &t, &fields)?)]));
                    }
                }
                None if ready => core.release_request(rid),
                None => return Ok(None),
            }
        } else {
            match core.take_history_page::<Kline>(rid).map_err(core_err)? {
                Some(page) => {
                    for i in 0..page.len() {
                        let k = page.row(i);
                        out.push((k.datetime_ns, vec![Some(kline_values(py, &k, &fields)?)]));
                    }
                }
                None if ready => core.release_request(rid),
                None => return Ok(None),
            }
        }
        Ok((!out.is_empty()).then_some(out))
    }

    fn history_state(&self, id: u64) -> Option<&'static str> {
        let id = self.req(id).ok()?;
        self.session.cached_history_state(id).map(|s| match s {
            RequestState::Pending => "pending",
            RequestState::Ready => "ready",
            _ => "failed",
        })
    }

    /// 历史入口超时后放弃请求。
    fn cancel_history(&mut self, id: u64) -> PyResult<()> {
        let id = self.req(id)?;
        self.session.cancel_cached_history(id);
        Ok(())
    }

    /// 结果表的列：（列名，ndarray）。`fields` 是数据列名；`factors` 是复权因子请求。
    #[pyo3(signature = (id, tick, fields, adj_type=None, factors=None))]
    fn take_history(
        &mut self,
        py: Python<'_>,
        id: u64,
        tick: bool,
        fields: Vec<String>,
        adj_type: Option<&str>,
        factors: Option<u64>,
    ) -> PyResult<Vec<(String, Py<PyAny>)>> {
        let id = self.req(id)?;
        let cache = self.history_cache.as_ref().expect("历史请求之前已打开");
        let factors = match factors {
            Some(f) => {
                let f = self.req(f)?;
                self.session
                    .core_mut()
                    .take_history_factors(f)
                    .map_err(core_err)?
            }
            None => Vec::new(),
        };
        let kind = adjust_kind(adj_type);
        let bad = |f: &str| PyValueError::new_err(format!("不是数据列：{f}"));
        if tick {
            let slice = self
                .session
                .take_cached_history::<Tick>(cache, id)
                .map_err(core_err)?;
            let slice = match kind {
                Some(k) => slice.adjusted(k, &factors),
                None => slice,
            };
            let fields: Vec<TickField> = fields
                .iter()
                .map(|f| TickField::from_name(f).ok_or_else(|| bad(f)))
                .collect::<PyResult<_>>()?;
            query::tick_columns(py, &slice, &fields)
        } else {
            let slice = self
                .session
                .take_cached_history::<Kline>(cache, id)
                .map_err(core_err)?;
            let slice = match kind {
                Some(k) => slice.adjusted(k, &factors),
                None => slice,
            };
            let fields: Vec<KlineField> = fields
                .iter()
                .map(|f| KlineField::from_name(f).ok_or_else(|| bad(f)))
                .collect::<PyResult<_>>()?;
            query::kline_columns(py, &slice, &fields)
        }
    }

    /// 历史复权因子的请求。
    fn begin_factors(&mut self, s: &str, start_ns: i64, end_ns: i64) -> PyResult<u64> {
        let id = self
            .session
            .core_mut()
            .begin_history_factors(&symbol(s)?, start_ns, end_ns)
            .map_err(core_err)?;
        Ok(self.rid(id))
    }

    /// 复权因子请求的结果：（除权日纳秒，因子），按除权日升序（数据下载器用）。
    fn take_factors(&mut self, id: u64) -> PyResult<Vec<(i64, f64)>> {
        let id = self.req(id)?;
        let factors = self
            .session
            .core_mut()
            .take_history_factors(id)
            .map_err(core_err)?;
        Ok(factors.iter().map(|f| (f.ex_date_ns, f.factor)).collect())
    }

    fn trading_status(&mut self, s: &str) -> PyResult<LiveObject> {
        let status = self
            .session
            .core_mut()
            .trading_status(&symbol(s)?)
            .map_err(core_err)?;
        Ok(LiveObject::new(Live::TradingStatus(status)))
    }

    /// 合约信息里的每手保证金（原版的 `quote.margin`）；没有时为 NaN。
    fn metadata_margin(&self, s: &str) -> PyResult<f64> {
        Ok(self
            .session
            .core()
            .metadata_margin(&symbol(s)?)
            .unwrap_or(f64::NAN))
    }

    fn begin_settlement_info(&mut self, i: usize, day: i32) -> PyResult<u64> {
        let key = self.key(i)?;
        let day = TradingDay::try_from(day).map_err(core_err)?;
        let id = self
            .session
            .core_mut()
            .begin_settlement_info(&key, day)
            .map_err(core_err)?;
        Ok(self.rid(id))
    }

    fn take_settlement_info(&mut self, id: u64) -> PyResult<String> {
        let id = self.req(id)?;
        Ok(self
            .session
            .core_mut()
            .take_settlement_info(id)
            .map_err(core_err)?
            .to_string())
    }

    /// 下单预估（开仓、1 手、限价 0）。
    fn begin_preview(&mut self, i: usize, s: &str, direction: &str) -> PyResult<u64> {
        let direction = if direction == "BUY" {
            Direction::Buy
        } else {
            Direction::Sell
        };
        let request = OrderPreviewRequest::margin_probe(self.key(i)?, symbol(s)?, direction);
        let id = self
            .session
            .core_mut()
            .begin_preview(request)
            .map_err(core_err)?;
        Ok(self.rid(id))
    }

    fn take_preview(&mut self, id: u64) -> PyResult<Option<f64>> {
        let id = self.req(id)?;
        Ok(self
            .session
            .core_mut()
            .take_preview(id)
            .map_err(core_err)?
            .pre_margin)
    }

    /// （到期时间 Unix 秒，剩余天数，产品类型）。
    #[staticmethod]
    fn grant_info(
        py: Python<'_>,
        auth_url: Option<String>,
        user: String,
        password: String,
    ) -> PyResult<(i64, i64, String)> {
        let access = Access::UserPassword {
            user,
            password: SecretString::new(password),
        };
        let options = tqsdk_rs::component::auth::AuthOptions {
            auth_url,
            ..Default::default()
        };
        let info = py
            .detach(|| tqsdk_rs::component::auth::grant_info_blocking(access, options))
            .map_err(core_err)?;
        Ok((info.expire_at_s, info.days_left, info.product_type))
    }

    // ------------------------------------------------------------------
    // 测试观察与失败注入

    /// 回放到目前为止的出站消息（JSON 文本），不含 `peek_message`：行情来源为（None，消息），交易来源为
    /// （账户序号，消息）。还有脚本出站比对的第一处不一致。
    #[allow(clippy::type_complexity)]
    fn _sent(&self) -> PyResult<(Vec<(Option<usize>, String)>, Option<String>)> {
        let t = self
            .fixture
            .as_ref()
            .ok_or_else(|| PyValueError::new_err("只在离线回放时可用"))?
            .0
            .lock()
            .expect("锁未被毒化");
        let mut out: Vec<(Option<usize>, String)> = t
            .sent()
            .iter()
            .map(|o| {
                (
                    None,
                    String::from_utf8_lossy(o.packet.as_bytes()).into_owned(),
                )
            })
            .collect();
        out.extend(
            t.trade_sent()
                .iter()
                .map(|(i, v)| (Some(*i), v.to_string())),
        );
        Ok((out, t.mismatch().map(str::to_owned)))
    }

    /// 窗口各列的（列名，登记的 ndarray，Pin）。
    fn _columns<'py>(&self, py: Python<'py>, window: u64) -> PyResult<Vec<frame::ColumnView<'py>>> {
        Ok(self.frame(window)?.columns(py))
    }

    // ------------------------------------------------------------------
    // 交易与本地模拟账户

    /// 请求合约信息；就绪后 `metadata_ready` 为 True。
    fn ensure_metadata(&mut self, s: &str) -> PyResult<()> {
        self.session
            .core_mut()
            .ensure_metadata(&[symbol(s)?])
            .map_err(md_err)
    }

    /// 合约信息是否已就绪；合约不存在时抛出原版文案的异常。
    fn metadata_ready(&self, s: &str) -> PyResult<bool> {
        let readiness = self
            .session
            .core()
            .metadata_readiness(&symbol(s)?)
            .map_err(md_err)?;
        Ok(readiness == Readiness::Ready)
    }

    /// 准备下单：参数已由 Python 侧照原版校验，并映射成 OrderRequest 的取值。
    /// 返回一次性凭证；Python 运行风控规则的回调之后 `commit` 或 `abort`。
    #[pyo3(signature = (i, s, direction, offset, volume, price_type, limit_price, time_condition, volume_condition, order_id, offset_leg2=None, is_swap_order=false))]
    #[allow(clippy::too_many_arguments)]
    fn prepare_insert(
        &mut self,
        i: usize,
        s: &str,
        direction: &str,
        offset: &str,
        volume: i64,
        price_type: &str,
        limit_price: Option<f64>,
        time_condition: &str,
        volume_condition: &str,
        order_id: &str,
        offset_leg2: Option<&str>,
        is_swap_order: bool,
    ) -> PyResult<Prepared> {
        let offsets = [
            ("OPEN", Offset::Open),
            ("CLOSE", Offset::Close),
            ("CLOSETODAY", Offset::CloseToday),
        ];
        let request = OrderRequest {
            symbol: symbol(s)?,
            direction: parse(
                &[("BUY", Direction::Buy), ("SELL", Direction::Sell)],
                "direction",
                direction,
            )?,
            offset: parse(&offsets, "offset", offset)?,
            volume,
            price_type: parse(
                &[
                    ("LIMIT", PriceType::Limit),
                    ("ANY", PriceType::Market),
                    ("BEST", PriceType::Best),
                    ("FIVELEVEL", PriceType::FiveLevel),
                ],
                "price_type",
                price_type,
            )?,
            limit_price,
            time_condition: parse(
                &[("GFD", TimeCondition::Gfd), ("IOC", TimeCondition::Ioc)],
                "time_condition",
                time_condition,
            )?,
            volume_condition: parse(
                &[("ANY", VolumeCondition::Any), ("ALL", VolumeCondition::All)],
                "volume_condition",
                volume_condition,
            )?,
            is_swap_order,
            offset_leg2: offset_leg2
                .map(|o| parse(&offsets, "offset_leg2", o))
                .transpose()?,
            order_id: Some(OrderId::from(order_id)),
        };
        let key = self.key(i)?;
        let prepared = self
            .session
            .core_mut()
            .prepare_insert(&key, request)
            .map_err(td_err)?;
        Ok(Prepared(Some(prepared)))
    }

    // ------------------------------------------------------------------
    // 目标持仓与追单任务：状态机在核心，Python 的任务类只是门面。

    /// `TargetPosTask`。参数已由 Python 侧照原版检查；`price` 是 ACTIVE、PASSIVE 或 CUSTOM。
    #[pyo3(signature = (i, s, price, offset_priority, min_volume, max_volume, support_open_min_volume, channels, root, insert_timeout, local_time))]
    #[allow(clippy::too_many_arguments)]
    fn spawn_target_pos(
        &mut self,
        i: usize,
        s: &str,
        price: &str,
        offset_priority: &str,
        min_volume: Option<i64>,
        max_volume: Option<i64>,
        support_open_min_volume: bool,
        channels: (bool, bool, bool),
        root: bool,
        insert_timeout: f64,
        local_time: f64,
    ) -> PyResult<u64> {
        let spec = TargetPosSpec {
            account: self.key(i)?,
            symbol: symbol(s)?,
            price: task_price(price)?,
            offset_priority: offset_priority.to_owned(),
            min_volume,
            max_volume,
            support_open_min_volume,
            channels: TaskChannels {
                trade: channels.0,
                trade_objs: channels.1,
                target_volume: channels.2,
                ..TaskChannels::default()
            },
            root,
            insert_timeout_ns: seconds_ns(insert_timeout),
            local_time_ns: seconds_ns(local_time),
        };
        let id = self.session.core_mut().spawn_target_pos(spec);
        Ok(id.map_err(core_err)?.raw())
    }

    /// `InsertOrderUntilAllTradedTask`。
    #[pyo3(signature = (i, s, direction, offset, volume, min_volume, max_volume, price, channels, root, insert_timeout))]
    #[allow(clippy::too_many_arguments)]
    fn spawn_chase(
        &mut self,
        i: usize,
        s: &str,
        direction: &str,
        offset: &str,
        volume: i64,
        min_volume: Option<i64>,
        max_volume: Option<i64>,
        price: &str,
        channels: (bool, bool),
        root: bool,
        insert_timeout: f64,
    ) -> PyResult<u64> {
        let spec = ChaseSpec {
            account: self.key(i)?,
            symbol: symbol(s)?,
            direction: parse(DIRECTIONS, "direction", direction)?,
            offset: parse(OFFSETS, "offset", offset)?,
            volume,
            min_volume,
            max_volume,
            price: task_price(price)?,
            channels: TaskChannels {
                trade: channels.0,
                trade_objs: channels.1,
                ..TaskChannels::default()
            },
            root,
            insert_timeout_ns: seconds_ns(insert_timeout),
        };
        let id = self.session.core_mut().spawn_chase(spec);
        Ok(id.map_err(core_err)?.raw())
    }

    /// `InsertOrderTask`。`channels` 是（委托通道，成交手数通道，成交通道）。
    #[pyo3(signature = (i, s, direction, offset, volume, limit_price, channels, root))]
    #[allow(clippy::too_many_arguments)]
    fn spawn_insert(
        &mut self,
        i: usize,
        s: &str,
        direction: &str,
        offset: &str,
        volume: i64,
        limit_price: Option<f64>,
        channels: (bool, bool, bool),
        root: bool,
    ) -> PyResult<u64> {
        let spec = InsertSpec {
            account: self.key(i)?,
            symbol: symbol(s)?,
            direction: parse(DIRECTIONS, "direction", direction)?,
            offset: parse(OFFSETS, "offset", offset)?,
            volume,
            limit_price,
            channels: TaskChannels {
                order: channels.0,
                trade: channels.1,
                trade_objs: channels.2,
                ..TaskChannels::default()
            },
            root,
        };
        let id = self.session.core_mut().spawn_insert(spec);
        Ok(id.map_err(core_err)?.raw())
    }

    fn set_target_volume(&mut self, task: u64, volume: i64) -> PyResult<()> {
        let core = self.session.core_mut();
        core.set_target_volume(TaskId::from_raw(task), volume)
            .map_err(|e| PyException::new_err(e.to_string()))
    }

    fn cancel_task(&mut self, task: u64) -> bool {
        self.session.core_mut().cancel_task(TaskId::from_raw(task))
    }

    fn task_done(&self, task: u64) -> bool {
        self.session.core().task_done(TaskId::from_raw(task))
    }

    fn cancel_root_tasks(&mut self) {
        self.session.core_mut().cancel_root_tasks();
    }

    fn root_tasks_alive(&self) -> bool {
        self.session.core().root_tasks_alive()
    }

    /// 最早的任务超时距现在的秒数；没有时为 None。
    fn task_timeout(&self) -> Option<f64> {
        let deadline = self.session.core().next_task_deadline()?;
        Some((deadline - task_clock().monotonic_ns).max(0) as f64 / 1e9)
    }

    /// 一轮交付之后的通知（原版 `_notify` 的位置）：`any` 是不带对象的通知是否收到，`updated` 是否是业务更新。
    /// 实时模式下目标持仓的行情时间按该合约的 Quote 在异步范围里是否有变化记录。
    fn tasks_round(&mut self, any: bool, updated: bool) -> PyResult<()> {
        let mut changed = Vec::new();
        // 回测的 Notify::Time 只按本轮 any 唤醒，目标任务已在开始时订阅 Quote。
        if !self.is_backtest {
            for s in self.session.core().tasks_watched_quotes() {
                let quote = self.session.core_mut().quote(&s).map_err(core_err)?;
                if self.scope(true).object(&Live::Quote(quote), &[]) {
                    changed.push(s);
                }
            }
        }
        let core = self.session.core_mut();
        core.tasks_round(any, updated, &changed, task_clock());
        Ok(())
    }

    /// 推进任务直到有一个动作交给 Python（元组，第一项是种类），没有可做的事时返回 None。
    fn task_action<'py>(
        &mut self,
        py: Python<'py>,
    ) -> PyResult<Option<Bound<'py, pyo3::types::PyTuple>>> {
        let Some(action) = self.session.core_mut().task_action(task_clock()) else {
            return Ok(None);
        };
        let index = |key: &AccountKey| self.accounts.iter().position(|k| k == key);
        let text = |d: Direction| if d == Direction::Buy { "BUY" } else { "SELL" };
        let offset = |o: Offset| match o {
            Offset::Open => "OPEN",
            Offset::Close => "CLOSE",
            Offset::CloseToday => "CLOSETODAY",
        };
        let tuple = match action {
            TaskAction::Quote { symbol } => ("quote", symbol.to_string()).into_pyobject(py)?,
            TaskAction::Price { task, direction } => {
                ("price", task.raw(), text(direction)).into_pyobject(py)?
            }
            TaskAction::Random { low, high } => ("random", low, high).into_pyobject(py)?,
            TaskAction::Insert {
                account,
                symbol,
                direction,
                offset: o,
                volume,
                limit_price,
            } => (
                "insert",
                index(&account),
                symbol.to_string(),
                text(direction),
                offset(o),
                volume,
                limit_price,
            )
                .into_pyobject(py)?,
            TaskAction::Cancel { account, order_id } => {
                ("cancel", index(&account), order_id.to_string()).into_pyobject(py)?
            }
            TaskAction::Warn(message) => ("warn", message).into_pyobject(py)?,
            TaskAction::Traded { task, volume } => {
                ("traded", task.raw(), volume).into_pyobject(py)?
            }
            TaskAction::TradeObjs {
                task,
                account,
                order_id,
                trade_ids,
            } => (
                "trade_objs",
                task.raw(),
                index(&account),
                order_id.to_string(),
                trade_ids.iter().map(|t| t.to_string()).collect::<Vec<_>>(),
            )
                .into_pyobject(py)?,
            TaskAction::OrderSnapshot {
                task,
                account,
                order_id,
            } => (
                "snapshot",
                task.raw(),
                index(&account),
                order_id.to_string(),
            )
                .into_pyobject(py)?,
            TaskAction::TargetDone { task, volume } => {
                ("target_done", task.raw(), volume).into_pyobject(py)?
            }
            TaskAction::Finished {
                task,
                outcome,
                raise,
            } => {
                let (kind, error) = match outcome {
                    TaskOutcome::Done => ("done", py.None()),
                    TaskOutcome::Cancelled => ("cancelled", py.None()),
                    TaskOutcome::Failed(TaskError::Host(h)) => {
                        ("failed", h.into_pyobject(py)?.into_any().unbind())
                    }
                    TaskOutcome::Failed(TaskError::Message(m)) => {
                        ("failed", m.into_pyobject(py)?.into_any().unbind())
                    }
                };
                ("finished", task.raw(), kind, error, raise).into_pyobject(py)?
            }
            TaskAction::Exited { task } => ("exited", task.raw()).into_pyobject(py)?,
        };
        Ok(Some(tuple))
    }

    /// 回答上一个需要结果的动作：`kind` 是 done、price、random、inserted 或 failed（`value` 是 Python 保存
    /// 异常的句柄）。
    fn task_reply(&mut self, kind: &str, value: &Bound<'_, PyAny>) -> PyResult<()> {
        let reply = match kind {
            "done" => TaskReply::Done,
            "price" => TaskReply::Price(value.extract()?),
            "random" => TaskReply::Random(value.extract()?),
            "inserted" => TaskReply::Inserted(OrderId::from(value.extract::<String>()?)),
            "failed" => TaskReply::Failed(value.extract()?),
            other => return Err(PyValueError::new_err(format!("未知的回答 {other}"))),
        };
        self.session.core_mut().task_reply(reply);
        Ok(())
    }

    /// 准备撤单。
    fn prepare_cancel(&mut self, i: usize, order_id: &str) -> PyResult<Prepared> {
        let account = self.key(i)?;
        let prepared = self
            .session
            .core_mut()
            .prepare_cancel(&CancelOrder {
                account,
                order_id: OrderId::from(order_id),
            })
            .map_err(core_err)?;
        Ok(Prepared(Some(prepared)))
    }

    /// 提交凭证：下单返回 Pending 委托，撤单返回 None。来源未就绪时照原版排队。
    fn commit(&mut self, prepared: &mut Prepared) -> PyResult<Option<LiveObject>> {
        let prepared = prepared
            .0
            .take()
            .ok_or_else(|| PyValueError::new_err("交易凭证已经用过"))?;
        let commit = self
            .session
            .core_mut()
            .commit_trade(prepared)
            .map_err(core_err)?;
        Ok(commit.order.map(|o| LiveObject::new(Live::Order(o))))
    }

    /// 设置交易所风控规则。
    #[pyo3(signature = (i, exchange, enable, count_limit=None, insert_order_count_limit=None, cancel_order_count_limit=None, cancel_order_percent_limit=None, trade_units_limit=None, trade_position_ratio_limit=None))]
    #[allow(clippy::too_many_arguments)]
    fn set_risk_rule(
        &mut self,
        i: usize,
        exchange: &str,
        enable: bool,
        count_limit: Option<i64>,
        insert_order_count_limit: Option<i64>,
        cancel_order_count_limit: Option<i64>,
        cancel_order_percent_limit: Option<f64>,
        trade_units_limit: Option<i64>,
        trade_position_ratio_limit: Option<f64>,
    ) -> PyResult<(LiveObject, RiskUpdate)> {
        let key = self.key(i)?;
        let update = ExchangeRiskUpdate {
            count_limit,
            insert_order_count_limit,
            cancel_order_count_limit,
            cancel_order_percent_limit,
            trade_units_limit,
            trade_position_ratio_limit,
            ..ExchangeRiskUpdate::new(exchange, enable)
        };
        let core = self.session.core_mut();
        core.set_exchange_risk(&key, update.clone())
            .map_err(core_err)?;
        let rule = core
            .exchange_risk(&key, &ExchangeId::from(exchange))
            .map_err(core_err)?;
        Ok((
            LiveObject::new(Live::ExchangeRisk(rule)),
            RiskUpdate(i, update),
        ))
    }

    /// 已发布的规则是否已经反映这次请求。
    fn risk_applied(&self, update: &RiskUpdate) -> PyResult<bool> {
        let key = self.key(update.0)?;
        self.session
            .core()
            .exchange_risk_applied(&key, &update.1)
            .map_err(core_err)
    }

    /// 禁用屏幕输出时仍在同一交付点消费事件，避免为打印创建 Python 字典。
    fn discard_sim_events(&mut self) {
        drop(self.session.core_mut().take_sim_events());
    }

    /// 取走委托事件，每个是（账户序号，是否已结束，委托字典）。屏幕输出的文案在 Python 侧照原版生成。
    fn take_sim_events<'py>(
        &mut self,
        py: Python<'py>,
    ) -> PyResult<Vec<(usize, bool, Bound<'py, PyDict>)>> {
        let events = self.session.core_mut().take_sim_events();
        events
            .into_iter()
            .map(|e| {
                let finished = e.order.status == OrderStatus::Finished;
                debug_assert!(finished || e.cause != SimEventCause::Settle);
                let index = self.accounts.iter().position(|k| *k == e.account);
                Ok((
                    index.expect("事件来自登记过的账户"),
                    finished,
                    sim_dict(py, e.order.items())?,
                ))
            })
            .collect()
    }

    fn sim_set_commission(&mut self, i: usize, s: &str, commission: f64) -> PyResult<f64> {
        let key = self.key(i)?;
        let mut sim = self.session.core_mut().sim(&key).map_err(core_err)?;
        sim.set_commission(&symbol(s)?, commission)
            .map_err(core_err)
    }

    /// 返回核心是否安装了一轮更新。安装了的话它成为待交付的一轮，由 Python 按内部等待交付。
    fn sim_set_margin(&mut self, i: usize, s: &str, margin: f64) -> PyResult<bool> {
        let key = self.key(i)?;
        let mut sim = self.session.core_mut().sim(&key).map_err(core_err)?;
        let set = sim.set_margin(&symbol(s)?, margin).map_err(core_err)?;
        let updated = set.update.is_some();
        if let Some(pulse) = set.update {
            self.pending = Some(pulse);
        }
        Ok(updated)
    }

    fn sim_commission(&mut self, i: usize, s: &str) -> PyResult<f64> {
        let key = self.key(i)?;
        let sim = self.session.core_mut().sim(&key).map_err(core_err)?;
        Ok(sim.commission(&symbol(s)?).unwrap_or(f64::NAN))
    }

    fn sim_margin(&mut self, i: usize, s: &str) -> PyResult<f64> {
        let key = self.key(i)?;
        let sim = self.session.core_mut().sim(&key).map_err(core_err)?;
        Ok(sim.margin(&symbol(s)?).unwrap_or(f64::NAN))
    }

    /// `TqSim.trade_log`：交易日 → {"trades": [...], "account": {...}, "positions": {合约: {...}}}。
    fn sim_trade_log<'py>(&mut self, py: Python<'py>, i: usize) -> PyResult<Bound<'py, PyDict>> {
        let key = self.key(i)?;
        let sim = self.session.core_mut().sim(&key).map_err(core_err)?;
        trade_log_dict(py, sim.trade_log(), true)
    }

    /// `TqSim.tqsdk_stat`：结算报告之前是空字典。
    fn sim_stat<'py>(&mut self, py: Python<'py>, i: usize) -> PyResult<Bound<'py, PyDict>> {
        let key = self.key(i)?;
        let sim = self.session.core_mut().sim(&key).map_err(core_err)?;
        match sim.stat() {
            Some(stat) => sim_dict(py, stat.items()),
            None => Ok(PyDict::new(py)),
        }
    }

    /// 对象上的模拟账户辅助键；不是辅助键或没有值时返回 None。
    fn sim_extra(
        &mut self,
        py: Python<'_>,
        i: usize,
        obj: &LiveObject,
        name: &str,
    ) -> PyResult<Option<Py<PyAny>>> {
        let key = self.key(i)?;
        let sim = self.session.core_mut().sim(&key).map_err(core_err)?;
        let value = match &obj.live {
            Live::Position(r) => {
                let symbol = r.with(|p| p.symbol.clone());
                sim.position_extra(&symbol).and_then(|x| match name {
                    "last_price" => Some(SimValue::F64(x.last_price)),
                    "underlying_last_price" => Some(SimValue::F64(x.underlying_last_price)),
                    "future_margin" => Some(SimValue::F64(x.future_margin)),
                    _ => None,
                })
            }
            Live::Order(r) => {
                let id = r.with(|o| o.order_id.clone());
                sim.order_extra(&id).and_then(|x| match name {
                    "frozen_margin" => Some(SimValue::F64(x.frozen_margin)),
                    "frozen_premium" => Some(SimValue::F64(x.frozen_premium)),
                    "user_id" => Some(SimValue::Str(x.user_id)),
                    _ => None,
                })
            }
            Live::Trade(r) => {
                let id = r.with(|t| t.trade_id.clone());
                sim.trade_extra(&id).and_then(|x| match name {
                    "commission" => Some(SimValue::F64(x.commission)),
                    "user_id" => Some(SimValue::Str(x.user_id)),
                    _ => None,
                })
            }
            _ => None,
        };
        value.map(|v| sim_value(py, v)).transpose()
    }

    /// 多合约视图各位置的值：占位为 None，否则是 DataFrame 数值列顺序的值，取自
    /// `MultiKlineRows::kline` 与 `row_ids`。
    fn _multi_rows(&self, window: u64) -> PyResult<Vec<Option<Vec<f64>>>> {
        let view = &self.multi(window)?.view;
        let members = view.spec().symbols.len();
        view.with_rows(|rows| {
            (0..rows.len())
                .map(|i| {
                    let ids = rows.row_ids(i)?;
                    let mut out = Vec::new();
                    for (m, id) in ids.iter().enumerate().take(members) {
                        let k = rows.kline(i, m)?;
                        if m == 0 {
                            out.extend([k.datetime_ns as f64, *id as f64]);
                        } else {
                            out.push(*id as f64);
                        }
                        out.extend([
                            k.open,
                            k.high,
                            k.low,
                            k.close,
                            k.volume as f64,
                            k.open_oi,
                            k.close_oi,
                        ]);
                    }
                    Some(out)
                })
                .collect()
        })
        .map_err(core_err)
    }

    /// 窗口当前的复制导出，列顺序同 DataFrame 的数值列。
    fn _copy_export(&self, window: u64) -> PyResult<Vec<Vec<f64>>> {
        self.window(window)?.series.copy_export().map_err(core_err)
    }

    fn _diagnostics<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = self.session.core().diagnostics();
        let out = PyDict::new(py);
        out.set_item("series_allocated_bytes", d.series_allocated_bytes)?;
        out.set_item("retired_bytes", d.retired_bytes)?;
        out.set_item("consolidations", d.consolidations)?;
        out.set_item("export_windows", d.export_windows)?;
        out.set_item("export_pending", d.export_pending)?;
        out.set_item("publishes_blocked", d.publishes_blocked)?;
        out.set_item("last_update", self.session.core().last_update().get())?;
        out.set_item("requests_pending", d.requests_pending)?;
        out.set_item("requests_cancelled", d.requests_cancelled)?;
        out.set_item("query_cache_hits", d.query_cache_hits)?;
        Ok(out)
    }

    fn _fail_next_bind(&mut self, after_windows: usize) {
        self.fail_bind_at = Some(after_windows);
    }
}

impl Core {
    /// 一轮发布之后：记下各交易对象最近一次存在的版本，被删除的对象生成退役版本；记下本轮的
    /// 服务端通知。
    fn track(&mut self, pulse: &DataPulse) {
        for change in pulse.changes() {
            let (live, frozen, present) = match change {
                DataChange::Account { value, .. } => (
                    Live::Account(value.live().clone()),
                    Frozen::Account(value.clone()),
                    value.is_present(),
                ),
                DataChange::Position { value, .. } => (
                    Live::Position(value.live().clone()),
                    Frozen::Position(value.clone()),
                    value.is_present(),
                ),
                DataChange::Order { value, .. } => (
                    Live::Order(value.live().clone()),
                    Frozen::Order(value.clone()),
                    value.is_present(),
                ),
                DataChange::Trade { value, .. } => (
                    Live::Trade(value.live().clone()),
                    Frozen::Trade(value.clone()),
                    value.is_present(),
                ),
                DataChange::ExchangeRisk { value, .. } => (
                    Live::ExchangeRisk(value.live().clone()),
                    Frozen::ExchangeRisk(value.clone()),
                    value.is_present(),
                ),
                DataChange::SymbolRisk { value, .. } => (
                    Live::SymbolRisk(value.live().clone()),
                    Frozen::SymbolRisk(value.clone()),
                    value.is_present(),
                ),
                _ => continue,
            };
            if present {
                self.latest.insert(live, frozen);
            } else if let Some(old) = self.latest.remove(&live) {
                self.retired.push((live, old));
            }
        }
        self.notifies
            .extend(pulse.notifications().map(|(source, value)| {
                let index = match source {
                    ConnectionSource::Trade(key) => self.accounts.iter().position(|k| k == key),
                    _ => None,
                };
                (index, value.clone())
            }));
    }

    /// 本轮线上给出了被赋值的键时，赋值被覆盖（原版 `_merge_diff`）：线上的值与赋的值相同时 diff 被
    /// reduce 掉，不算变化；不同时算变化，即使与赋值前的值相同。
    fn settle_overlays(
        &mut self,
        py: Python<'_>,
        pulse: &DataPulse,
        scope: &mut Scope,
    ) -> PyResult<()> {
        let mut result = Ok(());
        self.overlaid.retain(|obj| {
            let obj = obj.get();
            let mut overlay = obj.overlay.lock().expect("不跨线程持有");
            overlay.retain(|(name, value)| {
                if result.is_err() || !obj.live.written(pulse, name) {
                    return true;
                }
                let current = match obj.value(py, name) {
                    Ok(Some(v)) => Some(v),
                    Ok(None) => obj
                        .live
                        .extra_fields()
                        .into_iter()
                        .find(|(k, _)| k == name)
                        .map(|(_, v)| extra_value(py, &v))
                        .transpose()
                        .unwrap_or_else(|e| {
                            result = Err(e);
                            None
                        }),
                    Err(e) => {
                        result = Err(e);
                        return true;
                    }
                };
                match changes::same(py, current.as_ref(), Some(value)) {
                    Ok(same) => scope.force(&obj.live, name, !same),
                    Err(e) => result = Err(e),
                }
                false
            });
            !overlay.is_empty()
        });
        result
    }

    fn scope(&self, in_task: bool) -> &Scope {
        if in_task {
            self.async_scope.as_ref().unwrap_or(&self.sync_scope)
        } else {
            &self.sync_scope
        }
    }

    fn window(&self, window: u64) -> PyResult<&Window> {
        self.windows
            .get(&window)
            .ok_or_else(|| PyException::new_err(format!("窗口 {window} 不存在")))
    }

    fn multi(&self, window: u64) -> PyResult<&MultiWindow> {
        self.multis
            .get(&window)
            .ok_or_else(|| PyException::new_err(format!("多合约窗口 {window} 不存在")))
    }

    fn frame(&self, window: u64) -> PyResult<&Frame> {
        match self.windows.get(&window) {
            Some(w) => Ok(&w.frame),
            None => Ok(&self.multi(window)?.frame),
        }
    }

    fn frames(&self) -> impl Iterator<Item = (u64, &Frame)> {
        let single = self.windows.iter().map(|(id, w)| (*id, &w.frame));
        single.chain(self.multis.iter().map(|(id, w)| (*id, &w.frame)))
    }

    /// 注销窗口的导出登记，绑定不再持有它。DataFrame 停在最后一次绑定的状态。
    fn drop_window(&mut self, id: u64) -> PyResult<()> {
        if self.multis.remove(&id).is_some() {
            return Ok(());
        }
        let w = self.windows.remove(&id).expect("窗口存在");
        match w.export {
            Some(export) => self
                .session
                .core_mut()
                .unregister_export(export)
                .map_err(core_err),
            None => Ok(()),
        }
    }

    fn open(&mut self, py: Python<'_>, window: Window) -> PyResult<(u64, Py<PyAny>)> {
        let id = self.next_window;
        self.next_window += 1;
        self.windows.insert(id, window);
        // 登记之后立即绑定（同一个 UpdateId），新窗口可能引起同分区其他窗口的搬移。
        let attached = self
            .bind(py)
            .and_then(|()| self.windows.get_mut(&id).expect("刚插入").attach(py));
        match attached {
            Ok(df) => Ok((id, df)),
            Err(e) => {
                if self.windows.contains_key(&id) {
                    self.drop_window(id)?;
                }
                Err(e)
            }
        }
    }

    /// 预检、清除列缓存、释放退役凭据，准备导出，逐个绑定列出的窗口并确认，完成。
    /// 任一步失败时准备结果被丢弃，核心保持导出未完成，下一次重做时全部列出的窗口按 Rebuild 处理。
    fn bind(&mut self, py: Python<'_>) -> PyResult<()> {
        let broken: Vec<u64> = self
            .frames()
            .filter(|(_, f)| f.df.is_some() && !f.headers_intact(py))
            .map(|(id, _)| id)
            .collect();
        if !broken.is_empty() {
            // 不再对它做指针写入。注销后其余窗口的绑定可以继续。
            for id in broken {
                self.drop_window(id)?;
            }
            return Err(PyException::new_err(frame::REWRITTEN));
        }
        for (_, f) in self.frames() {
            f.precheck(py)?;
        }
        let pulse = self.pending.as_ref().or(self.last.as_ref()).cloned();
        let ready = self.prepare_adjust()?;
        let update = self.session.core().last_update();
        let mut prepared = self
            .session
            .core_mut()
            .prepare_exports(update)
            .map_err(core_err)?;
        let listed: Vec<_> = prepared
            .windows()
            .iter()
            .map(|w| (w.window().clone(), w.continuity(), w.first_logical_id()))
            .collect();
        for (n, (export, continuity, first)) in listed.into_iter().enumerate() {
            let (&id, window) = self
                .windows
                .iter_mut()
                .find(|(_, w)| w.export.as_ref() == Some(&export))
                .expect("列出的窗口都由本绑定登记");
            let change = pulse.as_ref().and_then(|p| window.series.change(p));
            let adjust = window.adjusted().then(|| AdjustContext {
                table: self.dividends.get(window.symbol()),
                back_factor: self
                    .back_factors
                    .entry(window.symbol().to_owned())
                    .or_insert(1.0),
                chart_ready: ready.contains(&id),
            });
            if let Err(e) = window.bind(py, &prepared, continuity, first, change, adjust) {
                if window.frame.broken {
                    drop(prepared);
                    self.drop_window(id)?;
                }
                return Err(e);
            }
            if self.fail_bind_at == Some(n) {
                self.fail_bind_at = None;
                return Err(PyException::new_err("测试注入的绑定失败"));
            }
            prepared.acknowledge(&export).map_err(core_err)?;
        }
        prepared.complete().map_err(core_err)?;
        // 复制绑定的单合约窗口：不经导出准备，直接读序列。
        let mut failed = None;
        for (n, (&id, window)) in self
            .windows
            .iter_mut()
            .filter(|(_, w)| w.export.is_none())
            .enumerate()
        {
            let change = pulse.as_ref().and_then(|p| window.series.change(p));
            let adjust = window.adjusted().then(|| AdjustContext {
                table: self.dividends.get(window.symbol()),
                back_factor: self
                    .back_factors
                    .entry(window.symbol().to_owned())
                    .or_insert(1.0),
                chart_ready: ready.contains(&id),
            });
            if let Err(e) = window.bind_copy(py, change, adjust) {
                failed = Some(e);
                break;
            }
            if self.fail_bind_at == Some(n) {
                self.fail_bind_at = None;
                failed = Some(PyException::new_err("测试注入的绑定失败"));
                break;
            }
        }
        if let Some(e) = failed {
            // 下一次绑定把全部窗口整窗重写。
            self.windows.values_mut().for_each(|w| w.rewrite_next());
            return Err(e);
        }
        // 然后刷新多合约窗口。
        let mut broken = None;
        for (&id, w) in self.multis.iter_mut().filter(|(_, w)| w.frame.df.is_some()) {
            let change = pulse.as_ref().and_then(|p| p.multi_change(&w.view));
            if let Err(e) = w.bind(py, change.as_ref()) {
                broken = Some((id, w.frame.broken, e));
                break;
            }
        }
        match broken {
            None => Ok(()),
            Some((id, dropped, e)) => {
                if dropped {
                    self.multis.remove(&id);
                }
                Err(e)
            }
        }
    }

    /// 绑定前读取复权窗口需要的会话状态（准备导出之后核心被借用）：合约是股票或基金时生成除权表
    /// （只读已发布的值，与 Python 读 `_data.quotes` 相同，不订阅）。返回 chart 已就绪的
    /// 复权窗口。
    fn prepare_adjust(&mut self) -> PyResult<Vec<u64>> {
        let mut ready = Vec::new();
        for (id, w) in self.windows.iter().filter(|(_, w)| w.adjusted()) {
            let core = self.session.core();
            if w.series.ready(core).map_err(core_err)? {
                ready.push(*id);
            }
            if self.dividends.contains_key(w.symbol()) {
                continue;
            }
            let quote = core.published_quote(&symbol(w.symbol())?);
            if let Some(q) = quote
                .filter(|q| matches!(q.ins_class, InstrumentClass::Stock | InstrumentClass::Fund))
            {
                let table = DividendTable::parse(&q.stock_dividend_ratio, &q.cash_dividend_ratio)
                    .map_err(core_err)?;
                self.dividends.insert(w.symbol().to_owned(), table);
            }
        }
        Ok(ready)
    }

    fn open_multi(&mut self, py: Python<'_>, window: MultiWindow) -> PyResult<(u64, Py<PyAny>)> {
        let id = self.next_window;
        self.next_window += 1;
        // 先完成可能未完成的绑定，再整窗写入并组装（新视图在同一个 UpdateId 下首次出现）。
        self.bind(py)?;
        let mut window = window;
        let df = window.attach(py)?;
        self.multis.insert(id, window);
        Ok((id, df))
    }

    /// fixture 声明的唯一账户。
    fn rid(&mut self, id: RequestId) -> u64 {
        let n = self.core_ids.len() as u64 + 1;
        self.py_ids.insert(id, n);
        self.core_ids.insert(n, id);
        n
    }

    fn req(&self, id: u64) -> PyResult<RequestId> {
        self.core_ids
            .get(&id)
            .copied()
            .ok_or_else(|| PyValueError::new_err(format!("请求 {id} 不存在")))
    }

    fn key(&self, i: usize) -> PyResult<AccountKey> {
        self.accounts
            .get(i)
            .cloned()
            .ok_or_else(|| PyValueError::new_err(format!("没有第 {i} 个账户")))
    }

    fn source_of(&self, account: Option<usize>) -> PyResult<ConnectionSource> {
        Ok(match account {
            None => ConnectionSource::Market,
            Some(i) => ConnectionSource::Trade(self.key(i)?),
        })
    }
}

/// ndarray 结构体核对，单独提供给测试。不符时抛出异常。
#[pyfunction]
fn _verify_column(
    array: &Bound<'_, PyAny>,
    pin: &Bound<'_, PyAny>,
    width: usize,
    data: usize,
) -> PyResult<()> {
    frame::verify_column(array, pin, width, data).map_err(PyException::new_err)
}

/// 对象种类的 Python 键（用于空对象）。
#[pyfunction]
fn _keys(kind: &str) -> Vec<&'static str> {
    project::keys(kind)
}

fn day_text(day: TradingDay) -> String {
    let d = day.yyyymmdd();
    format!("{:04}-{:02}-{:02}", d / 10000, d / 100 % 100, d % 100)
}

/// `TqSim.trade_log` 的形状：交易日 → {"trades": [...], "account": {...}, "positions": {合约: {...}}}。
fn trade_log_dict<'py>(
    py: Python<'py>,
    trade_log: &BTreeMap<TradingDay, tqsdk_rs::component::sim::SimDayLog>,
    include_trades: bool,
) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    for (day, log) in trade_log {
        let entry = PyDict::new(py);
        if include_trades {
            let trades = log
                .trades
                .iter()
                .map(|t| sim_dict(py, t.items()))
                .collect::<PyResult<Vec<_>>>()?;
            entry.set_item("trades", trades)?;
        }
        entry.set_item("account", sim_dict(py, log.account.items())?)?;
        let positions = PyDict::new(py);
        for p in &log.positions {
            let symbol = format!("{}.{}", p.exchange_id, p.instrument_id);
            // 日志里的持仓补上 pos_long、pos_short（原版 `SimTradeBase.settle`），排在最后。
            let mut items = p.items();
            items.push(("pos_long", SimValue::I64(p.pos_long_his + p.pos_long_today)));
            items.push((
                "pos_short",
                SimValue::I64(p.pos_short_his + p.pos_short_today),
            ));
            positions.set_item(symbol, sim_dict(py, items)?)?;
        }
        entry.set_item("positions", positions)?;
        out.set_item(day_text(*day), entry)?;
    }
    Ok(out)
}

/// 只有普通字符串和空值的列已经符合协议。字符串子类留给 Python 按原顺序执行 str()。
#[pyfunction]
fn _replay_text_ready(values: &Bound<'_, PyList>) -> bool {
    values
        .iter()
        .all(|v| v.is_exact_instance_of::<pyo3::types::PyString>() || v.is_none())
}

/// 固定委托回放的各列，由 `tqsdk_rs.ext.replay_orders` 从 DataFrame 取出。
#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct ReplayColumns<'py> {
    seq: numpy::PyReadonlyArray1<'py, i64>,
    bar_id: numpy::PyReadonlyArray1<'py, i64>,
    bar_ns: numpy::PyReadonlyArray1<'py, i64>,
    kind: Bound<'py, PyList>,
    order_id: Bound<'py, PyList>,
    direction: Bound<'py, PyList>,
    offset: Bound<'py, PyList>,
    volume: Vec<Option<i64>>,
    price_type: Bound<'py, PyList>,
    limit_price: Vec<Option<f64>>,
    time_condition: Bound<'py, PyList>,
    volume_condition: Bound<'py, PyList>,
}

/// 固定委托回放：转换参数，释放 GIL 运行 Rust 的 `replay_orders`，结果转成字典，由
/// `tqsdk_rs.ext.replay_orders` 组装成表。
#[pyfunction]
#[allow(clippy::too_many_arguments)]
fn replay_orders<'py>(
    py: Python<'py>,
    source: &str,
    start_ns: i64,
    end_ns: i64,
    symbol: &str,
    duration_seconds: u64,
    data_length: usize,
    init_balance: f64,
    account_id: &str,
    preload: Vec<String>,
    commission: Vec<(String, f64)>,
    margin: Vec<(String, f64)>,
    commands: ReplayColumns<'py>,
) -> PyResult<Bound<'py, PyDict>> {
    use tqsdk_rs::component::{ReplayCommand, ReplayRun};
    let sym = |s: &str| Symbol::new(s).map_err(core_err);
    let symbols = |v: Vec<(String, f64)>| -> PyResult<Vec<(Symbol, f64)>> {
        v.into_iter().map(|(s, x)| Ok((sym(&s)?, x))).collect()
    };
    let run = ReplayRun {
        backtest: BacktestSpec::from_instants(start_ns, end_ns).map_err(core_err)?,
        symbol: sym(symbol)?,
        duration: Duration::from_secs(duration_seconds),
        width: data_length,
        account: TradingAccount::local_sim_with(account_id, init_balance).map_err(core_err)?,
        preload: preload.iter().map(|s| sym(s)).collect::<PyResult<_>>()?,
        commission: symbols(commission)?,
        margin: symbols(margin)?,
    };
    let c = &commands;
    let seq = c.seq.as_slice()?;
    let bar_id = c.bar_id.as_slice()?;
    let bar_ns = c.bar_ns.as_slice()?;
    if seq.iter().any(|&n| n < 0) {
        return Err(pyo3::exceptions::PyTypeError::new_err(
            "failed to extract field ReplayColumns.seq",
        ));
    }
    let len = seq.len();
    if [
        bar_id.len(),
        bar_ns.len(),
        c.volume.len(),
        c.limit_price.len(),
        c.kind.len(),
        c.order_id.len(),
        c.direction.len(),
        c.offset.len(),
        c.price_type.len(),
        c.time_condition.len(),
        c.volume_condition.len(),
    ]
    .into_iter()
    .any(|l| l != len)
    {
        return Err(PyValueError::new_err("回放指令列长度不一致"));
    }
    let tape = (0..len)
        .map(|i| {
            ReplayCommand::from_wire(
                seq[i] as u64,
                bar_id[i],
                bar_ns[i],
                c.kind.get_item(i)?.extract()?,
                c.order_id.get_item(i)?.extract()?,
                &run.symbol,
                c.direction.get_item(i)?.extract()?,
                c.offset.get_item(i)?.extract()?,
                c.volume[i],
                c.price_type.get_item(i)?.extract()?,
                c.limit_price[i],
                c.time_condition.get_item(i)?.extract()?,
                c.volume_condition.get_item(i)?.extract()?,
            )
            .map_err(core_err)
        })
        .collect::<PyResult<Vec<_>>>()?;
    let case = Arc::new(OfflineCase::open(source).map_err(core_err)?);
    let result = py
        .detach(|| tqsdk_rs::component::replay_for_export(case, run, &tape))
        .map_err(core_err)?;
    let out = PyDict::new(py);
    let (stat, d) = match &result {
        tqsdk_rs::component::ReplayExport::Complete(full) => {
            replay::tables(py, full, &out)?;
            (&full.stat, &full.diagnostics)
        }
        tqsdk_rs::component::ReplayExport::Immediate(rows) => {
            replay::immediate(py, rows, &out)?;
            (&rows.stat, &rows.diagnostics)
        }
    };
    match stat {
        Some(stat) => out.set_item("stat", sim_dict(py, stat.items())?)?,
        None => out.set_item("stat", py.None())?,
    }
    let diagnostics = PyDict::new(py);
    diagnostics.set_item("input_id", d.input_id.as_str())?;
    diagnostics.set_item("rounds", d.rounds)?;
    diagnostics.set_item("setup_rounds", d.setup_rounds)?;
    diagnostics.set_item("commands", d.commands)?;
    out.set_item("diagnostics", diagnostics)?;
    Ok(out)
}

/// 校验一个快照目录（`OfflineCase::open`）；`ext.prepare_case` 在发布之前调用。
#[pyfunction]
fn check_case(path: &str) -> PyResult<()> {
    OfflineCase::open(path).map(|_| ()).map_err(core_err)
}

/// 快照里一个序列可以有的列与类型：周期为 0 是 Tick。
#[pyfunction]
fn case_columns(duration_ns: i64) -> Vec<(&'static str, &'static str)> {
    OfflineCase::columns(duration_ns)
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Core>()?;
    m.add_class::<LiveObject>()?;
    m.add_class::<query::OptionChain>()?;
    m.add_class::<ColumnPin>()?;
    m.add_class::<DerivedPin>()?;
    m.add_function(wrap_pyfunction!(_verify_column, m)?)?;
    m.add_function(wrap_pyfunction!(_keys, m)?)?;
    m.add_function(wrap_pyfunction!(_set_binding, m)?)?;
    m.add_function(wrap_pyfunction!(check_case, m)?)?;
    m.add_function(wrap_pyfunction!(case_columns, m)?)?;
    m.add_function(wrap_pyfunction!(_replay_text_ready, m)?)?;
    m.add_function(wrap_pyfunction!(replay_orders, m)?)?;
    Ok(())
}

/// 数据下载器的一格（原版 `DataDownloader._get_value` 的取值）：价格是浮点，量与持仓量是整数（线上是整数）。
fn cell(py: Python<'_>, price: Option<f64>, count: Option<f64>) -> PyResult<Py<PyAny>> {
    Ok(match (price, count) {
        (Some(p), _) => p.into_pyobject(py)?.into_any().unbind(),
        (None, Some(c)) if c.is_finite() => (c as i64).into_pyobject(py)?.into_any().unbind(),
        (None, Some(c)) => c.into_pyobject(py)?.into_any().unbind(),
        (None, None) => unreachable!("每一列不是价格就是量"),
    })
}

fn kline_values(py: Python<'_>, k: &Kline, fields: &[String]) -> PyResult<Vec<Py<PyAny>>> {
    fields
        .iter()
        .map(|f| match f.as_str() {
            "open" => cell(py, Some(k.open), None),
            "high" => cell(py, Some(k.high), None),
            "low" => cell(py, Some(k.low), None),
            "close" => cell(py, Some(k.close), None),
            "volume" => cell(py, None, Some(k.volume as f64)),
            "open_oi" => cell(py, None, Some(k.open_oi)),
            "close_oi" => cell(py, None, Some(k.close_oi)),
            other => Err(PyValueError::new_err(format!("不是 K 线的数据列：{other}"))),
        })
        .collect()
}

fn tick_values(py: Python<'_>, t: &Tick, fields: &[String]) -> PyResult<Vec<Py<PyAny>>> {
    let levels = [
        (t.bid_price1, t.bid_volume1, t.ask_price1, t.ask_volume1),
        (t.bid_price2, t.bid_volume2, t.ask_price2, t.ask_volume2),
        (t.bid_price3, t.bid_volume3, t.ask_price3, t.ask_volume3),
        (t.bid_price4, t.bid_volume4, t.ask_price4, t.ask_volume4),
        (t.bid_price5, t.bid_volume5, t.ask_price5, t.ask_volume5),
    ];
    fields
        .iter()
        .map(|f| {
            let level = |prefix: &str| {
                f.strip_prefix(prefix)
                    .and_then(|n| n.parse::<usize>().ok())
                    .filter(|n| (1..=5).contains(n))
                    .map(|n| levels[n - 1])
            };
            match f.as_str() {
                "last_price" => cell(py, Some(t.last_price), None),
                "highest" => cell(py, Some(t.highest), None),
                "lowest" => cell(py, Some(t.lowest), None),
                "average" => cell(py, Some(t.average), None),
                "volume" => cell(py, None, Some(t.volume as f64)),
                "amount" => cell(py, Some(t.amount), None),
                "open_interest" => cell(py, None, Some(t.open_interest)),
                _ => {
                    if let Some(l) = level("bid_price") {
                        cell(py, Some(l.0), None)
                    } else if let Some(l) = level("bid_volume") {
                        cell(py, None, Some(l.1 as f64))
                    } else if let Some(l) = level("ask_price") {
                        cell(py, Some(l.2), None)
                    } else if let Some(l) = level("ask_volume") {
                        cell(py, None, Some(l.3 as f64))
                    } else {
                        Err(PyValueError::new_err(format!("不是 Tick 的数据列：{f}")))
                    }
                }
            }
        })
        .collect()
}
