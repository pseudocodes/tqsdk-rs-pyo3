//! PyChangeWindow：同步与异步两个范围，内容是从 DataChange 归并出的索引，不保存数值。

use std::collections::{BTreeMap, HashMap, HashSet};

use pyo3::prelude::*;
use tqsdk_rs::*;

use crate::Live;
use crate::frame::{MultiWindow, Window};
use crate::project;

/// 一个对象在范围内的变化。
#[derive(Clone, Copy, Default)]
struct Touched {
    /// 变化字段的字段码位图（Quote 有 72 个字段）。
    fields: u128,
    /// 范围内从不存在变为存在。没有独立字段码的身份键按对象首次出现判断变化。
    /// 风控回报的身份字段可能后到，按实际写入的字段码判断。
    appeared: bool,
}

#[derive(Clone, Default)]
pub(crate) struct Scope {
    objects: HashMap<Live, Touched>,
    /// 序列分区（合约，周期秒；Tick 为 0）→ 范围内各轮的 SeriesChange。按分区而不是按窗口记录：
    /// Python 按 `klines.<合约>.<周期>` 路径查 diff，之后新建的同分区窗口也能看到此前累加的变化。
    series: HashMap<(String, i64), Vec<SeriesChange>>,
    /// 范围内 binding 有变化的多合约视图（各合约，周期秒）。Python 的 binding 在主合约分区路径之下。
    bindings: HashSet<(Vec<String>, i64)>,
    /// 范围内有任何对象或序列变化（`register_update_notify()` 不带对象时的投递条件）。
    any: bool,
    /// 集合视图：（账户，种类）→ 范围内有变化的成员键。
    collections: HashMap<(AccountKey, &'static str), HashSet<String>>,
    /// 范围内有效变化的附加字段（按对象）。
    extras: HashMap<Live, HashSet<String>>,
}

fn mask<F: Copy>(fields: &[F], code: impl Fn(F) -> u16) -> u128 {
    fields.iter().fold(0, |m, f| m | 1 << code(*f))
}

impl Scope {
    /// 一轮发布的变化。`presence` 记录各对象在上一次交付时是否存在，在这里更新。
    pub(crate) fn of(
        py: Python<'_>,
        pulse: &DataPulse,
        windows: &BTreeMap<u64, Window>,
        multis: &BTreeMap<u64, MultiWindow>,
        presence: &mut HashMap<Live, bool>,
        finished: &mut HashMap<Live, bool>,
    ) -> PyResult<Self> {
        let objs = py.import("tqsdk_rs.objs")?;
        let mut scope = Scope {
            any: !pulse.changes().is_empty(),
            ..Scope::default()
        };
        for change in pulse.changes() {
            let (live, fields, present) = match change {
                DataChange::Quote { value, fields } => (
                    Live::Quote(value.live().clone()),
                    mask(fields, |f| f as u16),
                    value.is_present(),
                ),
                DataChange::Account { value, fields } => (
                    Live::Account(value.live().clone()),
                    mask(fields, |f| f as u16),
                    value.is_present(),
                ),
                DataChange::Position { value, fields } => (
                    Live::Position(value.live().clone()),
                    mask(fields, |f| f as u16),
                    value.is_present(),
                ),
                DataChange::Order { value, fields } => (
                    Live::Order(value.live().clone()),
                    mask(fields, |f| f as u16),
                    value.is_present(),
                ),
                DataChange::Trade { value, fields } => (
                    Live::Trade(value.live().clone()),
                    mask(fields, |f| f as u16),
                    value.is_present(),
                ),
                DataChange::ExchangeRisk { value, fields } => (
                    Live::ExchangeRisk(value.live().clone()),
                    mask(fields, |f| f as u16),
                    value.is_present(),
                ),
                DataChange::SymbolRisk { value, fields } => (
                    Live::SymbolRisk(value.live().clone()),
                    mask(fields, |f| f as u16),
                    value.is_present(),
                ),
                DataChange::TradingStatus { value, fields } => (
                    Live::TradingStatus(value.live().clone()),
                    mask(fields, |f| f as u16),
                    value.is_present(),
                ),
                _ => continue,
            };
            let member = match change {
                DataChange::Position { value, .. } => Some(value.value().member_of()),
                DataChange::Order { value, .. } => Some(value.value().member_of()),
                DataChange::Trade { value, .. } => Some(value.value().member_of()),
                DataChange::ExchangeRisk { value, .. } => Some(value.value().member_of()),
                DataChange::SymbolRisk { value, .. } => Some(value.value().member_of()),
                _ => None,
            };
            if let Some((account, key)) = member {
                scope
                    .collections
                    .entry((account.clone(), live.kind()))
                    .or_default()
                    .insert(key);
            }
            let extras = match change {
                DataChange::Quote { value, .. } => pulse.extra_changed(value.live()),
                DataChange::Account { value, .. } => pulse.extra_changed(value.live()),
                DataChange::Position { value, .. } => pulse.extra_changed(value.live()),
                DataChange::Order { value, .. } => pulse.extra_changed(value.live()),
                DataChange::Trade { value, .. } => pulse.extra_changed(value.live()),
                _ => Vec::new(),
            };
            if !extras.is_empty() {
                scope
                    .extras
                    .insert(live.clone(), extras.into_iter().collect());
            }
            let was = presence.insert(live.clone(), present).unwrap_or(false);
            let appeared = present && !was;
            // 原版 `_merge_diff`（reduce_diff）：新对象按原型建立，与原型默认值相同的字段不在 diff 里，不算变化。
            let fields = if appeared {
                fields & !default_fields(py, &objs, change, fields)?
            } else {
                fields
            };
            // Pending 与 Alive 在 Python 里都是 "ALIVE"：投影值没变时 status 不算变化。
            let fields = match change {
                DataChange::Order { value, .. } => {
                    let now = value.value().status == OrderStatus::Finished;
                    let before = finished.insert(live.clone(), now).unwrap_or(false);
                    let status = 1u128 << (OrderField::Status as u16);
                    if now == before {
                        fields & !status
                    } else {
                        fields
                    }
                }
                _ => fields,
            };
            scope.objects.insert(live, Touched { fields, appeared });
        }
        for w in windows.values() {
            if !scope.series.contains_key(&w.partition())
                && let Some(change) = w.series.change(pulse)
            {
                scope.series.insert(w.partition(), vec![change]);
            }
        }
        // 多合约视图的成员是各合约分区上的窗口（按成员分区判断）。
        for w in multis.values() {
            let (symbols, duration) = w.key();
            for (member, symbol) in symbols.iter().enumerate() {
                let partition = (symbol.clone(), duration);
                if !scope.series.contains_key(&partition)
                    && let Some(change) = w.view.member(member).and_then(|m| pulse.series_change(m))
                {
                    scope.series.insert(partition, vec![change]);
                }
            }
            if pulse
                .multi_change(&w.view)
                .is_some_and(|c| c.binding_changed)
            {
                scope.bindings.insert((symbols, duration));
            }
        }
        Ok(scope)
    }

    /// 内部等待的一轮在同步范围上累加。
    pub(crate) fn merge(&mut self, other: Scope) {
        for (live, t) in other.objects {
            let e = self.objects.entry(live).or_default();
            e.fields |= t.fields;
            e.appeared |= t.appeared;
        }
        for (partition, changes) in other.series {
            self.series.entry(partition).or_default().extend(changes);
        }
        self.bindings.extend(other.bindings);
        self.any |= other.any;
        for (k, keys) in other.collections {
            self.collections.entry(k).or_default().extend(keys);
        }
        for (live, names) in other.extras {
            self.extras.entry(live).or_default().extend(names);
        }
    }

    /// 被赋值的键本轮被线上覆盖，按原版的 diff 改写它是否变化。
    pub(crate) fn force(&mut self, live: &Live, name: &str, changing: bool) {
        let touched = self.objects.entry(live.clone()).or_default();
        match field_code(live, name) {
            Some(code) if changing => touched.fields |= 1 << code,
            Some(code) => touched.fields &= !(1 << code),
            None if changing => {
                self.extras
                    .entry(live.clone())
                    .or_default()
                    .insert(name.to_owned());
            }
            None => {
                if let Some(names) = self.extras.get_mut(live) {
                    names.remove(name);
                }
            }
        }
        let idle = touched.fields == 0
            && !touched.appeared
            && self.extras.get(live).is_none_or(|e| e.is_empty());
        if idle {
            self.objects.remove(live);
        }
        self.any |= changing;
        if let Some((account, key)) = live.member() {
            let members = self.collections.entry((account, live.kind())).or_default();
            if idle {
                members.remove(&key);
            } else {
                members.insert(key);
            }
        }
    }

    /// 集合视图：`key` 为 None 时看集合有没有任何成员变化，否则看这个成员。
    pub(crate) fn collection(&self, account: &AccountKey, kind: &str, key: Option<&str>) -> bool {
        self.collections.iter().any(|((a, k), keys)| {
            a == account && *k == kind && key.is_none_or(|key| keys.contains(key))
        })
    }

    pub(crate) fn any(&self) -> bool {
        self.any
    }

    /// 对象包装：`keys` 为空时看对象是否有任何变化，否则任一字段命中。未知字段名为 False。
    pub(crate) fn object(&self, live: &Live, keys: &[String]) -> bool {
        let Some(t) = self.objects.get(live) else {
            return false;
        };
        let extras = self.extras.get(live);
        keys.is_empty()
            || keys.iter().any(|k| match field_code(live, k) {
                Some(code) => t.fields & (1 << code) != 0,
                // 嵌套对象作为参数时，它的任一字段变化即为 True。
                None if group_changed(live, k, t.fields) => true,
                None => {
                    extras.is_some_and(|e| e.contains(k))
                        || t.appeared && project::keys(live.kind()).contains(&k.as_str())
                }
            })
    }

    /// 不带字段的 DataFrame（活的或副本）：各合约的序列分区在范围内有任何变化，或多合约视图的 binding 有变化
    /// （Python `_is_obj_changing` 按各 `symbol*` 列的分区路径查 diff）。带字段的查询由调用方处理（恒为
    /// False：DataFrame 的 index 是行号，字符串字段全部被 `k not in obj.index` 滤掉）。
    pub(crate) fn partitions(&self, symbols: &[String], duration: i64) -> bool {
        symbols
            .iter()
            .any(|s| self.series.contains_key(&(s.clone(), duration)))
            || self.bindings.contains(&(symbols.to_vec(), duration))
    }

    /// DataFrame 的一行：第 `member` 个合约分区上行号 `id` 在范围内有字段变化（`keys` 为空时任一字段）。
    /// 删除的行不算，同 Python `_is_key_exist` 对 `data.<id>: null` 的结果。
    pub(crate) fn row(&self, symbol: &str, duration: i64, id: i64, keys: &[String]) -> bool {
        self.series
            .get(&(symbol.to_owned(), duration))
            .is_some_and(|changes| {
                changes
                    .iter()
                    .any(|c| row_changed(c, duration == 0, id, keys))
            })
    }
}

fn row_changed(change: &SeriesChange, tick: bool, id: i64, keys: &[String]) -> bool {
    fn check<T: SeriesModel>(
        change: &SeriesChange,
        id: i64,
        all: &[T::Field],
        from_name: fn(&str) -> Option<T::Field>,
        keys: &[String],
    ) -> bool {
        if keys.is_empty() {
            all.iter().any(|f| change.field_changed::<T>(id, *f))
        } else {
            keys.iter()
                .filter_map(|k| from_name(k))
                .any(|f| change.field_changed::<T>(id, f))
        }
    }
    if tick {
        check::<Tick>(change, id, TickField::ALL, TickField::from_name, keys)
    } else {
        check::<Kline>(change, id, KlineField::ALL, KlineField::from_name, keys)
    }
}

/// 风控对象的一组（如 `self_trade`）里有字段变化。
fn group_changed(live: &Live, group: &str, fields: u128) -> bool {
    let prefix = format!("{group}.");
    let codes: Vec<u16> = match live {
        Live::ExchangeRisk(_) => ExchangeRiskField::ALL
            .iter()
            .filter(|f| f.name().starts_with(&prefix))
            .map(|f| *f as u16)
            .collect(),
        Live::SymbolRisk(_) => SymbolRiskField::ALL
            .iter()
            .filter(|f| f.name().starts_with(&prefix))
            .map(|f| *f as u16)
            .collect(),
        _ => return false,
    };
    codes.iter().any(|c| fields & (1 << c) != 0)
}

fn field_code(live: &Live, name: &str) -> Option<u16> {
    match live {
        Live::ExchangeRisk(_) => ExchangeRiskField::from_name(name).map(|f| f as u16),
        Live::SymbolRisk(_) => SymbolRiskField::from_name(name).map(|f| f as u16),
        Live::Quote(_) => QuoteField::from_name(name).map(|f| f as u16),
        Live::Account(_) => AccountField::from_name(name).map(|f| f as u16),
        Live::Position(_) => PositionField::from_name(name).map(|f| f as u16),
        Live::Order(_) => OrderField::from_name(name).map(|f| f as u16),
        Live::Trade(_) => TradeField::from_name(name).map(|f| f as u16),
        Live::TradingStatus(_) => (name == "trade_status").then_some(0),
    }
}

/// 两个投影值相同：`==` 或都是 NaN（原版 `_merge_diff` 的同值判断）。有一个缺失时不同。
pub(crate) fn same(py: Python<'_>, a: Option<&Py<PyAny>>, b: Option<&Py<PyAny>>) -> PyResult<bool> {
    let (Some(a), Some(b)) = (a, b) else {
        return Ok(false);
    };
    let (a, b) = (a.bind(py), b.bind(py));
    let nan = |v: &Bound<'_, PyAny>| v.extract::<f64>().is_ok_and(f64::is_nan);
    Ok(a.eq(b)? || nan(a) && nan(b))
}

/// `fields` 中投影值等于 Python 原型默认值的字段（新对象上它们不算变化）。
fn default_fields(
    py: Python<'_>,
    objs: &Bound<'_, PyModule>,
    change: &DataChange,
    fields: u128,
) -> PyResult<u128> {
    fn pick<F: Copy>(all: &[F], code: impl Fn(F) -> u16, fields: u128) -> Vec<(u16, F)> {
        all.iter()
            .map(|f| (code(*f), *f))
            .filter(|(c, _)| fields & (1 << c) != 0)
            .collect()
    }
    let mut out = 0u128;
    match change {
        DataChange::Quote { value, .. } => {
            let (q, blank) = (value.value(), value.value().blank_like());
            for (c, f) in pick(QuoteField::ALL, |f| f as u16, fields) {
                let cur = project::quote_field(py, q, f, objs.as_any())?;
                let def = project::quote_field(py, &blank, f, objs.as_any())?;
                if same(py, Some(&cur), Some(&def))? {
                    out |= 1 << c;
                }
            }
        }
        DataChange::Account { value, .. } => {
            let (v, blank) = (value.value(), value.value().blank_like());
            for (c, f) in pick(AccountField::ALL, |f| f as u16, fields) {
                let (cur, def) = (
                    project::account_field(py, v, f.name()),
                    project::account_field(py, &blank, f.name()),
                );
                if same(py, cur.as_ref(), def.as_ref())? {
                    out |= 1 << c;
                }
            }
        }
        DataChange::Position { value, .. } => {
            let (v, blank) = (value.value(), value.value().blank_like());
            for (c, f) in pick(PositionField::ALL, |f| f as u16, fields) {
                let (cur, def) = (
                    project::position_field(py, v, f.name()),
                    project::position_field(py, &blank, f.name()),
                );
                if same(py, cur.as_ref(), def.as_ref())? {
                    out |= 1 << c;
                }
            }
        }
        DataChange::Order { value, .. } => {
            let (v, blank) = (value.value(), value.value().blank_like());
            for (c, f) in pick(OrderField::ALL, |f| f as u16, fields) {
                let (cur, def) = (
                    project::order_field(py, v, true, f.name()),
                    project::order_field(py, &blank, false, f.name()),
                );
                if same(py, cur.as_ref(), def.as_ref())? {
                    out |= 1 << c;
                }
            }
        }
        DataChange::Trade { value, .. } => {
            let (v, blank) = (value.value(), value.value().blank_like());
            for (c, f) in pick(TradeField::ALL, |f| f as u16, fields) {
                let (cur, def) = (
                    project::trade_field(py, v, true, f.name()),
                    project::trade_field(py, &blank, false, f.name()),
                );
                if same(py, cur.as_ref(), def.as_ref())? {
                    out |= 1 << c;
                }
            }
        }
        DataChange::ExchangeRisk { value, .. } => {
            let (v, blank) = (value.value(), value.value().blank_like());
            for (c, f) in pick(ExchangeRiskField::ALL, |f| f as u16, fields) {
                let cur = project::risk_rule_field(py, v, f.name());
                let def = project::risk_rule_field(py, &blank, f.name());
                if same(py, cur.as_ref(), def.as_ref())? {
                    out |= 1 << c;
                }
            }
        }
        DataChange::SymbolRisk { value, .. } => {
            let (v, blank) = (value.value(), value.value().blank_like());
            for (c, f) in pick(SymbolRiskField::ALL, |f| f as u16, fields) {
                let cur = project::risk_data_field(py, v, f.name());
                let def = project::risk_data_field(py, &blank, f.name());
                if same(py, cur.as_ref(), def.as_ref())? {
                    out |= 1 << c;
                }
            }
        }
        _ => {}
    }
    Ok(out)
}
