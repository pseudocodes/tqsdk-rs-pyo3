//! 查询、HTTP、历史与预估在 Python 侧的投影。`Core` 的方法在 lib.rs，这里是
//! 它们用到的转换。
use numpy::{IntoPyArray, PyArray1};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use tqsdk_rs::component::{
    ContinuousTable, EdbTable, HolidayTable, OptionFilter, RankingRow, SettlementRow, atm_options,
    filter_options, option_levels,
};
use tqsdk_rs::*;

use crate::project::Obj;

/// 期权链的查询结果。筛选、平值与分档都在核心里做。
#[pyclass(frozen, module = "tqsdk_rs._core")]
pub struct OptionChain(pub(crate) Vec<OptionInfo>);

fn class_of(s: &str) -> PyResult<OptionClass> {
    match s {
        "CALL" => Ok(OptionClass::Call),
        "PUT" => Ok(OptionClass::Put),
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "option_class 取值错误：{other}"
        ))),
    }
}

#[pymethods]
impl OptionChain {
    fn __len__(&self) -> usize {
        self.0.len()
    }

    /// 原版 `_get_options_filtered` 的参数；None 表示不参与筛选。
    #[pyo3(signature = (option_class=None, exercise_year=None, exercise_month=None, strike_price=None,
                        expired=None, has_a=None, has_ms=None, nearbys=None))]
    #[allow(clippy::too_many_arguments)]
    fn filter(
        &self,
        option_class: Option<&str>,
        exercise_year: Option<i32>,
        exercise_month: Option<u32>,
        strike_price: Option<f64>,
        expired: Option<bool>,
        has_a: Option<bool>,
        has_ms: Option<bool>,
        nearbys: Option<Vec<u32>>,
    ) -> PyResult<OptionChain> {
        let filter = OptionFilter {
            option_class: option_class.map(class_of).transpose()?,
            exercise_year,
            exercise_month,
            strike_price,
            expired,
            has_a,
            has_ms,
            nearbys,
        };
        Ok(OptionChain(filter_options(&self.0, &filter)))
    }

    fn symbols(&self) -> Vec<String> {
        self.0.iter().map(|o| o.symbol.to_string()).collect()
    }

    /// 与档位等长，取不到的档位为 None。
    fn atm(
        &self,
        price: f64,
        levels: Vec<i32>,
        option_class: &str,
    ) -> PyResult<Vec<Option<String>>> {
        Ok(
            atm_options(&self.0, price, &levels, class_of(option_class)?)
                .into_iter()
                .map(|s| s.map(|s| s.to_string()))
                .collect(),
        )
    }

    /// （实值，平值，虚值）。
    fn levels(
        &self,
        price: f64,
        option_class: &str,
    ) -> PyResult<(Vec<String>, Vec<String>, Vec<String>)> {
        let l = option_levels(&self.0, price, class_of(option_class)?);
        let names = |v: Vec<Symbol>| v.into_iter().map(|s| s.to_string()).collect();
        Ok((names(l.in_money), names(l.at_money), names(l.out_of_money)))
    }
}

/// `TqSymbolDataFrame` 一行的 35 个值，Python 的取值形式（时间是秒）。核心给出 None 的字段取原版
/// Quote 原型的默认值：原型为 0 的字段是 0，其余是 NaN（`_get_symbol_info_value` 的 `quote.get(key, default)`）。
/// 查询结果里为 null 的整数字段也落到 0，这与原版的 None 不同。
pub(crate) fn symbol_info<'py>(
    py: Python<'py>,
    i: &InstrumentInfo,
) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    let f = |v: Option<f64>| v.unwrap_or(f64::NAN);
    let zero = |v: Option<f64>| v.unwrap_or(0.0);
    let int = |v: Option<i64>| v.unwrap_or(0);
    let secs = |v: Option<i64>| v.map_or(f64::NAN, |ns| ns as f64 / 1e9);
    let periods = |p: &[[String; 2]]| {
        (!p.is_empty()).then(|| p.iter().map(|x| x.to_vec()).collect::<Vec<_>>())
    };
    d.set_item("ins_class", crate::project::class_name(&i.ins_class))?;
    d.set_item("instrument_id", i.instrument_id.as_str())?;
    d.set_item("instrument_name", &i.instrument_name)?;
    d.set_item("price_tick", f(i.price_tick))?;
    d.set_item("price_decs", i.price_decs.unwrap_or(0))?;
    d.set_item("volume_multiple", zero(i.volume_multiple))?;
    d.set_item("open_limit", zero(i.open_limit))?;
    for (k, v) in [
        ("max_limit_order_volume", i.max_limit_order_volume),
        ("max_market_order_volume", i.max_market_order_volume),
        ("min_limit_order_volume", i.min_limit_order_volume),
        ("min_market_order_volume", i.min_market_order_volume),
        (
            "open_max_market_order_volume",
            i.open_max_market_order_volume,
        ),
        ("open_max_limit_order_volume", i.open_max_limit_order_volume),
        (
            "open_min_market_order_volume",
            i.open_min_market_order_volume,
        ),
        ("open_min_limit_order_volume", i.open_min_limit_order_volume),
    ] {
        d.set_item(k, int(v))?;
    }
    d.set_item(
        "underlying_symbol",
        i.underlying_symbol
            .as_ref()
            .map_or(String::new(), |s| s.to_string()),
    )?;
    d.set_item("strike_price", f(i.strike_price))?;
    d.set_item("exchange_id", i.exchange_id.as_str())?;
    d.set_item("product_id", &i.product_id)?;
    d.set_item("expired", i.expired)?;
    d.set_item("expire_datetime", secs(i.expire_datetime_ns))?;
    // 原版整列赋值一个列表：都有值时是 int64，有缺失（NaN）时是 float64。
    match i.expire_rest_days {
        Some(v) => d.set_item("expire_rest_days", v)?,
        None => d.set_item("expire_rest_days", f64::NAN)?,
    }
    d.set_item("delivery_year", int(i.delivery_year.map(i64::from)))?;
    d.set_item("delivery_month", int(i.delivery_month.map(i64::from)))?;
    d.set_item("last_exercise_datetime", secs(i.last_exercise_datetime_ns))?;
    d.set_item("exercise_year", int(i.exercise_year.map(i64::from)))?;
    d.set_item("exercise_month", int(i.exercise_month.map(i64::from)))?;
    d.set_item(
        "option_class",
        match i.option_class {
            Some(OptionClass::Call) => "CALL",
            Some(OptionClass::Put) => "PUT",
            None => "",
        },
    )?;
    d.set_item("upper_limit", f(i.upper_limit))?;
    d.set_item("lower_limit", f(i.lower_limit))?;
    d.set_item("pre_settlement", f(i.pre_settlement))?;
    d.set_item("pre_open_interest", zero(i.pre_open_interest))?;
    d.set_item("pre_close", f(i.pre_close))?;
    d.set_item("trading_time_day", periods(&i.trading_time_day))?;
    d.set_item("trading_time_night", periods(&i.trading_time_night))?;
    // 照原版 `_get_symbol_info_value`：查询结果里为 null 的键取 None（表里按列类型成为 NaN 或 None）。
    // price_decs 是整数列、expired 是布尔列，原版在这两列遇到 None 时分别报错与得到 False，这里保留默认值。
    for key in &i.null_fields {
        if *key != "price_decs" && *key != "expired" && d.contains(*key)? {
            d.set_item(*key, py.None())?;
        }
    }
    Ok(d)
}

fn yyyymmdd(day: TradingDay) -> String {
    day.yyyymmdd().to_string()
}

fn iso(day: TradingDay) -> String {
    let v = day.yyyymmdd();
    format!("{:04}-{:02}-{:02}", v / 10000, v / 100 % 100, v % 100)
}

/// （日期，合约，结算价）。
pub(crate) fn settlement(rows: Vec<SettlementRow>) -> Vec<(String, String, f64)> {
    rows.into_iter()
        .map(|r| (r.date, r.symbol.to_string(), r.settlement))
        .collect()
}

/// 原版 `_content_to_list` 的字典，缺失的值是 NaN。
pub(crate) fn ranking<'py>(
    py: Python<'py>,
    rows: Vec<RankingRow>,
) -> PyResult<Vec<Bound<'py, PyDict>>> {
    rows.into_iter()
        .map(|r| {
            let d = PyDict::new(py);
            let n = |v: Option<f64>| v.unwrap_or(f64::NAN);
            d.set_item("datetime", &r.date)?;
            d.set_item("symbol", r.symbol.as_str())?;
            d.set_item("exchange_id", r.symbol.exchange_id())?;
            d.set_item("instrument_id", r.symbol.instrument_id())?;
            d.set_item("broker", &r.broker)?;
            for (k, v) in [
                ("volume", r.volume),
                ("volume_change", r.volume_change),
                ("volume_ranking", r.volume_ranking),
                ("long_oi", r.long_oi),
                ("long_change", r.long_change),
                ("long_ranking", r.long_ranking),
                ("short_oi", r.short_oi),
                ("short_change", r.short_change),
                ("short_ranking", r.short_ranking),
            ] {
                d.set_item(k, n(v))?;
            }
            Ok(d)
        })
        .collect()
}

/// （日期 `YYYY-MM-DD`，每个 id 一列；缺失为 None）。按日对齐与填充在 Python 里照原版做。
pub(crate) fn edb(table: EdbTable) -> (Vec<String>, Vec<Vec<Option<f64>>>) {
    (table.dates, table.values)
}

pub(crate) fn holidays(table: &HolidayTable) -> Vec<String> {
    table.days().iter().map(|d| iso(*d)).collect()
}

/// 原版 `TqContCalendar.continuous` 的形状：主连代码 → [[`YYYYMMDD`, 标的], ...]。
pub(crate) fn continuous(table: &ContinuousTable) -> Vec<(String, Vec<(String, String)>)> {
    table
        .entries()
        .map(|(k, v)| {
            let rows = v
                .iter()
                .map(|(d, s)| (yyyymmdd(*d), s.to_string()))
                .collect();
            (k.to_string(), rows)
        })
        .collect()
}

/// 结果表的列（`id`、`datetime` 之后的数据列），无效字段为 NaN（`python_compat` 导出）。
macro_rules! history_columns {
    ($name:ident, $t:ty, $field:ty) => {
        pub(crate) fn $name<'py>(
            py: Python<'py>,
            slice: &HistorySlice<$t>,
            fields: &[$field],
        ) -> PyResult<Vec<(String, Obj)>> {
            let n = slice.len();
            let ids: Vec<i64> = (0..n).map(|i| slice.row_id(i)).collect();
            let times: Vec<i64> = (0..n).map(|i| slice.row(i).datetime_ns).collect();
            let mut out = vec![
                ("id".to_owned(), ids.into_pyarray(py).into_any().unbind()),
                (
                    "datetime".to_owned(),
                    times.into_pyarray(py).into_any().unbind(),
                ),
            ];
            for field in fields {
                let mut values = vec![0f64; n];
                let (mut present, mut valid) = (vec![false; n], vec![false; n]);
                slice
                    .copy_columns_into(
                        0..n,
                        &ColumnExportSchema::python_compat(),
                        &mut [ColumnRequest {
                            field: *field,
                            target: ColumnTarget {
                                values: ColumnOutput::F64(&mut values),
                                present: &mut present,
                                valid: &mut valid,
                            },
                        }],
                    )
                    .map_err(crate::core_err)?;
                let array: Bound<'py, PyArray1<f64>> = values.into_pyarray(py);
                out.push((field.name().to_owned(), array.into_any().unbind()));
            }
            Ok(out)
        }
    };
}
history_columns!(kline_columns, Kline, KlineField);
history_columns!(tick_columns, Tick, TickField);
