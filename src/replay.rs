//! 固定委托回放的 Python 表。直接移交 NumPy 列，日账与普通 TqSim 共用投影。
use numpy::IntoPyArray;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyString};
use tqsdk_rs::component::ReplayResult;

use crate::{project, trade_log_dict};

fn text(py: Python<'_>, value: &str) -> Py<PyAny> {
    PyString::new(py, value).into_any().unbind()
}

macro_rules! column {
    ($py:ident,$dst:ident, $key:literal, $rows:expr, $val:expr) => {
        $dst.set_item(
            $key,
            $rows.iter().map($val).collect::<Vec<_>>().into_pyarray($py),
        )?;
    };
}

fn empty(commands: &Bound<'_, PyDict>, orders: &Bound<'_, PyDict>) -> PyResult<()> {
    for key in ["seq", "round", "command"] {
        commands.set_item(key, Vec::<u64>::new())?;
    }
    for key in [
        "order_id",
        "status",
        "volume_left",
        "last_msg",
        "trade_price",
    ] {
        orders.set_item(key, Vec::<i64>::new())?;
    }
    Ok(())
}

pub(crate) fn tables<'py>(
    py: Python<'py>,
    result: &ReplayResult,
    out: &Bound<'py, PyDict>,
) -> PyResult<()> {
    let commands = PyDict::new(py);
    let orders = PyDict::new(py);
    let fills = PyDict::new(py);
    out.set_item("commands", &commands)?;
    out.set_item("orders", &orders)?;
    out.set_item("fills", &fills)?;
    out.set_item("trade_log", trade_log_dict(py, &result.trade_log, false)?)?;

    // 空指令、空委托仍按原入口的空列表推断列类型；无成交时 fills 没有列。
    let c = &result.commands;
    let o = &result.orders;
    if c.is_empty() {
        return empty(&commands, &orders);
    }
    column!(py, commands, "seq", c, |x| x.seq as i64);
    column!(py, commands, "round", c, |x| x.round as i64);
    column!(py, commands, "command", c, |x| x.command.get() as i64);
    column!(py, orders, "order_id", o, |x| text(py, x.order_id.as_str()));
    column!(py, orders, "status", o, |x| text(
        py,
        project::status(x.status)
    ));
    column!(py, orders, "volume_left", o, |x| x.volume_left);
    column!(py, orders, "last_msg", o, |x| text(py, &x.last_msg));
    column!(py, orders, "trade_price", o, |x| x
        .trade_price
        .unwrap_or(f64::NAN));

    let n = result.trade_log.values().map(|d| d.trades.len()).sum();
    if n == 0 {
        return Ok(());
    }
    let mut days = Vec::with_capacity(n);
    let mut trades = Vec::with_capacity(n);
    for (day, log) in &result.trade_log {
        let key = crate::day_text(*day);
        let key = PyString::new(py, &key).into_any();
        days.extend((0..log.trades.len()).map(|_| key.clone().unbind()));
        trades.extend(&log.trades);
    }
    fills.set_item("trading_day", days.into_pyarray(py))?;
    column!(py, fills, "user_id", trades, |x| text(py, &x.user_id));
    column!(py, fills, "order_id", trades, |x| text(py, &x.order_id));
    column!(py, fills, "trade_id", trades, |x| text(py, &x.trade_id));
    column!(py, fills, "exchange_trade_id", trades, |x| text(
        py,
        &x.exchange_trade_id
    ));
    column!(py, fills, "exchange_id", trades, |x| text(
        py,
        &x.exchange_id
    ));
    column!(py, fills, "instrument_id", trades, |x| text(
        py,
        &x.instrument_id
    ));
    column!(py, fills, "direction", trades, |x| text(py, &x.direction));
    column!(py, fills, "offset", trades, |x| text(py, &x.offset));
    column!(py, fills, "price", trades, |x| x.price);
    column!(py, fills, "volume", trades, |x| x.volume);
    column!(py, fills, "trade_date_time", trades, |x| x.trade_date_time);
    column!(py, fills, "commission", trades, |x| x.commission);
    Ok(())
}

pub(crate) fn immediate<'py>(
    py: Python<'py>,
    result: &tqsdk_rs::component::ImmediateReplay<'_>,
    out: &Bound<'py, PyDict>,
) -> PyResult<()> {
    let commands = PyDict::new(py);
    let orders = PyDict::new(py);
    let fills = PyDict::new(py);
    out.set_item("commands", &commands)?;
    out.set_item("orders", &orders)?;
    out.set_item("fills", &fills)?;
    out.set_item("trade_log", trade_log_dict(py, &result.days, false)?)?;
    let rows = &result.orders;
    if rows.is_empty() {
        return empty(&commands, &orders);
    }
    column!(py, commands, "seq", rows, |r| r.command.seq as i64);
    column!(py, commands, "round", rows, |r| r.command.round as i64);
    column!(py, commands, "command", rows, |r| r.command.command.get()
        as i64);
    let ids: Vec<_> = rows.iter().map(|r| text(py, r.order_id.as_str())).collect();

    let buy = text(py, "BUY");
    let sell = text(py, "SELL");
    let open = text(py, "OPEN");
    let close = text(py, "CLOSE");
    let today = text(py, "CLOSETODAY");
    let mut traded_ids = Vec::with_capacity(rows.len());
    let mut dates = Vec::with_capacity(rows.len());
    let mut trade_ids = Vec::with_capacity(rows.len());
    let mut exchange_ids = Vec::with_capacity(rows.len());
    let mut sides = Vec::with_capacity(rows.len());
    let mut offsets = Vec::with_capacity(rows.len());
    let mut prices = Vec::with_capacity(rows.len());
    let mut volumes = Vec::with_capacity(rows.len());
    let mut times = Vec::with_capacity(rows.len());
    let mut fees = Vec::with_capacity(rows.len());
    let mut date = None;
    for (r, order_id) in rows.iter().zip(&ids) {
        let Ok((price, fee)) = r.result else { continue };
        if date.as_ref().is_none_or(|(day, _)| *day != r.day) {
            date = Some((r.day, text(py, &crate::day_text(r.day))));
        }
        dates.push(date.as_ref().unwrap().1.clone_ref(py));
        traded_ids.push(order_id.clone_ref(py));
        let trade_id = text(py, &r.trade_id());
        exchange_ids.push(trade_id.clone_ref(py));
        trade_ids.push(trade_id);
        sides.push(if r.direction == "BUY" { &buy } else { &sell }.clone_ref(py));
        offsets.push(
            match r.offset {
                "OPEN" => &open,
                "CLOSE" => &close,
                _ => &today,
            }
            .clone_ref(py),
        );
        prices.push(price);
        volumes.push(r.volume);
        times.push(r.timestamp);
        fees.push(fee);
    }
    // 保持五张结果表的列序、成交顺序和空表形状。
    orders.set_item("order_id", ids.into_pyarray(py))?;
    orders.set_item("status", "FINISHED")?;
    column!(py, orders, "volume_left", rows, |r| r.volume_left());
    let done = text(py, "全部成交");
    column!(py, orders, "last_msg", rows, |r| match r.result {
        Ok(_) => done.clone_ref(py),
        Err(m) => text(py, m),
    });
    column!(py, orders, "trade_price", rows, |r| r
        .trade_price()
        .unwrap_or(f64::NAN));
    if !trade_ids.is_empty() {
        fills.set_item("trading_day", dates.into_pyarray(py))?;
        fills.set_item("user_id", &result.account_id)?;
        fills.set_item("order_id", traded_ids.into_pyarray(py))?;
        fills.set_item("trade_id", trade_ids.into_pyarray(py))?;
        fills.set_item("exchange_trade_id", exchange_ids.into_pyarray(py))?;
        fills.set_item("exchange_id", result.symbol.exchange_id())?;
        fills.set_item("instrument_id", result.symbol.instrument_id())?;
        fills.set_item("direction", sides.into_pyarray(py))?;
        fills.set_item("offset", offsets.into_pyarray(py))?;
        fills.set_item("price", prices.into_pyarray(py))?;
        fills.set_item("volume", volumes.into_pyarray(py))?;
        fills.set_item("trade_date_time", times.into_pyarray(py))?;
        fills.set_item("commission", fees.into_pyarray(py))?;
    }
    Ok(())
}
