//! 核心对象到 Python 值的投影：字段名用 Python 的名字，Rust 的 None 投影为
//! Python 原型的默认值（NaN、0、空串、False），时间字段按上游对象字段的类型输出。

use pyo3::prelude::*;
use pyo3::types::{PyFloat, PyList};
use tqsdk_rs::*;

pub(crate) type Obj = Py<PyAny>;

fn float(py: Python<'_>, v: Option<f64>) -> Obj {
    PyFloat::new(py, v.unwrap_or(f64::NAN)).into_any().unbind()
}

fn int(py: Python<'_>, v: Option<i64>) -> Obj {
    v.unwrap_or(0)
        .into_pyobject(py)
        .expect("int")
        .into_any()
        .unbind()
}

/// Python 中默认值是 NaN 的整数字段（如 `expire_rest_days`）。
fn int_or_nan(py: Python<'_>, v: Option<i64>) -> Obj {
    match v {
        Some(v) => v.into_pyobject(py).expect("int").into_any().unbind(),
        None => float(py, None),
    }
}

/// 持仓量：核心存 f64（整数值），Python 原型是 int。
fn interest(py: Python<'_>, v: Option<f64>) -> Obj {
    int(py, v.map(|v| v as i64))
}

fn string(py: Python<'_>, v: &str) -> Obj {
    v.into_pyobject(py).expect("str").into_any().unbind()
}

fn boolean(py: Python<'_>, v: bool) -> Obj {
    v.into_pyobject(py)
        .expect("bool")
        .to_owned()
        .into_any()
        .unbind()
}

/// Python Quote 中以秒（float）表示的时间。
fn seconds(py: Python<'_>, ns: Option<i64>) -> Obj {
    float(py, ns.map(|ns| ns as f64 / 1e9))
}

/// 纳秒转 `YYYY-MM-DD HH:MM:SS.ffffff`（北京时间），与线上 Quote.datetime 的写法相同。
pub(crate) fn cst_string(ns: i64) -> String {
    let secs = ns.div_euclid(1_000_000_000) + 8 * 3600;
    let micros = ns.rem_euclid(1_000_000_000) / 1000;
    let (days, rem) = (secs.div_euclid(86400), secs.rem_euclid(86400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{micros:06}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

pub(crate) fn class_name(c: &InstrumentClass) -> &str {
    match c {
        InstrumentClass::Future => "FUTURE",
        InstrumentClass::Option => "OPTION",
        InstrumentClass::Combine => "COMBINE",
        InstrumentClass::FutureCombine => "FUTURE_COMBINE",
        InstrumentClass::Cont => "CONT",
        InstrumentClass::Index => "INDEX",
        InstrumentClass::Stock => "STOCK",
        InstrumentClass::Fund => "FUND",
        InstrumentClass::FutureOption => "FUTURE_OPTION",
        InstrumentClass::Other(s) => s,
        _ => "",
    }
}

pub(crate) fn direction(d: Direction) -> &'static str {
    match d {
        Direction::Buy => "BUY",
        Direction::Sell => "SELL",
    }
}

pub(crate) fn offset(o: Offset) -> &'static str {
    match o {
        Offset::Open => "OPEN",
        Offset::Close => "CLOSE",
        Offset::CloseToday => "CLOSETODAY",
    }
}

pub(crate) fn price_type(p: PriceType) -> &'static str {
    match p {
        PriceType::Limit => "LIMIT",
        PriceType::Market => "ANY",
        PriceType::Best => "BEST",
        PriceType::FiveLevel => "FIVELEVEL",
    }
}

pub(crate) fn volume_condition(v: VolumeCondition) -> &'static str {
    match v {
        VolumeCondition::Any => "ANY",
        VolumeCondition::All => "ALL",
    }
}

pub(crate) fn time_condition(t: TimeCondition) -> &'static str {
    match t {
        TimeCondition::Gfd => "GFD",
        TimeCondition::Ioc => "IOC",
    }
}

/// Pending 与 Alive 都显示为 `"ALIVE"`。
pub(crate) fn status(s: OrderStatus) -> &'static str {
    match s {
        OrderStatus::Pending | OrderStatus::Alive => "ALIVE",
        OrderStatus::Finished => "FINISHED",
    }
}

fn strings(py: Python<'_>, v: &[String]) -> Obj {
    PyList::new(py, v).expect("list").into_any().unbind()
}

fn periods(py: Python<'_>, v: &[[String; 2]]) -> Obj {
    let items: Vec<Vec<&str>> = v
        .iter()
        .map(|p| vec![p[0].as_str(), p[1].as_str()])
        .collect();
    PyList::new(py, items).expect("list").into_any().unbind()
}

/// 只有交易时段和分类需要构造 Python 类实例，标量读取不查找模块。
pub(crate) fn quote_field(py: Python<'_>, q: &Quote, field: QuoteField) -> PyResult<Obj> {
    use QuoteField as F;
    macro_rules! pick {
        ($($v:ident => $f:ident),* $(,)?) => { match field { $(F::$v => float(py, q.$f),)* _ => unreachable!() } };
    }
    macro_rules! ints {
        ($($v:ident => $f:ident),* $(,)?) => { match field { $(F::$v => int(py, q.$f),)* _ => unreachable!() } };
    }
    Ok(match field {
        F::Datetime => string(py, &q.datetime_ns.map(cst_string).unwrap_or_default()),
        F::AskVolume1
        | F::BidVolume1
        | F::AskVolume2
        | F::BidVolume2
        | F::AskVolume3
        | F::BidVolume3
        | F::AskVolume4
        | F::BidVolume4
        | F::AskVolume5
        | F::BidVolume5
        | F::Volume
        | F::PriceDecs
        | F::VolumeMultiple
        | F::OpenLimit
        | F::MaxLimitOrderVolume
        | F::MaxMarketOrderVolume
        | F::MinLimitOrderVolume
        | F::MinMarketOrderVolume
        | F::OpenMaxMarketOrderVolume
        | F::OpenMaxLimitOrderVolume
        | F::OpenMinMarketOrderVolume
        | F::OpenMinLimitOrderVolume
        | F::DeliveryYear
        | F::DeliveryMonth
        | F::ExerciseYear
        | F::ExerciseMonth
        | F::PublicFloatShareQuantity
        | F::PositionLimit => ints!(
            AskVolume1 => ask_volume1, BidVolume1 => bid_volume1, AskVolume2 => ask_volume2, BidVolume2 => bid_volume2,
            AskVolume3 => ask_volume3, BidVolume3 => bid_volume3, AskVolume4 => ask_volume4, BidVolume4 => bid_volume4,
            AskVolume5 => ask_volume5, BidVolume5 => bid_volume5, Volume => volume, PriceDecs => price_decs,
            VolumeMultiple => volume_multiple, OpenLimit => open_limit, MaxLimitOrderVolume => max_limit_order_volume,
            MaxMarketOrderVolume => max_market_order_volume, MinLimitOrderVolume => min_limit_order_volume,
            MinMarketOrderVolume => min_market_order_volume, OpenMaxMarketOrderVolume => open_max_market_order_volume,
            OpenMaxLimitOrderVolume => open_max_limit_order_volume,
            OpenMinMarketOrderVolume => open_min_market_order_volume,
            OpenMinLimitOrderVolume => open_min_limit_order_volume, DeliveryYear => delivery_year,
            DeliveryMonth => delivery_month, ExerciseYear => exercise_year, ExerciseMonth => exercise_month,
            PublicFloatShareQuantity => public_float_share_quantity, PositionLimit => position_limit,
        ),
        F::OpenInterest => interest(py, q.open_interest),
        F::PreOpenInterest => interest(py, q.pre_open_interest),
        F::UnderlyingSymbol => string(py, &q.underlying_symbol),
        F::InsClass => string(py, class_name(&q.ins_class)),
        F::InstrumentId => string(py, &q.instrument_id),
        F::InstrumentName => string(py, &q.instrument_name),
        F::ExchangeId => string(py, &q.exchange_id),
        F::OptionClass => string(py, &q.option_class),
        F::ExerciseType => string(py, &q.exercise_type),
        F::ProductId => string(py, &q.product_id),
        F::Expired => boolean(py, q.expired.unwrap_or(false)),
        F::TradingTime => py
            .import("tqsdk_rs.objs")?
            .getattr("TradingTime")?
            .call1((
                periods(py, &q.trading_time.day),
                periods(py, &q.trading_time.night),
            ))?
            .unbind(),
        F::Categories => {
            let class = py.import("tqsdk_rs.objs")?.getattr("CategoryInfo")?;
            let items = q
                .categories
                .iter()
                .map(|c| class.call1((c.id.as_str(), c.name.as_str())))
                .collect::<PyResult<Vec<_>>>()?;
            PyList::new(py, items)?.into_any().unbind()
        }
        F::ExpireDatetime => seconds(py, q.expire_datetime_ns),
        F::LastExerciseDatetime => seconds(py, q.last_exercise_datetime_ns),
        F::ExpireRestDays => int_or_nan(py, q.expire_rest_days),
        F::StockDividendRatio => strings(py, &q.stock_dividend_ratio),
        F::CashDividendRatio => strings(py, &q.cash_dividend_ratio),
        _ => pick!(
            AskPrice1 => ask_price1, BidPrice1 => bid_price1, AskPrice2 => ask_price2, BidPrice2 => bid_price2,
            AskPrice3 => ask_price3, BidPrice3 => bid_price3, AskPrice4 => ask_price4, BidPrice4 => bid_price4,
            AskPrice5 => ask_price5, BidPrice5 => bid_price5, LastPrice => last_price, Highest => highest,
            Lowest => lowest, Open => open, Close => close, Average => average, Amount => amount,
            Settlement => settlement, UpperLimit => upper_limit, LowerLimit => lower_limit,
            PreSettlement => pre_settlement, PreClose => pre_close, PriceTick => price_tick,
            StrikePrice => strike_price, Iopv => iopv,
        ),
    })
}

pub(crate) fn account_field(py: Python<'_>, a: &Account, name: &str) -> Option<Obj> {
    if name == "currency" {
        return Some(string(py, &a.currency));
    }
    use AccountField as F;
    let v = match F::from_name(name)? {
        F::PreBalance => a.pre_balance,
        F::StaticBalance => a.static_balance,
        F::Balance => a.balance,
        F::Available => a.available,
        F::CtpBalance => a.ctp_balance,
        F::CtpAvailable => a.ctp_available,
        F::FloatProfit => a.float_profit,
        F::PositionProfit => a.position_profit,
        F::CloseProfit => a.close_profit,
        F::FrozenMargin => a.frozen_margin,
        F::Margin => a.margin,
        F::FrozenCommission => a.frozen_commission,
        F::Commission => a.commission,
        F::FrozenPremium => a.frozen_premium,
        F::Premium => a.premium,
        F::Deposit => a.deposit,
        F::Withdraw => a.withdraw,
        F::RiskRatio => a.risk_ratio,
        F::MarketValue => a.market_value,
    };
    Some(float(py, v))
}

pub(crate) fn position_field(py: Python<'_>, p: &Position, name: &str) -> Option<Obj> {
    match name {
        "exchange_id" => return Some(string(py, p.symbol.exchange_id())),
        "instrument_id" => return Some(string(py, p.symbol.instrument_id())),
        _ => {}
    }
    use PositionField as F;
    let field = F::from_name(name)?;
    let i = |v: Option<i64>| Some(int(py, v));
    let f = |v: Option<f64>| Some(float(py, v));
    match field {
        F::PosLongHis => i(p.pos_long_his),
        F::PosLongToday => i(p.pos_long_today),
        F::PosShortHis => i(p.pos_short_his),
        F::PosShortToday => i(p.pos_short_today),
        F::VolumeLongToday => i(p.volume_long_today),
        F::VolumeLongHis => i(p.volume_long_his),
        F::VolumeLong => i(p.volume_long),
        F::VolumeLongFrozenToday => i(p.volume_long_frozen_today),
        F::VolumeLongFrozenHis => i(p.volume_long_frozen_his),
        F::VolumeLongFrozen => i(p.volume_long_frozen),
        F::VolumeShortToday => i(p.volume_short_today),
        F::VolumeShortHis => i(p.volume_short_his),
        F::VolumeShort => i(p.volume_short),
        F::VolumeShortFrozenToday => i(p.volume_short_frozen_today),
        F::VolumeShortFrozenHis => i(p.volume_short_frozen_his),
        F::VolumeShortFrozen => i(p.volume_short_frozen),
        F::OpenPriceLong => f(p.open_price_long),
        F::OpenPriceShort => f(p.open_price_short),
        F::OpenCostLong => f(p.open_cost_long),
        F::OpenCostShort => f(p.open_cost_short),
        F::PositionPriceLong => f(p.position_price_long),
        F::PositionPriceShort => f(p.position_price_short),
        F::PositionCostLong => f(p.position_cost_long),
        F::PositionCostShort => f(p.position_cost_short),
        F::FloatProfitLong => f(p.float_profit_long),
        F::FloatProfitShort => f(p.float_profit_short),
        F::FloatProfit => f(p.float_profit),
        F::PositionProfitLong => f(p.position_profit_long),
        F::PositionProfitShort => f(p.position_profit_short),
        F::PositionProfit => f(p.position_profit),
        F::MarginLong => f(p.margin_long),
        F::MarginShort => f(p.margin_short),
        F::Margin => f(p.margin),
        F::MarketValueLong => f(p.market_value_long),
        F::MarketValueShort => f(p.market_value_short),
        F::MarketValue => f(p.market_value),
        F::PosLong => i(Some(p.pos_long())),
        F::PosShort => i(Some(p.pos_short())),
        F::Net => i(Some(p.net())),
    }
}

/// 先在 Rust 中完成标量投影。新委托与成交的原型比较和 Python 取值共用这份映射。
enum Scalar<'a> {
    Text(&'a str),
    Flag(bool),
    Integer(Option<i64>),
    Price(Option<f64>),
    Null,
}

impl Scalar<'_> {
    fn object(self, py: Python<'_>) -> Obj {
        match self {
            Self::Text(s) => string(py, s),
            Self::Flag(v) => boolean(py, v),
            Self::Integer(i) => int(py, i),
            Self::Price(f) => float(py, f),
            Self::Null => py.None(),
        }
    }

    fn same(self, other: Self) -> bool {
        match (self, other) {
            (Self::Text(a), Self::Text(b)) => a == b,
            (Self::Flag(a), Self::Flag(b)) => a == b,
            (Self::Integer(a), Self::Integer(b)) => a.unwrap_or(0) == b.unwrap_or(0),
            (Self::Price(a), Self::Price(b)) => {
                let (a, b) = (a.unwrap_or(f64::NAN), b.unwrap_or(f64::NAN));
                a == b || a.is_nan() && b.is_nan()
            }
            (Self::Null, Self::Null) => true,
            _ => false,
        }
    }
}

/// 不存在的委托直接投影 Python 原型的默认值。
pub(crate) fn order_field(py: Python<'_>, o: &Order, present: bool, name: &str) -> Option<Obj> {
    // 占位对象只有集合索引。回报到达或提交 Pending 后，身份字段才有值。
    let s = |v: &str| Some(string(py, if present { v } else { "" }));
    match name {
        "order_id" => return s(o.order_id.as_str()),
        "exchange_id" => return s(o.symbol.exchange_id()),
        "instrument_id" => return s(o.symbol.instrument_id()),
        _ => {}
    }
    order_value(o, present, OrderField::from_name(name)?).map(|v| v.object(py))
}

pub(crate) fn order_is_default(v: &Order, field: OrderField) -> bool {
    order_value(v, true, field)
        .zip(order_value(v, false, field))
        .is_some_and(|(a, b)| a.same(b))
}

fn order_value(o: &Order, present: bool, field: OrderField) -> Option<Scalar<'_>> {
    use OrderField as F;
    use Scalar::*;
    if present && o.field_deleted(field) {
        return None;
    }
    if !present {
        return Some(match field {
            F::VolumeOrign | F::VolumeLeft | F::InsertDateTime => Integer(None),
            F::IsSwapOrder => Flag(false),
            F::LimitPrice | F::TradePrice => Price(None),
            F::IsDead | F::IsOnline | F::IsError => Null,
            _ => Text(""),
        });
    }
    Some(match field {
        F::ExchangeOrderId => Text(&o.exchange_order_id),
        F::Direction => Text(direction(o.direction)),
        F::Offset => Text(offset(o.offset)),
        F::IsSwapOrder => Flag(o.is_swap_order),
        F::OffsetLeg2 if o.offset_leg2_is_zero() => Integer(Some(0)),
        F::OffsetLeg2 => Text(o.offset_leg2.map_or("", offset)),
        F::VolumeOrign => Integer(Some(o.volume_orign)),
        F::VolumeLeft => Integer(Some(o.volume_left)),
        F::LimitPrice => Price(o.limit_price),
        F::PriceType => Text(price_type(o.price_type)),
        F::VolumeCondition => Text(volume_condition(o.volume_condition)),
        F::TimeCondition => Text(time_condition(o.time_condition)),
        F::InsertDateTime => Integer(o.insert_date_time_ns),
        F::LastMsg => Text(&o.last_msg),
        F::Status => Text(status(o.status)),
        F::TradePrice => Price(o.trade_price),
        // 第一次收到服务端回报之前（Pending）是 None。
        F::IsDead | F::IsOnline | F::IsError if o.status == OrderStatus::Pending => Null,
        F::IsDead => Flag(o.is_dead()),
        F::IsOnline => Flag(o.is_online()),
        F::IsError => Flag(o.is_error()),
    })
}

pub(crate) fn trade_field(py: Python<'_>, t: &Trade, present: bool, name: &str) -> Option<Obj> {
    let s = |v: &str| Some(string(py, if present { v } else { "" }));
    match name {
        "order_id" => return s(t.order_id.as_str()),
        "trade_id" => return s(t.trade_id.as_str()),
        "exchange_id" => return s(t.symbol.exchange_id()),
        "instrument_id" => return s(t.symbol.instrument_id()),
        _ => {}
    }
    trade_value(t, present, TradeField::from_name(name)?).map(|v| v.object(py))
}

pub(crate) fn trade_is_default(v: &Trade, field: TradeField) -> bool {
    trade_value(v, true, field)
        .zip(trade_value(v, false, field))
        .is_some_and(|(a, b)| a.same(b))
}

fn trade_value(t: &Trade, present: bool, field: TradeField) -> Option<Scalar<'_>> {
    use Scalar::*;
    use TradeField as F;
    if !present {
        return Some(match field {
            F::Volume | F::TradeDateTime => Integer(None),
            F::Price => Price(None),
            _ => Text(""),
        });
    }
    Some(match field {
        F::ExchangeTradeId => Text(&t.exchange_trade_id),
        F::Direction => Text(direction(t.direction)),
        F::Offset => Text(offset(t.offset)),
        F::Price => Price(Some(t.price)),
        F::Volume => Integer(Some(t.volume)),
        F::TradeDateTime => Integer(Some(t.trade_date_time_ns)),
    })
}

/// 服务端风控规则：顶层是 `user_id`、`exchange_id`、`enable`，组内字段是 `组名.字段名`；
/// 默认值照 `objs.py`（整数 0、浮点 NaN、`enable` False）。
pub(crate) fn risk_rule_field(py: Python<'_>, r: &ExchangeRiskRule, name: &str) -> Option<Obj> {
    use ExchangeRiskField as F;
    Some(match F::from_name(name)? {
        F::UserId => string(py, r.reported_user_id.as_deref()?),
        F::ExchangeId => string(py, r.reported_exchange_id.as_deref()?),
        F::Enable => boolean(py, r.enable.unwrap_or(false)),
        F::SelfTradeCountLimit => int(py, r.self_trade.count_limit),
        F::FrequentCancellationInsertOrderCountLimit => {
            int(py, r.frequent_cancellation.insert_order_count_limit)
        }
        F::FrequentCancellationCancelOrderCountLimit => {
            int(py, r.frequent_cancellation.cancel_order_count_limit)
        }
        F::FrequentCancellationCancelOrderPercentLimit => {
            float(py, r.frequent_cancellation.cancel_order_percent_limit)
        }
        F::TradePositionRatioTradeUnitsLimit => int(py, r.trade_position_ratio.trade_units_limit),
        F::TradePositionRatioTradePositionRatioLimit => {
            float(py, r.trade_position_ratio.trade_position_ratio_limit)
        }
    })
}

/// 合约风控统计，写法同 `risk_rule_field`。
pub(crate) fn risk_data_field(py: Python<'_>, d: &SymbolRiskState, name: &str) -> Option<Obj> {
    use SymbolRiskField as F;
    Some(match F::from_name(name)? {
        F::UserId => string(py, d.reported_user_id.as_deref()?),
        F::ExchangeId => string(py, d.reported_exchange_id.as_deref()?),
        F::InstrumentId => string(py, d.reported_instrument_id.as_deref()?),
        F::SelfTradeHighestBuyPrice => float(py, d.self_trade.highest_buy_price),
        F::SelfTradeLowestSellPrice => float(py, d.self_trade.lowest_sell_price),
        F::SelfTradeSelfTradeCount => int(py, d.self_trade.self_trade_count),
        F::SelfTradeRejectedCount => int(py, d.self_trade.rejected_count),
        F::FrequentCancellationInsertOrderCount => {
            int(py, d.frequent_cancellation.insert_order_count)
        }
        F::FrequentCancellationCancelOrderCount => {
            int(py, d.frequent_cancellation.cancel_order_count)
        }
        F::FrequentCancellationCancelOrderPercent => {
            float(py, d.frequent_cancellation.cancel_order_percent)
        }
        F::FrequentCancellationRejectedCount => int(py, d.frequent_cancellation.rejected_count),
        F::TradePositionRatioTradeUnits => int(py, d.trade_position_ratio.trade_units),
        F::TradePositionRatioNetPositionUnits => int(py, d.trade_position_ratio.net_position_units),
        F::TradePositionRatioTradePositionRatio => {
            float(py, d.trade_position_ratio.trade_position_ratio)
        }
        F::TradePositionRatioRejectedCount => int(py, d.trade_position_ratio.rejected_count),
    })
}

/// 各对象的 Python 键，顺序与上游 Python `objs.py` 的声明顺序相同。
/// `symbol` 与 `trade_status`；尚未收到时 `trade_status` 是空串。
pub(crate) fn trading_status_field(
    py: Python<'_>,
    s: &TradingStatus,
    present: bool,
    name: &str,
) -> Option<Obj> {
    Some(match name {
        // 原版对象的原型：尚未收到时两个字段都是空串。
        "symbol" => string(py, if present { s.symbol.as_str() } else { "" }),
        "trade_status" => string(
            py,
            match (present, s.trade_status) {
                (false, _) => "",
                (true, TradeStatus::AuctionOrdering) => "AUCTIONORDERING",
                (true, TradeStatus::Continuous) => "CONTINOUS",
                (true, TradeStatus::NotTrading) => "NOTRADING",
            },
        ),
        _ => return None,
    })
}

pub(crate) fn keys(kind: &str) -> Vec<&'static str> {
    match kind {
        "trading_status" => vec!["symbol", "trade_status"],
        "quote" => QuoteField::ALL.iter().map(|f| f.name()).collect(),
        "account" => std::iter::once("currency")
            .chain(AccountField::ALL.iter().map(|f| f.name()))
            .collect(),
        "position" => ["exchange_id", "instrument_id"]
            .into_iter()
            .chain(
                PositionField::ALL
                    .iter()
                    .filter(|f| !f.is_derived())
                    .map(|f| f.name()),
            )
            .chain(["pos", "pos_long", "pos_short"])
            .collect(),
        "order" => [
            "order_id",
            "exchange_order_id",
            "exchange_id",
            "instrument_id",
            "direction",
            "offset",
            "offset_leg2",
            "volume_orign",
            "volume_left",
            "limit_price",
            "price_type",
            "volume_condition",
            "time_condition",
            "insert_date_time",
            "last_msg",
            "status",
            "is_dead",
            "is_online",
            "is_error",
            "trade_price",
            "is_swap_order",
        ]
        .into(),
        "trade" => [
            "order_id",
            "trade_id",
            "exchange_trade_id",
            "exchange_id",
            "instrument_id",
            "direction",
            "offset",
            "price",
            "volume",
            "trade_date_time",
        ]
        .into(),
        // 嵌套对象的键由 Python 侧按组列出（`tqsdk_rs.objs`）。
        "risk_rule" => vec![
            "user_id",
            "exchange_id",
            "enable",
            "self_trade",
            "frequent_cancellation",
            "trade_position_ratio",
        ],
        "risk_data" => vec![
            "user_id",
            "exchange_id",
            "instrument_id",
            "self_trade",
            "frequent_cancellation",
            "trade_position_ratio",
        ],
        _ => unreachable!("未知对象种类 {kind}"),
    }
}
