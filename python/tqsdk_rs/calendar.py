"""交易日历与历史主连表。两张表按进程缓存，多个 TqApi 共用，与原版
`calendar.rest_days_df`、`TqContCalendar.continuous` 的位置对应。下载由核心同步执行，表的构造照原版
`calendar._get_trading_calendar`、`TqContCalendar` 的 pandas 操作序列。"""

import datetime

import pandas as pd

_cst_tz = datetime.timezone(datetime.timedelta(hours=8))
rest_days_df = None
chinese_holidays_range = None
continuous = None


def _init_chinese_rest_days(core):
    """可处理的范围：首个节假日所在年的 1 月 1 日到末个节假日所在年的 12 月 31 日。"""
    global rest_days_df, chinese_holidays_range
    if rest_days_df is None:
        holidays = core.holidays()
        chinese_holidays_range = (datetime.date(int(holidays[0][:4]), 1, 1), datetime.date(int(holidays[-1][:4]), 12, 31))
        rest_days_df = pd.DataFrame(data={'date': pd.Series(pd.to_datetime(holidays, format='%Y-%m-%d'))})
        rest_days_df['trading_restdays'] = False
    return chinese_holidays_range


def _get_trading_calendar(core, start_dt, end_dt):
    _init_chinese_rest_days(core)
    df = pd.DataFrame()
    df['date'] = pd.Series(pd.date_range(start=start_dt, end=end_dt, freq="D"))
    df['trading'] = df['date'].dt.dayofweek.lt(5) & ~df['date'].isin(rest_days_df['date'])
    return df


def _cont_calendar(core, start_dt, end_dt, symbols):
    """交易日的 `date`、`_cst_date` 两列，加上每个主连一列（当天的标的，缺失为空串）。"""
    global continuous
    df = _get_trading_calendar(core, start_dt, end_dt)
    df = df.loc[df.trading, ['date']]
    df.reset_index(inplace=True, drop=True)
    df['_cst_date'] = df.date.dt.tz_localize(_cst_tz)
    if continuous is None:
        continuous = {k: [list(r) for r in rows] for k, rows in core.continuous()}
    if not all([s in continuous.keys() for s in symbols]):
        raise Exception(f"参数错误，symbols={symbols} 中应该全部都是主连合约代码")
    for s in symbols:
        temp = pd.DataFrame(data=continuous[s], columns=['date', 'underlying'])
        temp['date'] = pd.Series(pd.to_datetime(temp['date'], format='%Y%m%d'))
        temp['_cst_date'] = temp.date.dt.tz_localize(_cst_tz)
        merged = pd.merge(temp, df, sort=True, how="outer", on="_cst_date")
        merged.ffill(inplace=True)
        merged.fillna(value="", inplace=True)
        # 主连表的切换日可能不是交易日，只保留日历里的交易日，行数才与 df 对齐。
        underlying = merged.loc[merged['_cst_date'].isin(set(df['_cst_date'])), 'underlying']
        df[s] = pd.Series(underlying.values)
    return df
