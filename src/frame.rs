//! 活 DataFrame 的偏移指针绑定：Pin、窗口、首次绑定与每轮重绑。
//!
//! 每个数值列是一个长期不换的 `(1, width)` ndarray。指针绑定下直接列指向核心的列分配（ColumnPin 持有保活
//! 凭据）；转换列（i64 字段与 id）指向绑定自己的派生缓冲（DerivedPin），滚动时只改写 data 指针。
//! 复制绑定下全部数值列都是容量等于窗口宽度的派生缓冲，ndarray 固定在缓冲起点，
//! 每轮用复制导出写入，滚动时在缓冲内前移；不登记导出窗口、不读写 ndarray 的结构体、不用引用计数基线。
//! DataFrame 的组装、结构核对与修复用 pandas 内部接口，写在 `tqsdk_rs.frame`。

use std::ops::Range;
use std::ptr::NonNull;

use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::PyList;
use tqsdk_rs::component::{
    AdjustKind, ColumnDtype, ColumnLease, ColumnPlan, Continuity, DividendTable, ExportWindow,
    PreparedExports, TqCore,
};
use tqsdk_rs::*;

use crate::core_err;
use crate::ptr::{self, DerivedBuffer};

/// 引用计数基线：组装完成、清除列缓存之后，登记的 ndarray 只被块（`Block.values`）和本绑定持有。
/// 在已验证的组合（CPython 3.12.4、NumPy 1.26.1、pandas 2.2.2）上测定，copy-on-write 开与关相同。
pub(crate) const REFCOUNT_BASELINE: isize = 2;

/// 直接列 ndarray 的 base：当前保活凭据与尚未释放的退役凭据。
/// 不实现 buffer 协议：ndarray 由绑定直接创建，不存在绕过登记、引用计数看不到的视图。
#[pyclass(unsendable, module = "tqsdk_rs._core")]
pub struct ColumnPin {
    current: ColumnLease,
    retired: Vec<ColumnLease>,
}

#[pymethods]
impl ColumnPin {
    /// （当前分配身份，尚未释放的退役分配数）。供测试观察。
    fn _state(&self) -> (u64, usize) {
        (self.current.allocation_id(), self.retired.len())
    }
}

/// 转换列 ndarray 的 base：绑定自己拥有的派生缓冲。
#[pyclass(unsendable, module = "tqsdk_rs._core")]
pub struct DerivedPin {
    buffer: DerivedBuffer,
}

#[pymethods]
impl DerivedPin {
    /// （缓冲首地址，容量行数）。供测试观察。
    fn _state(&self) -> (usize, usize) {
        (
            self.buffer.address(0, 0).as_ptr() as usize,
            self.buffer.len(),
        )
    }
}

pub(crate) enum Series {
    Kline(SeriesRef<Kline>),
    Tick(SeriesRef<Tick>),
}

impl Series {
    /// 字段名，按字段码顺序。
    fn names(&self) -> Vec<&'static str> {
        match self {
            Series::Kline(_) => KlineField::ALL.iter().map(|f| f.name()).collect(),
            Series::Tick(_) => TickField::ALL.iter().map(|f| f.name()).collect(),
        }
    }

    fn plan(
        &self,
        prepared: &PreparedExports<'_>,
        window: &ExportWindow,
        code: usize,
    ) -> Result<ColumnPlan> {
        match self {
            Series::Kline(_) => prepared.column::<Kline>(window, KlineField::ALL[code]),
            Series::Tick(_) => prepared.column::<Tick>(window, TickField::ALL[code]),
        }
    }

    /// 按 `python_compat()` 把 `codes` 各字段在 `rows` 上的值写入 `out`（每个字段一个 Vec），`ids` 不为 None 时
    /// 同时写入各位置的逻辑行号。复制绑定（`Source::Live`）在一次 `with_columns` 短读里完成。
    fn copy(
        &self,
        source: &Source<'_>,
        rows: Range<usize>,
        codes: &[usize],
        out: &mut [Vec<f64>],
        ids: Option<&mut [i64]>,
    ) -> Result<()> {
        let mut flags = vec![(vec![false; rows.len()], vec![false; rows.len()]); codes.len()];
        let mut present = vec![false; rows.len()];
        let schema = ColumnExportSchema::python_compat();
        macro_rules! run {
            ($series:expr, $model:ty, $field:ty) => {{
                let mut requests =
                    requests(codes.iter().map(|c| <$field>::ALL[*c]), out, &mut flags);
                match source {
                    Source::Export(prepared, window) => {
                        if let Some(ids) = ids {
                            prepared.copy_row_ids_into(window, rows.clone(), ids, &mut present)?;
                        }
                        prepared.copy_columns_into::<$model>(window, rows, &mut requests)
                    }
                    Source::Live => $series.with_columns(|read| -> Result<()> {
                        if let Some(ids) = ids {
                            read.copy_row_ids_into(rows.clone(), ids, &mut present)?;
                        }
                        read.copy_columns_into(rows, &schema, &mut requests)
                    })?,
                }
            }};
        }
        match self {
            Series::Kline(s) => run!(s, Kline, KlineField),
            Series::Tick(s) => run!(s, Tick, TickField),
        }
    }

    /// 窗口首行的逻辑行号（复制绑定据此判断滚动）。
    fn first_logical_id(&self) -> Result<i64> {
        match self {
            Series::Kline(s) => s.with_columns(|r| r.first_logical_id()),
            Series::Tick(s) => s.with_columns(|r| r.first_logical_id()),
        }
    }

    pub(crate) fn change(&self, pulse: &DataPulse) -> Option<SeriesChange> {
        match self {
            Series::Kline(s) => pulse.series_change(s),
            Series::Tick(s) => pulse.series_change(s),
        }
    }

    /// 复制导出（`python_compat()`）的整窗，列顺序同 DataFrame 的数值列。测试用它作参考。
    pub(crate) fn copy_export(&self) -> Result<Vec<Vec<f64>>> {
        macro_rules! copy_all {
            ($series:expr, $field:ty) => {
                $series.with_columns(|read| -> Result<Vec<Vec<f64>>> {
                    let n = read.len();
                    let schema = ColumnExportSchema::python_compat();
                    let (mut ids, mut present) = (vec![0i64; n], vec![false; n]);
                    read.copy_row_ids_into(0..n, &mut ids, &mut present)?;
                    let mut fields = Vec::new();
                    for field in <$field>::ALL {
                        let (mut values, mut present, mut valid) =
                            (vec![0.0; n], vec![false; n], vec![false; n]);
                        let target = ColumnTarget {
                            values: ColumnOutput::F64(&mut values),
                            present: &mut present,
                            valid: &mut valid,
                        };
                        read.copy_column_into(*field, 0..n, &schema, target)?;
                        fields.push(values);
                    }
                    fields.insert(1, ids.iter().map(|id| *id as f64).collect());
                    Ok(fields)
                })?
            };
        }
        match self {
            Series::Kline(s) => copy_all!(s, KlineField),
            Series::Tick(s) => copy_all!(s, TickField),
        }
    }

    /// 被复权的字段与取前一行价格的字段，按字段码。
    fn adjusted_codes(&self) -> (Vec<usize>, usize) {
        let names = self.names();
        let code = |n: &str| names.iter().position(|x| *x == n).expect("字段存在");
        match self {
            Series::Kline(_) => (
                ["open", "high", "low", "close"].map(code).to_vec(),
                code("close"),
            ),
            Series::Tick(_) => {
                let mut fields = vec!["last_price".to_owned(), "highest".into(), "lowest".into()];
                for side in ["bid_price", "ask_price"] {
                    fields.extend((1..=5).map(|i| format!("{side}{i}")));
                }
                (fields.iter().map(|f| code(f)).collect(), code("last_price"))
            }
        }
    }

    pub(crate) fn ready(&self, core: &TqCore) -> Result<bool> {
        match self {
            Series::Kline(s) => core.series_ready(s),
            Series::Tick(s) => core.series_ready(s),
        }
    }
}

/// 绑定读数据的来源：指针绑定经准备好的导出窗口，复制绑定直接读序列（不登记导出）。
enum Source<'a> {
    Export(&'a PreparedExports<'a>, &'a ExportWindow),
    Live,
}

fn requests<'a, F>(
    fields: impl Iterator<Item = F>,
    out: &'a mut [Vec<f64>],
    flags: &'a mut [(Vec<bool>, Vec<bool>)],
) -> Vec<ColumnRequest<'a, F>> {
    fields
        .zip(out.iter_mut().zip(flags.iter_mut()))
        .map(|(field, (values, (present, valid)))| ColumnRequest {
            field,
            target: ColumnTarget {
                values: ColumnOutput::F64(values),
                present,
                valid,
            },
        })
        .collect()
}

enum Backing {
    Direct {
        code: usize,
        pin: Py<ColumnPin>,
    },
    /// 绑定自己的派生缓冲。单合约窗口里 `code` 为 None 的是 id 列。
    Derived {
        code: Option<usize>,
        pin: Py<DerivedPin>,
    },
}

struct Column {
    name: String,
    array: Py<PyAny>,
    backing: Backing,
    /// int64 列（精确整数出口）；其余是 float64。
    int64: bool,
    /// 上一次写入的 data 地址（预检时比较此值）。
    data: usize,
}

/// 外部改写 ndarray 时的错误文案。
pub(crate) const REWRITTEN: &str =
    "活 DataFrame 的 ndarray 被外部改写了 data 或 base，该 DataFrame 不再更新";

impl Column {
    /// 登记的 ndarray 的 data、base 仍是绑定上一次写入的值，并且不可写。
    fn intact(&self, py: Python<'_>) -> bool {
        let h = ptr::header(self.array.bind(py));
        h.data == self.data && h.base == self.pin(py).as_ptr() as usize && !h.writeable
    }

    fn pin<'py>(&self, py: Python<'py>) -> Bound<'py, PyAny> {
        match &self.backing {
            Backing::Direct { pin, .. } => pin.bind(py).clone().into_any(),
            Backing::Derived { pin, .. } => pin.bind(py).clone().into_any(),
        }
    }

    /// 一个派生缓冲支撑的列，ndarray 指向缓冲起点。指针绑定的缓冲容量是 `2 × width`，窗口在其中前移
    /// 复制绑定的容量是 `width`。
    fn derived(
        py: Python<'_>,
        name: String,
        code: Option<usize>,
        width: usize,
        copy: bool,
        int64: bool,
    ) -> PyResult<Self> {
        let capacity = if copy { width } else { 2 * width };
        let pin = Py::new(
            py,
            DerivedPin {
                buffer: DerivedBuffer::new(capacity),
            },
        )?;
        let address = pin.bind(py).borrow().buffer.address(0, width);
        let base = pin.bind(py).clone().into_any();
        let array = ptr::new_view(py, address, width, base, int64)?.unbind();
        Ok(Self {
            name,
            array,
            int64,
            backing: Backing::Derived { code, pin },
            data: address.as_ptr() as usize,
        })
    }

    fn buffer<'py>(&self, py: Python<'py>) -> Option<PyRef<'py, DerivedPin>> {
        match &self.backing {
            Backing::Derived { pin, .. } => Some(pin.bind(py).borrow()),
            Backing::Direct { .. } => None,
        }
    }
}

fn frame_helper<'py>(py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
    py.import("tqsdk_rs.frame")?.getattr(name)
}

/// （列名，登记的 ndarray，Pin），供测试观察。
pub(crate) type ColumnView<'py> = (String, Bound<'py, PyAny>, Bound<'py, PyAny>);

/// 一个活 DataFrame 的列与指针状态，单合约窗口和多合约窗口共用。
pub(crate) struct Frame {
    width: usize,
    /// 数值列之后的常量列：单合约是 symbol、duration，多合约是 symbol、symbol1……、duration。
    constants: Vec<(String, Py<PyAny>)>,
    columns: Vec<Column>,
    /// 派生缓冲中窗口的起点；同一窗口的全部派生列相同。
    offset: usize,
    /// 窗口位置的计数：单合约是首行逻辑行号，多合约是累计追加的行数。
    first: i64,
    pub(crate) df: Option<Py<PyAny>>,
    /// 只缓存检查器和只读布局，保持原有的引用计数基线。
    layout_check: Option<Py<PyAny>>,
    /// 写指针前的复核发现 ndarray 被改写：之后不再对它做指针写入。
    pub(crate) broken: bool,
    /// 复制绑定。
    pub(crate) copy: bool,
}

impl Frame {
    fn new(width: usize, constants: Vec<(String, Py<PyAny>)>, copy: bool) -> Self {
        Self {
            width,
            constants,
            columns: Vec::new(),
            offset: 0,
            first: 0,
            df: None,
            layout_check: None,
            broken: false,
            copy,
        }
    }

    fn names<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, self.columns.iter().map(|c| c.name.as_str()))
    }

    fn arrays<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, self.columns.iter().map(|c| c.array.bind(py)))
    }

    fn constants<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(
            py,
            self.constants
                .iter()
                .map(|(name, value)| (name.as_str(), value.bind(py))),
        )
    }

    /// 内置列名：数值列加常量列。
    fn builtin<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let names = self.columns.iter().map(|c| c.name.as_str());
        PyList::new(
            py,
            names.chain(self.constants.iter().map(|(n, _)| n.as_str())),
        )
    }

    /// （列名，ndarray，Pin）。供测试观察。
    pub(crate) fn columns<'py>(&self, py: Python<'py>) -> Vec<ColumnView<'py>> {
        self.columns
            .iter()
            .map(|c| (c.name.clone(), c.array.bind(py).clone(), c.pin(py)))
            .collect()
    }

    /// 首次绑定之后：组装 TqDataFrame 并登记。
    fn attach(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let df = {
            let (names, arrays) = (self.names(py)?, self.arrays(py)?);
            let df = frame_helper(py, "assemble")?.call1((
                &names,
                &arrays,
                self.constants(py)?,
                self.width,
            ))?;
            // ndarray 结构体核对只属于指针绑定。
            for c in self.columns.iter().filter(|_| !self.copy) {
                verify_column(c.array.bind(py), &c.pin(py), self.width, c.data).map_err(
                    |what| PyException::new_err(format!("列 {} 的布局核对失败：{what}", c.name)),
                )?;
            }
            let addresses: Vec<usize> = self.columns.iter().map(|c| c.data).collect();
            frame_helper(py, "verify")?.call1((&df, &names, &arrays, addresses))?;
            self.layout_check = Some(
                frame_helper(py, "_layout_check")?
                    .call1((&arrays, self.builtin(py)?, self.width))?
                    .unbind(),
            );
            df
        };
        frame_helper(py, "clear_cache")?.call1((&df,))?;
        for c in self.columns.iter().filter(|_| !self.copy) {
            let count = ptr::refcount(c.array.bind(py));
            if count != REFCOUNT_BASELINE {
                return Err(PyException::new_err(format!(
                    "列 {} 的引用计数是 {count}，与白名单版本测定的基线 {REFCOUNT_BASELINE} 不符",
                    c.name
                )));
            }
        }
        let df = df.unbind();
        self.df = Some(df.clone_ref(py));
        Ok(df)
    }

    /// 每个登记的 ndarray 的 data 和 base 仍是上一次写入的值。复制绑定不读结构体，也不改写
    /// data 指针，这一条不适用。
    pub(crate) fn headers_intact(&self, py: Python<'_>) -> bool {
        self.copy || self.columns.iter().all(|c| c.intact(py))
    }

    /// 内置列不再由登记的 ndarray 支撑时修复；清除列缓存；
    /// 引用计数回到基线的直接列释放退役凭据。
    pub(crate) fn precheck(&self, py: Python<'_>) -> PyResult<()> {
        let Some(df) = &self.df else { return Ok(()) };
        let check = self
            .layout_check
            .as_ref()
            .expect("已附着的窗口有布局检查器");
        if !check.bind(py).call1((df,))?.is_truthy()? {
            frame_helper(py, "repair")?.call1((
                df,
                self.names(py)?,
                self.arrays(py)?,
                self.constants(py)?,
                self.width,
            ))?;
        }
        for c in &self.columns {
            if let Backing::Direct { pin, .. } = &c.backing
                && ptr::refcount(c.array.bind(py)) == REFCOUNT_BASELINE
            {
                pin.bind(py).borrow_mut().retired.clear();
            }
        }
        Ok(())
    }

    /// 派生缓冲中的窗口前移 shift 行；尾部不够时先把仍在窗口内的行搬回起点。复制绑定的容量等于
    /// 宽度，每次都把仍在窗口内的行搬回起点。
    fn advance(&mut self, py: Python<'_>, shift: usize) {
        let capacity = if self.copy {
            self.width
        } else {
            2 * self.width
        };
        if self.offset + shift + self.width <= capacity {
            self.offset += shift;
            return;
        }
        for c in &self.columns {
            if let Some(pin) = c.buffer(py) {
                pin.buffer
                    .move_to_start(self.offset + shift, self.width - shift);
            }
        }
        self.offset = 0;
    }

    /// 把 int64 派生列 `column` 在窗口位置 `start..` 上的值写成 `values`（精确整数出口的 id 列）。
    fn write_i64(&self, py: Python<'_>, column: usize, start: usize, values: &[i64]) {
        let pin = self.columns[column].buffer(py).expect("只写派生列");
        let start = self.offset + start;
        values
            .iter()
            .enumerate()
            .for_each(|(k, v)| pin.buffer.write_i64(start + k, *v));
    }

    /// 把派生列 `column` 在窗口位置 `start..` 上的值写成 `values`。
    fn write(&self, py: Python<'_>, column: usize, start: usize, values: &[f64]) {
        let pin = self.columns[column].buffer(py).expect("只写派生列");
        let start = self.offset + start;
        values
            .iter()
            .enumerate()
            .for_each(|(k, v)| pin.buffer.write(start + k, *v));
    }

    /// 各列 data 指针改到窗口的新位置。`direct` 给出直接列（字段码）本次的保活凭据与行偏移；
    /// 新凭据换入时旧凭据进入退役列表。
    fn retarget(
        &mut self,
        py: Python<'_>,
        mut direct: impl FnMut(usize) -> PyResult<(ColumnLease, usize)>,
    ) -> PyResult<()> {
        for c in &mut self.columns {
            let address: NonNull<u8> = match &c.backing {
                Backing::Direct { code, pin } => {
                    let (lease, offset_rows) = direct(*code)?;
                    let address = ptr::lease_address(&lease, offset_rows, self.width);
                    let mut pin = pin.bind(py).borrow_mut();
                    if lease.allocation_id() != pin.current.allocation_id() {
                        let old = std::mem::replace(&mut pin.current, lease);
                        pin.retired.push(old);
                    }
                    address
                }
                Backing::Derived { pin, .. } => pin
                    .bind(py)
                    .borrow()
                    .buffer
                    .address(self.offset, self.width),
            };
            if address.as_ptr() as usize != c.data {
                // 预检之后绑定还调用过 Python（修复、清除列缓存），其间的 GC 回调或 profile 钩子可能改写
                // ndarray；写指针前在纯 Rust 段里逐列复核，复核与写入之间不再执行任何 Python 代码。
                if !c.intact(py) {
                    self.broken = true;
                    return Err(PyException::new_err(REWRITTEN));
                }
                ptr::retarget(c.array.bind(py), address);
                c.data = address.as_ptr() as usize;
            }
        }
        Ok(())
    }
}

/// 复制绑定的导入自检。用组装活 DataFrame 的同一套步骤建一个三行的小表，核对每一列由绑定的缓冲
/// 支撑（`tqsdk_rs.frame.verify`），改写缓冲后从 DataFrame 读到新值。
pub(crate) fn copy_selftest(py: Python<'_>) -> PyResult<()> {
    let width = 3;
    let constants = vec![
        (
            "symbol".to_owned(),
            "SELFTEST".into_pyobject(py)?.into_any().unbind(),
        ),
        (
            "duration".to_owned(),
            0i64.into_pyobject(py)?.into_any().unbind(),
        ),
    ];
    let mut frame = Frame::new(width, constants, true);
    for name in ["a", "b"] {
        frame.columns.push(Column::derived(
            py,
            name.to_owned(),
            None,
            width,
            true,
            false,
        )?);
    }
    let read = |df: &Py<PyAny>, name: &str| -> PyResult<Vec<f64>> {
        df.bind(py)
            .get_item(name)?
            .call_method0("tolist")?
            .extract()
    };
    frame.write(py, 0, 0, &[1.0, 2.0, 3.0]);
    frame.write(py, 1, 0, &[4.0, 5.0, 6.0]);
    let df = frame.attach(py)?;
    let first = (read(&df, "a")?, read(&df, "b")?);
    frame.write(py, 0, 1, &[7.0]);
    frame.advance(py, 1);
    frame.write(py, 1, 2, &[8.0]);
    let second = (read(&df, "a")?, read(&df, "b")?);
    let expected = (
        (vec![1.0, 2.0, 3.0], vec![4.0, 5.0, 6.0]),
        (vec![7.0, 3.0, 3.0], vec![5.0, 6.0, 8.0]),
    );
    if (first, second) != expected {
        return Err(pyo3::exceptions::PyImportError::new_err(
            "复制绑定的导入自检失败：改写缓冲后 DataFrame 没有读到新值",
        ));
    }
    Ok(())
}

/// 复权窗口的绑定状态。
struct Adjust {
    kind: AdjustKind,
    /// 被复权的列：（`frame.columns` 中的序号，字段码）。
    columns: Vec<(usize, usize)>,
    /// Python `serial["init"]`：chart 就绪的那一轮整窗重填之后为 true。
    init: bool,
    /// 前复权已处理过的窗口位置（Python `calc_ids_F`）。
    positions: Vec<usize>,
}

/// 复权窗口这一轮需要的会话状态。
pub(crate) struct AdjustContext<'a> {
    /// 合约是股票或基金时的除权表，否则 None。
    pub(crate) table: Option<&'a DividendTable>,
    /// 该合约的后复权累计因子，同一合约的所有窗口共用。
    pub(crate) back_factor: &'a mut f64,
    /// chart 已就绪（Python `serial["chart"]["ready"]`）。
    pub(crate) chart_ready: bool,
}

/// 一个单合约活 DataFrame 的窗口。
pub(crate) struct Window {
    pub(crate) series: Series,
    /// 指针绑定登记的导出窗口；复制绑定为 None。
    pub(crate) export: Option<ExportWindow>,
    /// 复制绑定：下一次刷新整窗重写（首次、上一轮绑定失败）。
    rewrite: bool,
    /// 精确整数出口：导出窗口按 `exact()` 登记，i64 字段是直接引用核心列分配的 int64 列。
    exact: bool,
    symbol: String,
    /// `duration` 列的值（秒）。
    duration: i64,
    adjust: Option<Adjust>,
    pub(crate) frame: Frame,
}

impl Window {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        py: Python<'_>,
        series: Series,
        export: Option<ExportWindow>,
        width: usize,
        symbol: String,
        duration: i64,
        adjust: Option<AdjustKind>,
        exact: bool,
    ) -> PyResult<Self> {
        let adjust = adjust.map(|kind| Adjust {
            kind,
            columns: Vec::new(),
            init: false,
            positions: Vec::new(),
        });
        let constants = vec![
            (
                "symbol".to_owned(),
                symbol.clone().into_pyobject(py)?.into_any().unbind(),
            ),
            (
                "duration".to_owned(),
                duration.into_pyobject(py)?.into_any().unbind(),
            ),
        ];
        let copy = export.is_none();
        Ok(Self {
            series,
            export,
            rewrite: true,
            exact,
            symbol,
            duration,
            adjust,
            frame: Frame::new(width, constants, copy),
        })
    }

    pub(crate) fn symbol(&self) -> &str {
        &self.symbol
    }

    /// 复制绑定：下一次刷新整窗重写。
    pub(crate) fn rewrite_next(&mut self) {
        self.rewrite = true;
    }

    pub(crate) fn adjusted(&self) -> bool {
        self.adjust.is_some()
    }

    /// 序列分区：（合约，周期秒；Tick 为 0）。
    pub(crate) fn partition(&self) -> (String, i64) {
        (self.symbol.clone(), self.duration)
    }

    pub(crate) fn attach(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.frame.attach(py)
    }

    /// 一个列出的窗口的绑定。`change` 是本次发布中该窗口的 SeriesChange。
    pub(crate) fn bind(
        &mut self,
        py: Python<'_>,
        prepared: &PreparedExports<'_>,
        continuity: Continuity,
        first: i64,
        change: Option<SeriesChange>,
        adjust: Option<AdjustContext<'_>>,
    ) -> PyResult<()> {
        let width = self.frame.width;
        let export = self.export.clone().expect("指针绑定的窗口登记了导出");
        if self.frame.columns.is_empty() {
            self.create_columns(py, Some((prepared, &export)))?;
        }
        let refill = match continuity {
            // 初始化完成之前每轮整窗重填，之后每轮重填最后 shift + 1 行；没有变化的一轮不重填。
            Continuity::Incremental { shift } if shift < width => {
                let init = self.adjust.as_ref().is_some_and(|a| a.init);
                match (init, &change) {
                    (true, None) if shift == 0 => None,
                    (true, _) => Some(width.saturating_sub(shift + 1)..width),
                    (false, _) => Some(0..width),
                }
            }
            _ => Some(0..width),
        };
        // Incremental 只转换新行与本次变化的行；Rebuild 整窗重写。
        let rows = match continuity {
            Continuity::Incremental { shift } if shift < width => {
                self.frame.advance(py, shift);
                let new_rows = width - shift;
                let changed = change.map_or(new_rows, |c| {
                    if c.rows.is_empty() {
                        new_rows
                    } else {
                        c.rows.start.min(new_rows)
                    }
                });
                changed..width
            }
            _ => {
                self.frame.offset = 0;
                0..width
            }
        };
        // 精确表的派生列（id 与默认值为 0 的浮点列）按兼容规则取值：占位位置是 Python 默认值。
        let source = match self.exact {
            true => Source::Live,
            false => Source::Export(prepared, &export),
        };
        self.write_derived(py, &source, rows)?;
        if let (Some(refill), Some(context)) = (refill, adjust) {
            self.refill_adjusted(py, &source, first, refill, context)?;
        }
        let series = &self.series;
        self.frame.retarget(py, |code| {
            match series.plan(prepared, &export, code).map_err(core_err)? {
                ColumnPlan::Direct { lease, offset_rows } => Ok((lease, offset_rows)),
                ColumnPlan::Copy => unreachable!("python_compat 下 f64 字段总是直接列"),
            }
        })?;
        self.frame.first = first;
        Ok(())
    }

    /// 复制绑定的一轮刷新：没有滚动时只写本轮变化的行；滚动 k 行（k 小于宽度）时缓冲内前移 k
    /// 行，再写入新行和变化的行；其余情况整窗重写。失败时下一轮整窗重写。
    pub(crate) fn bind_copy(
        &mut self,
        py: Python<'_>,
        change: Option<SeriesChange>,
        adjust: Option<AdjustContext<'_>>,
    ) -> PyResult<()> {
        let width = self.frame.width;
        if self.frame.columns.is_empty() {
            self.create_columns(py, None)?;
        }
        let first = self.series.first_logical_id().map_err(core_err)?;
        let shift = first - self.frame.first;
        let rewrite = std::mem::replace(&mut self.rewrite, true);
        let incremental = !rewrite && (0..width as i64).contains(&shift);
        if incremental && shift == 0 && change.is_none() && adjust.is_none() {
            self.rewrite = false;
            return Ok(());
        }
        let rows = if incremental {
            let shift = shift as usize;
            self.frame.advance(py, shift);
            let new_rows = width - shift;
            let changed = change
                .as_ref()
                .map_or(new_rows, |c| c.rows.start.min(new_rows));
            changed..width
        } else {
            0..width
        };
        // 复权列照指针绑定的同一规则重填。
        let refill = match (self.adjust.as_ref().is_some_and(|a| a.init), incremental) {
            (true, true) if shift == 0 && change.is_none() => None,
            (true, true) => Some(width.saturating_sub(shift as usize + 1)..width),
            _ => Some(0..width),
        };
        self.write_derived(py, &Source::Live, rows)?;
        if let (Some(refill), Some(context)) = (refill, adjust) {
            self.refill_adjusted(py, &Source::Live, first, refill, context)?;
        }
        self.frame.first = first;
        self.rewrite = false;
        Ok(())
    }

    fn create_columns(
        &mut self,
        py: Python<'_>,
        prepared: Option<(&PreparedExports<'_>, &ExportWindow)>,
    ) -> PyResult<()> {
        let width = self.frame.width;
        let names = self.series.names();
        let mut layout = vec![(names[0], Some(0)), ("id", None)];
        layout.extend(
            names
                .iter()
                .enumerate()
                .skip(1)
                .map(|(code, n)| (*n, Some(code))),
        );
        let (adjusted, _) = self.series.adjusted_codes();
        for (name, code) in layout {
            let plan = match code {
                // 复权窗口的被复权列改用派生缓冲，布局只取决于 adj_type。
                Some(code) if self.adjust.is_some() && adjusted.contains(&code) => {
                    let column = self.frame.columns.len();
                    self.adjust
                        .as_mut()
                        .expect("刚判断")
                        .columns
                        .push((column, code));
                    ColumnPlan::Copy
                }
                // 复制绑定：全部数值列都是绑定的缓冲。
                Some(code) => match prepared {
                    Some((prepared, export)) => {
                        self.series.plan(prepared, export, code).map_err(core_err)?
                    }
                    None => ColumnPlan::Copy,
                },
                None => ColumnPlan::Copy,
            };
            let column = match plan {
                ColumnPlan::Direct { lease, offset_rows } => {
                    let int64 = lease.dtype() == ColumnDtype::I64;
                    let address = ptr::lease_address(&lease, offset_rows, width);
                    let pin = Py::new(
                        py,
                        ColumnPin {
                            current: lease,
                            retired: Vec::new(),
                        },
                    )?;
                    let base = pin.bind(py).clone().into_any();
                    Column {
                        name: name.to_owned(),
                        array: ptr::new_view(py, address, width, base, int64)?.unbind(),
                        int64,
                        backing: Backing::Direct {
                            code: code.expect("id 列是转换列"),
                            pin,
                        },
                        data: address.as_ptr() as usize,
                    }
                }
                ColumnPlan::Copy => {
                    let int64 = self.exact && code.is_none(); // 精确表的 id 列
                    Column::derived(py, name.to_owned(), code, width, self.frame.copy, int64)?
                }
            };
            self.frame.columns.push(column);
        }
        Ok(())
    }

    /// 按原版 `_update_serial_single` 重填复权列的 `refill` 位置。前一行取窗口内的原始值；
    /// 窗口第一行的前一行不在窗口内，按缺失处理（因子为 1）。
    fn refill_adjusted(
        &mut self,
        py: Python<'_>,
        source: &Source<'_>,
        first: i64,
        refill: Range<usize>,
        context: AdjustContext<'_>,
    ) -> PyResult<()> {
        let width = self.frame.width;
        let (codes, base) = self.series.adjusted_codes();
        let start = refill.start.saturating_sub(1);
        let mut wanted = vec![0, base];
        wanted.extend(&codes);
        let mut raw = vec![vec![0.0; width - start]; wanted.len()];
        self.series
            .copy(source, start..width, &wanted, &mut raw, None)
            .map_err(core_err)?;
        let adjust = self.adjust.as_mut().expect("复权窗口");
        adjust.init |= context.chart_ready;
        let (datetime, price) = (&raw[0], &raw[1]);
        for i in refill {
            let k = i - start;
            let mut values: Vec<f64> = raw[2..].iter().map(|column| column[k]).collect();
            let index = first + i as i64;
            if let Some(table) = context.table.filter(|_| index > 0) {
                let factor = if i > start {
                    table.factor_between(datetime[k - 1] as i64, price[k - 1], datetime[k] as i64)
                } else {
                    1.0
                };
                match adjust.kind {
                    AdjustKind::Back => {
                        *context.back_factor *= 1.0 / factor;
                        if *context.back_factor != 1.0 {
                            values.iter_mut().for_each(|v| *v *= *context.back_factor);
                        }
                    }
                    AdjustKind::Forward => {
                        if factor != 1.0 && !adjust.positions.contains(&i) {
                            adjust.positions.push(i);
                            for (column, _) in &adjust.columns {
                                let pin = self.frame.columns[*column].buffer(py).expect("派生列");
                                for p in 0..i {
                                    let at = self.frame.offset + p;
                                    pin.buffer.write(at, pin.buffer.read(at) * factor);
                                }
                            }
                        }
                    }
                }
            }
            for ((column, _), value) in adjust.columns.iter().zip(&values) {
                self.frame.write(py, *column, i, &[*value]);
            }
        }
        Ok(())
    }

    fn write_derived(
        &self,
        py: Python<'_>,
        source: &Source<'_>,
        rows: Range<usize>,
    ) -> PyResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let n = rows.len();
        let derived: Vec<(usize, Option<usize>)> = self
            .frame
            .columns
            .iter()
            .enumerate()
            .filter_map(|(i, c)| match &c.backing {
                Backing::Derived { code, .. } => Some((i, *code)),
                Backing::Direct { .. } => None,
            })
            .filter(|(i, _)| {
                self.adjust
                    .as_ref()
                    .is_none_or(|a| a.columns.iter().all(|(c, _)| c != i))
            })
            .collect();
        let codes: Vec<usize> = derived.iter().filter_map(|(_, code)| *code).collect();
        let mut values = vec![vec![0.0; n]; codes.len()];
        let mut ids = vec![0i64; n];
        self.series
            .copy(source, rows.clone(), &codes, &mut values, Some(&mut ids))
            .map_err(core_err)?;
        let mut values = values.into_iter();
        for (column, code) in derived {
            // id 列：逻辑行号，占位行也有值。
            match code {
                None if self.frame.columns[column].int64 => {
                    self.frame.write_i64(py, column, rows.start, &ids)
                }
                None => {
                    let ids: Vec<f64> = ids.iter().map(|id| *id as f64).collect();
                    self.frame.write(py, column, rows.start, &ids)
                }
                Some(_) => {
                    let column_values = values.next().expect("每个字段码一组值");
                    self.frame.write(py, column, rows.start, &column_values)
                }
            }
        }
        Ok(())
    }
}

/// 多合约活 DataFrame 的窗口：全部数值列是派生缓冲，不向核心登记导出。
pub(crate) struct MultiWindow {
    pub(crate) view: MultiKlines,
    symbols: Vec<String>,
    duration: i64,
    /// 各列的来源：（合约序号，字段；None 是 id 列），与 `frame.columns` 对齐。
    sources: Vec<(usize, Option<KlineField>)>,
    /// 上一次绑定时视图的 `total_appended`；还没有绑定过时为 None。
    appended_seen: Option<u64>,
    /// 各合约分区在窗口建立时的 `last_id + 1`（没有数据时为 0）。原版 `_init_serial` 按它写占位行的行号。
    base_ids: Vec<i64>,
    pub(crate) frame: Frame,
}

impl MultiWindow {
    pub(crate) fn new(
        py: Python<'_>,
        view: MultiKlines,
        symbols: Vec<String>,
        duration: i64,
        copy: bool,
    ) -> PyResult<Self> {
        let width = view.spec().width;
        // 列名照 Python `_init_serial`：主合约 datetime、id 和 7 个数值字段；第 i 个副合约 id{i} 和 7 个字段。
        let mut sources = vec![(0, Some(KlineField::ALL[0])), (0, None)];
        let mut names = vec!["datetime".to_owned(), "id".to_owned()];
        for member in 0..symbols.len() {
            let suffix = if member == 0 {
                String::new()
            } else {
                member.to_string()
            };
            if member > 0 {
                sources.push((member, None));
                names.push(format!("id{suffix}"));
            }
            for field in &KlineField::ALL[1..] {
                sources.push((member, Some(*field)));
                names.push(format!("{}{suffix}", field.name()));
            }
        }
        let mut constants = Vec::new();
        for (member, symbol) in symbols.iter().enumerate() {
            let name = if member == 0 {
                "symbol".to_owned()
            } else {
                format!("symbol{member}")
            };
            constants.push((name, symbol.into_pyobject(py)?.into_any().unbind()));
        }
        constants.push((
            "duration".to_owned(),
            duration.into_pyobject(py)?.into_any().unbind(),
        ));
        let mut frame = Frame::new(width, constants, copy);
        for name in names {
            frame
                .columns
                .push(Column::derived(py, name, None, width, copy, false)?);
        }
        let base_ids = (0..symbols.len())
            .map(|m| {
                let series = view.member(m).expect("成员序号在范围内");
                let last = series.with_columns(|r| r.last_id()).map_err(core_err)?;
                Ok(last.map_or(0, |id| id + 1))
            })
            .collect::<PyResult<_>>()?;
        Ok(Self {
            view,
            symbols,
            duration,
            sources,
            appended_seen: None,
            base_ids,
            frame,
        })
    }

    /// （各合约，周期秒）：多合约的追加范围和成员分区按它查找。
    pub(crate) fn key(&self) -> (Vec<String>, i64) {
        (self.symbols.clone(), self.duration)
    }

    pub(crate) fn attach(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.bind(py, None)?;
        self.frame.attach(py)
    }

    /// 本轮视图有 MultiChange 时刷新。`reset` 或追加行数不小于宽度时整窗重写；否则追加的行写在尾部
    /// 并前移指针，再重写 `rows` 范围。还没有绑定过时整窗写入。
    pub(crate) fn bind(&mut self, py: Python<'_>, change: Option<&MultiChange>) -> PyResult<()> {
        let width = self.frame.width;
        let total = self
            .view
            .with_rows(|r| r.total_appended())
            .map_err(core_err)?;
        let rows = match (self.appended_seen, change) {
            (Some(_), None) => return Ok(()),
            (Some(seen), Some(c)) if !c.reset && total - seen < width as u64 => {
                let shift = (total - seen) as usize;
                self.frame.advance(py, shift);
                let new_rows = width - shift;
                let start = if c.rows.is_empty() {
                    new_rows
                } else {
                    c.rows.start.min(new_rows)
                };
                start..width
            }
            _ => {
                self.frame.offset = 0;
                0..width
            }
        };
        self.write(py, rows)?;
        self.frame
            .retarget(py, |_| unreachable!("多合约窗口没有直接列"))?;
        self.appended_seen = Some(total);
        self.frame.first = total as i64;
        Ok(())
    }

    /// 按 `python_compat()` 写入窗口位置 `rows` 上各列的值。占位行的 `id*` 显示
    /// `建立时的 last_id + 1 − width + 位置 + 累计追加行数`，`datetime` 为 0。
    fn write(&self, py: Python<'_>, rows: Range<usize>) -> PyResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let (n, width) = (rows.len(), self.frame.width as i64);
        let schema = ColumnExportSchema::python_compat();
        let columns = self
            .view
            .with_rows(|r| -> Result<Vec<Vec<f64>>> {
                let total = r.total_appended() as i64;
                let placeholders = (r.len() - r.selected()) as i64;
                let mut out = Vec::with_capacity(self.sources.len());
                for (member, field) in &self.sources {
                    let mut values = vec![0.0; n];
                    match field {
                        None => {
                            let (mut ids, mut present) = (vec![0i64; n], vec![false; n]);
                            r.copy_member_row_ids_into(
                                *member,
                                rows.clone(),
                                &mut ids,
                                &mut present,
                            )?;
                            for (k, v) in values.iter_mut().enumerate() {
                                let position = (rows.start + k) as i64;
                                *v = if position < placeholders {
                                    (self.base_ids[*member] + position - width + total) as f64
                                } else {
                                    ids[k] as f64
                                };
                            }
                        }
                        Some(field) => {
                            let (mut present, mut valid) = (vec![false; n], vec![false; n]);
                            let mut request = [ColumnRequest {
                                field: *field,
                                target: ColumnTarget {
                                    values: ColumnOutput::F64(&mut values),
                                    present: &mut present,
                                    valid: &mut valid,
                                },
                            }];
                            r.copy_member_columns_into(
                                *member,
                                rows.clone(),
                                &schema,
                                &mut request,
                            )?;
                            if *field == KlineField::Datetime {
                                for (k, v) in values.iter_mut().enumerate() {
                                    if ((rows.start + k) as i64) < placeholders {
                                        *v = 0.0;
                                    }
                                }
                            }
                        }
                    }
                    out.push(values);
                }
                Ok(out)
            })
            .and_then(|r| r)
            .map_err(core_err)?;
        for (column, values) in columns.iter().enumerate() {
            self.frame.write(py, column, rows.start, values);
        }
        Ok(())
    }
}

/// 检查 ndarray 结构体：对象是精确的 numpy.ndarray；结构体中的头字段与 NumPy 公开属性一致；形状
/// `(1, width)`、步长 `(width × 8, 8)`、不拥有数据、不可写、base 是 `pin`、data 是 `data`。
pub(crate) fn verify_column(
    array: &Bound<'_, PyAny>,
    pin: &Bound<'_, PyAny>,
    width: usize,
    data: usize,
) -> std::result::Result<(), String> {
    let py = array.py();
    let check = || -> PyResult<Option<&'static str>> {
        if !array.get_type().is(py.import("numpy")?.getattr("ndarray")?) {
            return Ok(Some("不是精确的 numpy.ndarray"));
        }
        let h = ptr::header(array);
        let flags = array.getattr("flags")?;
        let public_data: usize = array.getattr("ctypes")?.getattr("data")?.extract()?;
        let shape: Vec<isize> = array.getattr("shape")?.extract()?;
        let strides: Vec<isize> = array.getattr("strides")?.extract()?;
        let writeable: bool = flags.getattr("writeable")?.extract()?;
        let owndata: bool = flags.getattr("owndata")?.extract()?;
        let base = array.getattr("base")?;
        let public_base = if base.is_none() {
            0
        } else {
            base.as_ptr() as usize
        };
        if h.data != public_data
            || h.base != public_base
            || h.dims != shape
            || h.strides != strides
            || h.writeable != writeable
            || h.owndata != owndata
        {
            return Ok(Some("结构体与 NumPy 公开属性不一致"));
        }
        let w = width as isize;
        if h.nd != 2 || h.dims != [1, w] || h.strides != [w * 8, 8] {
            return Ok(Some("形状或步长不符"));
        }
        if h.writeable || h.owndata {
            return Ok(Some("可写或拥有数据"));
        }
        if !base.is(pin) || h.data != data {
            return Ok(Some("base 或 data 与预期不符"));
        }
        Ok(None)
    };
    match check() {
        Ok(None) => Ok(()),
        Ok(Some(what)) => Err(what.to_owned()),
        Err(e) => Err(e.to_string()),
    }
}
