//! ndarray 头的读取与 data 指针的改写（PyO3 工程中的 unsafe 只出现在这个模块）。
//!
//! 访问纪律（核心 `ColumnLease::base_ptr` 的 Safety 条款）：本模块的写入只在
//! `wait_update` 的绑定阶段发生。绑定阶段全程持有 GIL、不执行用户代码、不释放 GIL，所以任何
//! NumPy 读取都不与这里的写入或核心 `finish_update` 的写入并发；读取发生在绑定完成之后、下一次
//! `finish_update` 之前，二者之间经由 GIL 建立 happens-before。数组都不可写，用户代码无法
//! 通过它们写入。

use std::cell::UnsafeCell;
use std::ptr::NonNull;

use numpy::npyffi::{
    self, NPY_ARRAY_ALIGNED, NPY_ARRAY_C_CONTIGUOUS, NPY_TYPES, NpyTypes, PY_ARRAY_API, npy_intp,
};
use pyo3::prelude::*;
use tqsdk_rs::component::ColumnLease;

/// 直接列窗口首元素的地址：保活凭据的分配基址加窗口偏移。
pub(crate) fn lease_address(lease: &ColumnLease, offset_rows: usize, width: usize) -> NonNull<u8> {
    assert!(
        offset_rows + width <= lease.capacity_rows(),
        "窗口超出分配"
    );
    // SAFETY：只取地址，不读写；地址交给本模块创建或改写的 ndarray，读取遵守本模块开头的访问纪律；
    // 凭据由 ndarray 的 base（ColumnPin）持有，保证访问时分配存活；范围在 capacity_rows 之内（上面的断言）。
    let base = unsafe { lease.base_ptr() };
    // SAFETY：offset_rows + width ≤ capacity_rows，偏移后的指针仍在同一分配内。
    unsafe { base.add(offset_rows * 8) }
}

/// 转换列的派生缓冲。容量大于窗口宽度，窗口在缓冲内前移。
/// 每个槽 8 字节，按列的 dtype 存 f64 或 i64（精确整数出口的 id 列）。
pub(crate) struct DerivedBuffer(Box<[UnsafeCell<u64>]>);

impl DerivedBuffer {
    pub(crate) fn new(capacity: usize) -> Self {
        Self((0..capacity).map(|_| UnsafeCell::new(0)).collect())
    }
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
    /// 窗口 `[offset_rows, offset_rows + width)` 首元素的地址。
    pub(crate) fn address(&self, offset_rows: usize, width: usize) -> NonNull<u8> {
        assert!(offset_rows + width <= self.0.len(), "窗口超出派生缓冲");
        NonNull::from(&self.0[offset_rows]).cast()
    }
    /// 前提：绑定阶段（本模块开头的访问纪律），此时没有 NumPy 读取。
    pub(crate) fn write(&self, index: usize, value: f64) {
        self.write_bits(index, value.to_bits());
    }
    pub(crate) fn write_i64(&self, index: usize, value: i64) {
        self.write_bits(index, value as u64);
    }
    fn write_bits(&self, index: usize, bits: u64) {
        // SAFETY：绑定阶段持有 GIL 且不执行 Python 代码，没有并发读取；下标越界会 panic。
        unsafe { *self.0[index].get() = bits }
    }
    pub(crate) fn read(&self, index: usize) -> f64 {
        // SAFETY：同 `write`。
        f64::from_bits(unsafe { *self.0[index].get() })
    }
    /// 把 `[src, src + len)` 搬到 `[0, len)`（同一缓冲内，可能重叠）。
    pub(crate) fn move_to_start(&self, src: usize, len: usize) {
        assert!(src + len <= self.0.len());
        for i in 0..len {
            // SAFETY：同上；逐个复制，i < src + i，不会读到已覆盖的槽。
            unsafe { *self.0[i].get() = *self.0[src + i].get() }
        }
    }
}

/// ndarray 结构体中读到的头字段（用它与 NumPy 公开属性核对）。
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Header {
    pub(crate) data: usize,
    pub(crate) base: usize,
    pub(crate) nd: i32,
    pub(crate) dims: Vec<isize>,
    pub(crate) strides: Vec<isize>,
    pub(crate) writeable: bool,
    pub(crate) owndata: bool,
}

/// 读取 ndarray 头。前提：`array` 是精确的 `numpy.ndarray`（调用方先核对类型）。
pub(crate) fn header(array: &Bound<'_, PyAny>) -> Header {
    let raw = array.as_ptr() as *mut npyffi::PyArrayObject;
    // SAFETY：调用方已核对 array 的类型是 numpy.ndarray，其对象布局是 PyArrayObject；持有 GIL，
    // 读取期间对象存活（Bound 持有引用）；dims、strides 各有 nd 个元素。
    unsafe {
        let f = &(*raw).fields;
        let nd = f.nd as usize;
        Header {
            data: f.data as usize,
            base: f.base as usize,
            nd: f.nd,
            dims: std::slice::from_raw_parts(f.dimensions, nd).to_vec(),
            strides: std::slice::from_raw_parts(f.strides, nd).to_vec(),
            writeable: f.flags & npyffi::NPY_ARRAY_WRITEABLE != 0,
            owndata: f.flags & npyffi::NPY_ARRAY_OWNDATA != 0,
        }
    }
}

/// 新建 `(1, width)` 的 float64（`int64` 为 true 时 int64）ndarray：不拥有数据、不可写，data 指向
/// `data`，base 为 `base`。
///
/// 前提：`data` 指向至少 `width` 个、8 字节对齐的 f64 或 i64，所在分配由 `base` 保活。
pub(crate) fn new_view<'py>(
    py: Python<'py>,
    data: NonNull<u8>,
    width: usize,
    base: Bound<'py, PyAny>,
    int64: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let mut dims: [npy_intp; 2] = [1, width as npy_intp];
    let mut strides: [npy_intp; 2] = [(width * 8) as npy_intp, 8];
    // SAFETY：按 NumPy C API 的约定调用。dims、strides 在调用期间有效，NumPy 复制它们；data 非空时
    // 新数组不拥有数据；flags 不含 WRITEABLE；descr 的引用被 NewFromDescr 接管。data 的有效性与保活
    // 是本函数的前提。
    unsafe {
        let dtype = if int64 {
            NPY_TYPES::NPY_LONGLONG
        } else {
            NPY_TYPES::NPY_DOUBLE
        };
        let descr = PY_ARRAY_API.PyArray_DescrFromType(py, dtype as i32);
        let array = PY_ARRAY_API.PyArray_NewFromDescr(
            py,
            npyffi::get_type_object(py, NpyTypes::PyArray_Type),
            descr,
            2,
            dims.as_mut_ptr(),
            strides.as_mut_ptr(),
            data.as_ptr().cast(),
            NPY_ARRAY_C_CONTIGUOUS | NPY_ARRAY_ALIGNED,
            std::ptr::null_mut(),
        );
        let array = Bound::from_owned_ptr_or_err(py, array)?;
        // SetBaseObject 偷走 base 的引用，之后 base 随数组存活。
        if PY_ARRAY_API.PyArray_SetBaseObject(py, array.as_ptr().cast(), base.into_ptr()) < 0 {
            return Err(PyErr::fetch(py));
        }
        Ok(array)
    }
}

/// 改写 ndarray 的 data 指针。
///
/// 前提：`array` 由 `new_view` 创建、已通过布局核对、本轮预检确认 data 和 base 未被外部改动；
/// `data` 指向至少 width 个 f64，所在分配由 `array` 的 base 保活；处于绑定阶段。
pub(crate) fn retarget(array: &Bound<'_, PyAny>, data: NonNull<u8>) {
    let raw = array.as_ptr() as *mut npyffi::PyArrayObject;
    // SAFETY：见上面的前提；持有 GIL，没有 NumPy 读取与这次写入并发。
    unsafe { (*raw).fields.data = data.as_ptr().cast() }
}

/// 对象的引用计数。
pub(crate) fn refcount(obj: &Bound<'_, PyAny>) -> isize {
    // SAFETY：持有 GIL，obj 由 Bound 保持存活。
    unsafe { pyo3::ffi::Py_REFCNT(obj.as_ptr()) }
}
