# tqsdk-rs-pyo3

天勤 SDK Rust 内核的 Python 绑定。分发名为 `tqsdk-rs`，Python 导入名为 `tqsdk_rs`。

## 从源码构建

需要 Rust、CPython 和对 Cargo.toml 中固定内核版本的 Git 读取权限。已配置 Git 凭据的环境可以设置 `CARGO_NET_GIT_FETCH_WITH_CLI=true`，让 Cargo 使用本机 Git。以下命令在 CPython 3.12 虚拟环境和仓库根目录运行。

```sh
python -m pip install "maturin>=1.10,<2"
maturin build --release --locked --interpreter python --out dist
python -m pip install --no-index --find-links dist --no-deps tqsdk-rs
python -m pip install "numpy==2.2.6" "pandas==2.2.3" scipy
python -I -c "import tqsdk_rs; print(tqsdk_rs.binding_mode())"
```

绑定会根据平台、CPython、NumPy 和 pandas 的版本选择已验证的实现。可用组合见 [兼容表](python/tqsdk_rs/_support.json)。包内保留了上游 Python 文件与内置合约数据的来源说明。
