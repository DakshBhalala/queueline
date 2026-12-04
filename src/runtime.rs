use std::sync::OnceLock;
use tokio::runtime::{Builder, Runtime};

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// Returns the process-wide Tokio multi-threaded runtime shared across queues and workers.
pub fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        Builder::new_multi_thread()
            .enable_all()
            .thread_name("queueline-tokio")
            .build()
            .expect("failed to build tokio runtime")
    })
}

/// Registers the shared Tokio runtime with pyo3-async-runtimes on module import.
pub fn init_async_runtime() {
    let _ = pyo3_async_runtimes::tokio::init_with_runtime(runtime());
}
