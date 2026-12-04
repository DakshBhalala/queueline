use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple};
use serde_json::Value;
use tokio::sync::Notify;

use crate::error::QueueLineError;
use crate::job::{JobRecord, json_to_py, py_to_json};
use crate::queue::{Broker, Queue, TaskMeta};
use crate::runtime::runtime;

/// Worker runtime driving broker polling, retries, timeouts, and Python task execution.
#[pyclass]
pub struct Worker {
    broker: Broker,
    tasks: Arc<Mutex<HashMap<String, TaskMeta>>>,
    queues: Vec<String>,
    concurrency: usize,
    poll_interval: Duration,
    stop_flag: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
}

#[pymethods]
impl Worker {
    #[new]
    #[pyo3(signature = (queue, queues=None, concurrency=4, poll_interval=0.05))]
    fn new(
        queue: &Queue,
        queues: Option<Vec<String>>,
        concurrency: usize,
        poll_interval: f64,
    ) -> PyResult<Self> {
        if concurrency == 0 {
            return Err(QueueLineError::Queue("concurrency must be >= 1".into()).into());
        }
        if !poll_interval.is_finite() || poll_interval <= 0.0 {
            return Err(QueueLineError::Queue("poll_interval must be > 0".into()).into());
        }
        let target_queues = match queues {
            Some(qs) if !qs.is_empty() => qs,
            _ => vec![queue.default_queue.clone()],
        };
        Ok(Self {
            broker: queue.broker.clone(),
            tasks: queue.tasks.clone(),
            queues: target_queues,
            concurrency,
            poll_interval: Duration::from_secs_f64(poll_interval),
            stop_flag: Arc::new(AtomicBool::new(false)),
            stop_notify: Arc::new(Notify::new()),
        })
    }

    /// Signals the worker loop to stop after in-flight tasks finish.
    fn stop(&self) {
        self.stop_flag.store(true, Ordering::SeqCst);
        self.stop_notify.notify_waiters();
    }

    /// Runs the worker loop (with the GIL released) until stopped or `max_jobs` processed.
    #[pyo3(signature = (max_jobs=None))]
    fn run(&self, py: Python<'_>, max_jobs: Option<usize>) -> PyResult<usize> {
        self.stop_flag.store(false, Ordering::SeqCst);
        let broker = self.broker.clone();
        let tasks = self.tasks.clone();
        let queues = self.queues.clone();
        let concurrency = self.concurrency;
        let poll_interval = self.poll_interval;
        let stop_flag = self.stop_flag.clone();
        let stop_notify = self.stop_notify.clone();

        py.detach(|| {
            runtime().block_on(async move {
                run_worker_pool(
                    broker,
                    tasks,
                    queues,
                    concurrency,
                    poll_interval,
                    stop_flag,
                    stop_notify,
                    max_jobs,
                )
                .await
            })
        })
        .map_err(Into::into)
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_worker_pool(
    broker: Broker,
    tasks: Arc<Mutex<HashMap<String, TaskMeta>>>,
    queues: Vec<String>,
    concurrency: usize,
    poll_interval: Duration,
    stop_flag: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    max_jobs: Option<usize>,
) -> Result<usize, QueueLineError> {
    let remaining = max_jobs.map(|n| Arc::new(AtomicUsize::new(n)));
    let processed = Arc::new(AtomicUsize::new(0));

    let sig_stop = stop_flag.clone();
    let sig_notify = stop_notify.clone();
    let sig_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            sig_stop.store(true, Ordering::SeqCst);
            sig_notify.notify_waiters();
        }
    });

    let mut handles = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let broker = broker.clone();
        let tasks = tasks.clone();
        let queues = queues.clone();
        let stop_flag = stop_flag.clone();
        let stop_notify = stop_notify.clone();
        let remaining = remaining.clone();
        let processed = processed.clone();

        handles.push(tokio::spawn(async move {
            worker_loop(
                broker,
                tasks,
                queues,
                poll_interval,
                stop_flag,
                stop_notify,
                remaining,
                processed,
            )
            .await
        }));
    }

    for h in handles {
        h.await
            .map_err(|e| QueueLineError::Queue(format!("worker task panicked: {e}")))??;
    }
    sig_task.abort();
    Ok(processed.load(Ordering::SeqCst))
}

#[allow(clippy::too_many_arguments)]
async fn worker_loop(
    broker: Broker,
    tasks: Arc<Mutex<HashMap<String, TaskMeta>>>,
    queues: Vec<String>,
    poll_interval: Duration,
    stop_flag: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    remaining: Option<Arc<AtomicUsize>>,
    processed: Arc<AtomicUsize>,
) -> Result<(), QueueLineError> {
    loop {
        if stop_flag.load(Ordering::SeqCst) {
            break;
        }
        if let Some(rem) = &remaining
            && !try_reserve(rem)
        {
            break;
        }

        match broker.claim_next(&queues).await? {
            Some(job) => {
                execute_job(&broker, &tasks, job).await?;
                processed.fetch_add(1, Ordering::SeqCst);
            }
            None => {
                if let Some(rem) = &remaining {
                    rem.fetch_add(1, Ordering::SeqCst);
                }
                tokio::select! {
                    _ = tokio::time::sleep(poll_interval) => {}
                    _ = stop_notify.notified() => break,
                }
            }
        }
    }
    Ok(())
}

fn try_reserve(remaining: &AtomicUsize) -> bool {
    let mut cur = remaining.load(Ordering::SeqCst);
    while let Some(next) = cur.checked_sub(1) {
        match remaining.compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(observed) => cur = observed,
        }
    }
    false
}

enum TaskOutcome {
    Ok(String),
    Failed(String),
    TimedOut(String),
}

async fn execute_job(
    broker: &Broker,
    tasks: &Arc<Mutex<HashMap<String, TaskMeta>>>,
    job: JobRecord,
) -> Result<(), QueueLineError> {
    let lookup = {
        let guard = tasks.lock().expect("tasks lock poisoned");
        Python::attach(|py| {
            guard
                .get(&job.task)
                .map(|m| (m.func.clone_ref(py), m.is_async))
        })
    };

    let Some((func, is_async)) = lookup else {
        let msg = format!("unregistered task '{}'", job.task);
        broker.fail_or_retry(&job, &msg).await?;
        return Ok(());
    };

    let args_json = job.args_json.clone();
    let kwargs_json = job.kwargs_json.clone();
    let timeout_secs = job.timeout_secs;

    let fut = tokio::task::spawn_blocking(move || {
        invoke_python_task(func, is_async, &args_json, &kwargs_json, timeout_secs)
    });

    let outcome = match timeout_secs {
        Some(secs) => match tokio::time::timeout(Duration::from_secs_f64(secs), fut).await {
            Ok(joined) => joined.unwrap_or_else(|e| TaskOutcome::Failed(e.to_string())),
            Err(_) => {
                TaskOutcome::TimedOut(format!("TIMEOUT:task '{}' exceeded {secs}s", job.task))
            }
        },
        None => fut
            .await
            .unwrap_or_else(|e| TaskOutcome::Failed(e.to_string())),
    };

    match outcome {
        TaskOutcome::Ok(result_json) => broker.complete_job(&job.id, &result_json).await?,
        TaskOutcome::Failed(msg) | TaskOutcome::TimedOut(msg) => {
            broker.fail_or_retry(&job, &msg).await?
        }
    }
    Ok(())
}

fn invoke_python_task(
    func: Py<PyAny>,
    is_async: bool,
    args_json: &str,
    kwargs_json: &str,
    timeout_secs: Option<f64>,
) -> TaskOutcome {
    let args_val: Value = match serde_json::from_str(args_json) {
        Ok(v) => v,
        Err(e) => return TaskOutcome::Failed(format!("invalid args JSON: {e}")),
    };
    let kwargs_val: Value = match serde_json::from_str(kwargs_json) {
        Ok(v) => v,
        Err(e) => return TaskOutcome::Failed(format!("invalid kwargs JSON: {e}")),
    };

    Python::attach(|py| {
        let arg_items = match args_val.as_array() {
            Some(arr) => {
                let mut vec = Vec::with_capacity(arr.len());
                for item in arr {
                    match json_to_py(py, item) {
                        Ok(o) => vec.push(o),
                        Err(e) => return TaskOutcome::Failed(e.to_string()),
                    }
                }
                vec
            }
            None => return TaskOutcome::Failed("task args must be a JSON array".into()),
        };
        let py_args = match PyTuple::new(py, arg_items) {
            Ok(t) => t,
            Err(e) => return TaskOutcome::Failed(e.to_string()),
        };

        let py_kwargs = PyDict::new(py);
        if let Some(obj) = kwargs_val.as_object() {
            for (k, v) in obj {
                match json_to_py(py, v) {
                    Ok(val) => {
                        if let Err(e) = py_kwargs.set_item(k, val) {
                            return TaskOutcome::Failed(e.to_string());
                        }
                    }
                    Err(e) => return TaskOutcome::Failed(e.to_string()),
                }
            }
        }

        let res = if is_async {
            run_async_callable(py, &func, &py_args, &py_kwargs, timeout_secs)
        } else {
            func.call(py, &py_args, Some(&py_kwargs))
        };

        match res {
            Ok(obj) => match py_to_json(obj.bind(py)) {
                Ok(val) => match serde_json::to_string(&val) {
                    Ok(s) => TaskOutcome::Ok(s),
                    Err(e) => TaskOutcome::Failed(e.to_string()),
                },
                Err(e) => TaskOutcome::Failed(e.to_string()),
            },
            Err(err) => {
                if let Ok(timeout_cls) =
                    py.import("asyncio").and_then(|m| m.getattr("TimeoutError"))
                    && err.is_instance(py, &timeout_cls)
                {
                    return TaskOutcome::TimedOut("TIMEOUT:async task timed out".into());
                }
                TaskOutcome::Failed(err.to_string())
            }
        }
    })
}

fn run_async_callable(
    py: Python<'_>,
    func: &Py<PyAny>,
    args: &Bound<'_, PyTuple>,
    kwargs: &Bound<'_, PyDict>,
    timeout_secs: Option<f64>,
) -> PyResult<Py<PyAny>> {
    let coro = func.call(py, args, Some(kwargs))?;
    let asyncio = py.import("asyncio")?;
    let target = match timeout_secs {
        Some(secs) => asyncio.getattr("wait_for")?.call1((coro, secs))?.unbind(),
        None => coro,
    };
    let out = asyncio.getattr("run")?.call1((target,))?;
    Ok(out.unbind())
}
