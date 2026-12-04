use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PySequence, PyTuple};

use crate::broker_redis::RedisBroker;
use crate::broker_sqlite::SqliteBroker;
use crate::error::QueueLineError;
use crate::job::{JobRecord, NewJob, QueueStats, json_to_py, serialize_args};
use crate::runtime::runtime;

#[derive(Clone)]
pub enum Broker {
    Sqlite(SqliteBroker),
    Redis(RedisBroker),
}

impl Broker {
    pub async fn enqueue(&self, spec: NewJob) -> Result<String, QueueLineError> {
        match self {
            Self::Sqlite(s) => {
                let s = s.clone();
                tokio::task::spawn_blocking(move || s.enqueue(spec))
                    .await
                    .map_err(|e| QueueLineError::Broker(e.to_string()))?
            }
            Self::Redis(r) => r.enqueue(spec).await,
        }
    }

    pub async fn enqueue_batch(&self, specs: Vec<NewJob>) -> Result<Vec<String>, QueueLineError> {
        match self {
            Self::Sqlite(s) => {
                let s = s.clone();
                tokio::task::spawn_blocking(move || s.enqueue_batch(specs))
                    .await
                    .map_err(|e| QueueLineError::Broker(e.to_string()))?
            }
            Self::Redis(r) => r.enqueue_batch(specs).await,
        }
    }

    pub async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, QueueLineError> {
        match self {
            Self::Sqlite(s) => {
                let s = s.clone();
                let id = job_id.to_owned();
                tokio::task::spawn_blocking(move || s.get_job(&id))
                    .await
                    .map_err(|e| QueueLineError::Broker(e.to_string()))?
            }
            Self::Redis(r) => r.get_job(job_id).await,
        }
    }

    pub async fn claim_next(&self, queues: &[String]) -> Result<Option<JobRecord>, QueueLineError> {
        match self {
            Self::Sqlite(s) => {
                let s = s.clone();
                let qs = queues.to_vec();
                tokio::task::spawn_blocking(move || s.claim_next(&qs))
                    .await
                    .map_err(|e| QueueLineError::Broker(e.to_string()))?
            }
            Self::Redis(r) => r.claim_next(queues).await,
        }
    }

    pub async fn complete_job(
        &self,
        job_id: &str,
        result_json: &str,
    ) -> Result<(), QueueLineError> {
        match self {
            Self::Sqlite(s) => {
                let s = s.clone();
                let id = job_id.to_owned();
                let res = result_json.to_owned();
                tokio::task::spawn_blocking(move || s.complete_job(&id, &res))
                    .await
                    .map_err(|e| QueueLineError::Broker(e.to_string()))?
            }
            Self::Redis(r) => r.complete_job(job_id, result_json).await,
        }
    }

    pub async fn fail_or_retry(
        &self,
        job: &JobRecord,
        err_msg: &str,
    ) -> Result<(), QueueLineError> {
        match self {
            Self::Sqlite(s) => {
                let s = s.clone();
                let job = job.clone();
                let msg = err_msg.to_owned();
                tokio::task::spawn_blocking(move || s.fail_or_retry(&job, &msg))
                    .await
                    .map_err(|e| QueueLineError::Broker(e.to_string()))?
            }
            Self::Redis(r) => r.fail_or_retry(job, err_msg).await,
        }
    }

    pub async fn stats(&self, queue: Option<&str>) -> Result<QueueStats, QueueLineError> {
        match self {
            Self::Sqlite(s) => {
                let s = s.clone();
                let q = queue.map(ToOwned::to_owned);
                tokio::task::spawn_blocking(move || s.stats(q.as_deref()))
                    .await
                    .map_err(|e| QueueLineError::Broker(e.to_string()))?
            }
            Self::Redis(r) => r.stats(queue).await,
        }
    }

    pub async fn dead_letters(&self, limit: usize) -> Result<Vec<JobRecord>, QueueLineError> {
        match self {
            Self::Sqlite(s) => {
                let s = s.clone();
                tokio::task::spawn_blocking(move || s.dead_letters(limit))
                    .await
                    .map_err(|e| QueueLineError::Broker(e.to_string()))?
            }
            Self::Redis(r) => r.dead_letters(limit).await,
        }
    }

    pub async fn requeue_dead_letter(&self, job_id: &str) -> Result<(), QueueLineError> {
        match self {
            Self::Sqlite(s) => {
                let s = s.clone();
                let id = job_id.to_owned();
                tokio::task::spawn_blocking(move || s.requeue_dead_letter(&id))
                    .await
                    .map_err(|e| QueueLineError::Broker(e.to_string()))?
            }
            Self::Redis(r) => r.requeue_dead_letter(job_id).await,
        }
    }
}

pub struct TaskMeta {
    pub func: Py<PyAny>,
    pub is_async: bool,
    pub max_retries: u32,
    pub retry_backoff: f64,
    pub timeout_secs: Option<f64>,
    pub queue: String,
}

#[derive(Clone)]
pub struct TaskConfig {
    pub name: String,
    pub max_retries: u32,
    pub retry_backoff: f64,
    pub timeout_secs: Option<f64>,
    pub queue: String,
}

/// Handle to an enqueued job supporting status polling and blocking result wait.
#[pyclass]
pub struct JobHandle {
    #[pyo3(get)]
    pub id: String,
    broker: Broker,
}

#[pymethods]
impl JobHandle {
    /// Returns the current job status (`"pending"`, `"running"`, `"completed"`, or `"dead"`).
    fn status(&self, py: Python<'_>) -> PyResult<String> {
        let broker = self.broker.clone();
        let id = self.id.clone();
        py.detach(|| {
            runtime().block_on(async move {
                let job = broker
                    .get_job(&id)
                    .await?
                    .ok_or_else(|| QueueLineError::Queue(format!("unknown job id '{id}'")))?;
                Ok::<String, QueueLineError>(job.status)
            })
        })
        .map_err(Into::into)
    }

    /// Blocks (with the GIL released) until the job completes or `timeout` seconds elapse.
    #[pyo3(signature = (timeout=None))]
    fn result<'py>(&self, py: Python<'py>, timeout: Option<f64>) -> PyResult<Bound<'py, PyAny>> {
        if let Some(secs) = timeout
            && (!secs.is_finite() || secs <= 0.0)
        {
            return Err(
                QueueLineError::Queue("timeout must be a positive finite number".into()).into(),
            );
        }

        let broker = self.broker.clone();
        let id = self.id.clone();
        let result_json = py.detach(|| {
            runtime().block_on(async move {
                let deadline = timeout.map(|s| Instant::now() + Duration::from_secs_f64(s));
                loop {
                    let Some(job) = broker.get_job(&id).await? else {
                        return Err(QueueLineError::Queue(format!("unknown job id '{id}'")));
                    };
                    if job.status == "completed" {
                        return Ok(job.result_json.unwrap_or_else(|| "null".into()));
                    }
                    if job.status == "dead" {
                        let msg = job.error.unwrap_or_else(|| "task failed".into());
                        if let Some(rest) = msg.strip_prefix("TIMEOUT:") {
                            return Err(QueueLineError::Timeout(rest.to_owned()));
                        }
                        return Err(QueueLineError::Task(msg));
                    }
                    if let Some(dl) = deadline
                        && Instant::now() >= dl
                    {
                        return Err(QueueLineError::Timeout(format!(
                            "timed out waiting for job '{id}'"
                        )));
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
        })?;

        let val: serde_json::Value =
            serde_json::from_str(&result_json).map_err(QueueLineError::from)?;
        json_to_py(py, &val)
    }
}

/// Callable wrapper returned by `@queue.task(...)`.
#[pyclass]
pub struct TaskWrapper {
    broker: Broker,
    func: Py<PyAny>,
    cfg: TaskConfig,
}

#[pymethods]
impl TaskWrapper {
    #[getter]
    fn name(&self) -> &str {
        &self.cfg.name
    }

    /// Invokes the wrapped Python callable directly.
    #[pyo3(signature = (*args, **kwargs))]
    fn __call__<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.func.bind(py).call(args, kwargs)
    }

    /// Enqueues the task onto the broker with optional `delay` (in seconds).
    #[pyo3(signature = (*args, delay=0.0, **kwargs))]
    fn enqueue(
        &self,
        py: Python<'_>,
        args: &Bound<'_, PyTuple>,
        delay: f64,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<JobHandle> {
        if !delay.is_finite() || delay < 0.0 {
            return Err(QueueLineError::Queue("delay must be non-negative".into()).into());
        }
        let (args_json, kwargs_json) = serialize_args(args, kwargs)?;
        let spec = NewJob {
            task: self.cfg.name.clone(),
            queue: self.cfg.queue.clone(),
            args_json,
            kwargs_json,
            max_retries: self.cfg.max_retries,
            retry_backoff: self.cfg.retry_backoff,
            timeout_secs: self.cfg.timeout_secs,
            delay_secs: delay,
        };
        let broker = self.broker.clone();
        let id = py
            .detach(|| runtime().block_on(broker.enqueue(spec)))
            .map_err(PyErr::from)?;
        Ok(JobHandle { id, broker })
    }
}

#[pyclass]
pub struct TaskDecorator {
    queue: Py<Queue>,
    name: Option<String>,
    max_retries: u32,
    retry_backoff: f64,
    timeout: Option<f64>,
    target_queue: Option<String>,
}

#[pymethods]
impl TaskDecorator {
    fn __call__(&self, py: Python<'_>, func: Bound<'_, PyAny>) -> PyResult<TaskWrapper> {
        let q = self.queue.borrow(py);
        q.register_task(
            py,
            func,
            self.name.clone(),
            self.max_retries,
            self.retry_backoff,
            self.timeout,
            self.target_queue.clone(),
        )
    }
}

/// Task queue client connected to an embedded SQLite or Redis/Valkey broker.
#[pyclass]
pub struct Queue {
    pub(crate) broker: Broker,
    pub(crate) default_queue: String,
    pub(crate) tasks: Arc<Mutex<HashMap<String, TaskMeta>>>,
}

impl Queue {
    #[allow(clippy::too_many_arguments)]
    fn register_task(
        &self,
        py: Python<'_>,
        func: Bound<'_, PyAny>,
        name: Option<String>,
        max_retries: u32,
        retry_backoff: f64,
        timeout: Option<f64>,
        queue: Option<String>,
    ) -> PyResult<TaskWrapper> {
        if !func.is_callable() {
            return Err(QueueLineError::Queue("task target must be callable".into()).into());
        }
        if !retry_backoff.is_finite() || retry_backoff < 0.0 {
            return Err(QueueLineError::Queue("retry_backoff must be non-negative".into()).into());
        }
        if let Some(t) = timeout
            && (!t.is_finite() || t <= 0.0)
        {
            return Err(QueueLineError::Queue("timeout must be > 0".into()).into());
        }

        let task_name = match name {
            Some(n) => n,
            None => {
                let module = func
                    .getattr("__module__")
                    .and_then(|m| m.extract::<String>())
                    .unwrap_or_default();
                let qual = func
                    .getattr("__qualname__")
                    .or_else(|_| func.getattr("__name__"))
                    .and_then(|n| n.extract::<String>())
                    .map_err(|_| QueueLineError::Queue("cannot infer task name".into()))?;
                if module.is_empty() {
                    qual
                } else {
                    format!("{module}.{qual}")
                }
            }
        };

        let is_async = py
            .import("inspect")?
            .getattr("iscoroutinefunction")?
            .call1((&func,))?
            .extract::<bool>()?;

        let target_queue = queue.unwrap_or_else(|| self.default_queue.clone());
        let func_py = func.unbind();
        let meta = TaskMeta {
            func: func_py.clone_ref(py),
            is_async,
            max_retries,
            retry_backoff,
            timeout_secs: timeout,
            queue: target_queue.clone(),
        };
        self.tasks
            .lock()
            .expect("tasks lock poisoned")
            .insert(task_name.clone(), meta);

        Ok(TaskWrapper {
            broker: self.broker.clone(),
            func: func_py,
            cfg: TaskConfig {
                name: task_name,
                max_retries,
                retry_backoff,
                timeout_secs: timeout,
                queue: target_queue,
            },
        })
    }
}

#[pymethods]
impl Queue {
    #[new]
    #[pyo3(signature = (broker, default_queue="default"))]
    fn new(py: Python<'_>, broker: String, default_queue: &str) -> PyResult<Self> {
        let parsed = if broker.starts_with("sqlite:///") {
            Broker::Sqlite(SqliteBroker::open(&broker)?)
        } else if broker.starts_with("redis://") || broker.starts_with("rediss://") {
            let dq = default_queue.to_owned();
            let rb = py
                .detach(|| runtime().block_on(RedisBroker::connect(&broker, &dq)))
                .map_err(PyErr::from)?;
            Broker::Redis(rb)
        } else {
            return Err(QueueLineError::Broker(format!(
                "unsupported broker URL '{broker}'; expected sqlite:/// or redis://"
            ))
            .into());
        };

        Ok(Self {
            broker: parsed,
            default_queue: default_queue.to_owned(),
            tasks: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Decorator registering a sync or `async def` function as a queue task.
    #[pyo3(signature = (func=None, *, name=None, max_retries=3, retry_backoff=1.0, timeout=None, queue=None))]
    #[allow(clippy::too_many_arguments)]
    fn task<'py>(
        slf: Py<Self>,
        py: Python<'py>,
        func: Option<Bound<'py, PyAny>>,
        name: Option<String>,
        max_retries: u32,
        retry_backoff: f64,
        timeout: Option<f64>,
        queue: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(f) = func {
            let wrapper = {
                let q = slf.borrow(py);
                q.register_task(py, f, name, max_retries, retry_backoff, timeout, queue)?
            };
            return Ok(Py::new(py, wrapper)?.into_bound(py).into_any());
        }
        let deco = TaskDecorator {
            queue: slf,
            name,
            max_retries,
            retry_backoff,
            timeout,
            target_queue: queue,
        };
        Ok(Py::new(py, deco)?.into_bound(py).into_any())
    }

    /// Enqueues multiple `(task_or_name, args[, kwargs[, delay]])` items in one Rust call.
    fn enqueue_batch(&self, py: Python<'_>, items: Bound<'_, PySequence>) -> PyResult<Vec<String>> {
        let len = items.len().unwrap_or(0);
        let mut specs = Vec::with_capacity(len);
        let tasks_guard = self.tasks.lock().expect("tasks lock poisoned");

        for entry in items.try_iter()? {
            let obj = entry?;
            let seq = obj.cast::<PySequence>().map_err(|_| {
                QueueLineError::Queue(
                    "enqueue_batch items must be (task, args[, kwargs[, delay]]) tuples".into(),
                )
            })?;
            let slen = seq.len()?;
            if !(2..=4).contains(&slen) {
                return Err(QueueLineError::Queue(
                    "enqueue_batch items must have 2 to 4 elements".into(),
                )
                .into());
            }

            let first = seq.get_item(0)?;
            let task_name = if let Ok(wrapper) = first.cast::<TaskWrapper>() {
                wrapper.borrow().cfg.name.clone()
            } else {
                first.extract::<String>()?
            };

            let (max_retries, retry_backoff, timeout_secs, queue) =
                if let Some(meta) = tasks_guard.get(&task_name) {
                    (
                        meta.max_retries,
                        meta.retry_backoff,
                        meta.timeout_secs,
                        meta.queue.clone(),
                    )
                } else {
                    (3, 1.0, None, self.default_queue.clone())
                };

            let args_obj = seq.get_item(1)?;
            let args_tuple = if let Ok(t) = args_obj.cast::<PyTuple>() {
                t.clone()
            } else if let Ok(l) = args_obj.cast::<PyList>() {
                l.to_tuple()
            } else {
                return Err(QueueLineError::Serialization(
                    "batch item args must be a tuple or list".into(),
                )
                .into());
            };

            let kwargs_obj = if slen >= 3 {
                let k = seq.get_item(2)?;
                if k.is_none() {
                    None
                } else {
                    Some(
                        k.cast::<PyDict>()
                            .map_err(|_| {
                                QueueLineError::Serialization(
                                    "batch item kwargs must be a dict".into(),
                                )
                            })?
                            .clone(),
                    )
                }
            } else {
                None
            };

            let delay_secs = if slen == 4 {
                let d = seq.get_item(3)?.extract::<f64>()?;
                if !d.is_finite() || d < 0.0 {
                    return Err(QueueLineError::Queue("delay must be non-negative".into()).into());
                }
                d
            } else {
                0.0
            };

            let (args_json, kwargs_json) = serialize_args(&args_tuple, kwargs_obj.as_ref())?;
            specs.push(NewJob {
                task: task_name,
                queue,
                args_json,
                kwargs_json,
                max_retries,
                retry_backoff,
                timeout_secs,
                delay_secs,
            });
        }
        drop(tasks_guard);

        let broker = self.broker.clone();
        py.detach(|| runtime().block_on(broker.enqueue_batch(specs)))
            .map_err(Into::into)
    }

    /// Returns a `JobHandle` for an existing `job_id`.
    fn job(&self, job_id: String) -> JobHandle {
        JobHandle {
            id: job_id,
            broker: self.broker.clone(),
        }
    }

    /// Returns counts of `pending`, `delayed`, `running`, `completed`, and `dead` jobs.
    #[pyo3(signature = (queue=None))]
    fn stats<'py>(&self, py: Python<'py>, queue: Option<String>) -> PyResult<Bound<'py, PyDict>> {
        let broker = self.broker.clone();
        let st = py
            .detach(|| runtime().block_on(broker.stats(queue.as_deref())))
            .map_err(PyErr::from)?;
        let dict = PyDict::new(py);
        dict.set_item("pending", st.pending)?;
        dict.set_item("delayed", st.delayed)?;
        dict.set_item("running", st.running)?;
        dict.set_item("completed", st.completed)?;
        dict.set_item("dead", st.dead)?;
        Ok(dict)
    }

    /// Lists up to `limit` dead-letter job records.
    #[pyo3(signature = (limit=50))]
    fn dead_letters<'py>(&self, py: Python<'py>, limit: usize) -> PyResult<Bound<'py, PyList>> {
        let broker = self.broker.clone();
        let jobs = py
            .detach(|| runtime().block_on(broker.dead_letters(limit)))
            .map_err(PyErr::from)?;
        let out = PyList::empty(py);
        for job in jobs {
            let d = PyDict::new(py);
            d.set_item("id", job.id)?;
            d.set_item("task", job.task)?;
            d.set_item("queue", job.queue)?;
            let args_val: serde_json::Value =
                serde_json::from_str(&job.args_json).map_err(QueueLineError::from)?;
            let kwargs_val: serde_json::Value =
                serde_json::from_str(&job.kwargs_json).map_err(QueueLineError::from)?;
            d.set_item("args", json_to_py(py, &args_val)?)?;
            d.set_item("kwargs", json_to_py(py, &kwargs_val)?)?;
            d.set_item("error", job.error)?;
            d.set_item("attempts", job.attempts)?;
            d.set_item("max_retries", job.max_retries)?;
            d.set_item("created_at_ms", job.created_at_ms)?;
            d.set_item("updated_at_ms", job.updated_at_ms)?;
            out.append(d)?;
        }
        Ok(out)
    }

    /// Moves a dead-lettered job back to `pending` with reset attempt count.
    fn requeue_dead_letter(&self, py: Python<'_>, job_id: String) -> PyResult<()> {
        let broker = self.broker.clone();
        py.detach(|| runtime().block_on(broker.requeue_dead_letter(&job_id)))
            .map_err(Into::into)
    }
}
