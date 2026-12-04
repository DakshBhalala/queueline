use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};

use crate::error::QueueLineError;

static JOB_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub id: String,
    pub task: String,
    pub queue: String,
    pub args_json: String,
    pub kwargs_json: String,
    pub status: String,
    pub result_json: Option<String>,
    pub error: Option<String>,
    pub attempts: u32,
    pub max_retries: u32,
    pub retry_backoff: f64,
    pub timeout_secs: Option<f64>,
    pub run_at_ms: i64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Clone)]
pub struct NewJob {
    pub task: String,
    pub queue: String,
    pub args_json: String,
    pub kwargs_json: String,
    pub max_retries: u32,
    pub retry_backoff: f64,
    pub timeout_secs: Option<f64>,
    pub delay_secs: f64,
}

#[derive(Clone, Copy)]
pub struct QueueStats {
    pub pending: usize,
    pub delayed: usize,
    pub running: usize,
    pub completed: usize,
    pub dead: usize,
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn next_job_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let seq = JOB_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    format!("{nanos:016x}{pid:08x}{seq:08x}")
}

pub fn build_job_record(spec: NewJob, ts_ms: i64) -> JobRecord {
    let delay_ms = (spec.delay_secs.max(0.0) * 1000.0).round() as i64;
    JobRecord {
        id: next_job_id(),
        task: spec.task,
        queue: spec.queue,
        args_json: spec.args_json,
        kwargs_json: spec.kwargs_json,
        status: "pending".into(),
        result_json: None,
        error: None,
        attempts: 0,
        max_retries: spec.max_retries,
        retry_backoff: spec.retry_backoff,
        timeout_secs: spec.timeout_secs,
        run_at_ms: ts_ms + delay_ms,
        created_at_ms: ts_ms,
        updated_at_ms: ts_ms,
    }
}

pub fn py_to_json(obj: &Bound<'_, PyAny>) -> Result<Value, QueueLineError> {
    if obj.is_none() {
        return Ok(Value::Null);
    }
    // Check PyBool before PyInt because Python bool subclasses int.
    if obj.is_instance_of::<PyBool>() {
        return Ok(Value::Bool(
            obj.extract::<bool>()
                .map_err(|e| QueueLineError::Serialization(e.to_string()))?,
        ));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(v) = obj.extract::<i64>() {
            return Ok(Value::Number(v.into()));
        }
        if let Ok(v) = obj.extract::<u64>() {
            return Ok(Value::Number(v.into()));
        }
        return Err(QueueLineError::Serialization(
            "integer exceeds 64-bit JSON range".into(),
        ));
    }
    if obj.is_instance_of::<PyFloat>() {
        let v = obj
            .extract::<f64>()
            .map_err(|e| QueueLineError::Serialization(e.to_string()))?;
        return Number::from_f64(v).map(Value::Number).ok_or_else(|| {
            QueueLineError::Serialization("non-finite float cannot be serialized to JSON".into())
        });
    }
    if obj.is_instance_of::<PyString>() {
        let s = obj
            .extract::<String>()
            .map_err(|e| QueueLineError::Serialization(e.to_string()))?;
        return Ok(Value::String(s));
    }
    if let Ok(list) = obj.cast::<PyList>() {
        let mut items = Vec::with_capacity(list.len());
        for elem in list.iter() {
            items.push(py_to_json(&elem)?);
        }
        return Ok(Value::Array(items));
    }
    if let Ok(tuple) = obj.cast::<PyTuple>() {
        let mut items = Vec::with_capacity(tuple.len());
        for elem in tuple.iter() {
            items.push(py_to_json(&elem)?);
        }
        return Ok(Value::Array(items));
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut map = Map::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let key = k.extract::<String>().map_err(|_| {
                QueueLineError::Serialization("dict keys must be strings for JSON".into())
            })?;
            map.insert(key, py_to_json(&v)?);
        }
        return Ok(Value::Object(map));
    }
    Err(QueueLineError::Serialization(format!(
        "unsupported argument or return type: {}",
        obj.get_type()
            .name()
            .map(|s| s.to_string())
            .unwrap_or_else(|_| "unknown".into())
    )))
}

pub fn json_to_py<'py>(py: Python<'py>, val: &Value) -> PyResult<Bound<'py, PyAny>> {
    match val {
        Value::Null => Ok(py.None().into_bound(py)),
        Value::Bool(b) => Ok(PyBool::new(py, *b).to_owned().into_any()),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i.into_pyobject(py)?.into_any())
            } else if let Some(u) = n.as_u64() {
                Ok(u.into_pyobject(py)?.into_any())
            } else {
                let f = n.as_f64().unwrap_or(0.0);
                Ok(f.into_pyobject(py)?.into_any())
            }
        }
        Value::String(s) => Ok(PyString::new(py, s).into_any()),
        Value::Array(arr) => {
            let mut items = Vec::with_capacity(arr.len());
            for elem in arr {
                items.push(json_to_py(py, elem)?);
            }
            Ok(PyList::new(py, items)?.into_any())
        }
        Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, json_to_py(py, v)?)?;
            }
            Ok(dict.into_any())
        }
    }
}

pub fn serialize_args(
    args: &Bound<'_, PyTuple>,
    kwargs: Option<&Bound<'_, PyDict>>,
) -> Result<(String, String), QueueLineError> {
    let mut arg_vals = Vec::with_capacity(args.len());
    for item in args.iter() {
        arg_vals.push(py_to_json(&item)?);
    }
    let args_json = serde_json::to_string(&arg_vals)?;

    let kwargs_json = match kwargs {
        Some(kw) if !kw.is_empty() => {
            let mut map = Map::with_capacity(kw.len());
            for (k, v) in kw.iter() {
                let key = k.extract::<String>().map_err(|_| {
                    QueueLineError::Serialization("keyword argument names must be strings".into())
                })?;
                map.insert(key, py_to_json(&v)?);
            }
            serde_json::to_string(&map)?
        }
        _ => "{}".to_owned(),
    };
    Ok((args_json, kwargs_json))
}
