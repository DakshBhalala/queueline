use std::fmt;

use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;

create_exception!(
    queueline,
    QueueError,
    PyException,
    "Base exception for queue errors."
);
create_exception!(
    queueline,
    BrokerError,
    QueueError,
    "Broker connection or operation failed."
);
create_exception!(queueline, TaskError, QueueError, "Task execution failed.");
create_exception!(
    queueline,
    JobTimeoutError,
    QueueError,
    "Task or result wait timed out."
);
create_exception!(
    queueline,
    SerializationError,
    QueueError,
    "Task argument or result serialization failed."
);

#[derive(Debug)]
pub enum QueueLineError {
    Queue(String),
    Broker(String),
    Task(String),
    Timeout(String),
    Serialization(String),
}

impl fmt::Display for QueueLineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Queue(msg)
            | Self::Broker(msg)
            | Self::Task(msg)
            | Self::Timeout(msg)
            | Self::Serialization(msg) => f.write_str(msg),
        }
    }
}

impl From<QueueLineError> for PyErr {
    fn from(err: QueueLineError) -> Self {
        match err {
            QueueLineError::Queue(msg) => QueueError::new_err(msg),
            QueueLineError::Broker(msg) => BrokerError::new_err(msg),
            QueueLineError::Task(msg) => TaskError::new_err(msg),
            QueueLineError::Timeout(msg) => JobTimeoutError::new_err(msg),
            QueueLineError::Serialization(msg) => SerializationError::new_err(msg),
        }
    }
}

impl From<rusqlite::Error> for QueueLineError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Broker(err.to_string())
    }
}

impl From<redis::RedisError> for QueueLineError {
    fn from(err: redis::RedisError) -> Self {
        Self::Broker(err.to_string())
    }
}

impl From<serde_json::Error> for QueueLineError {
    fn from(err: serde_json::Error) -> Self {
        Self::Serialization(err.to_string())
    }
}
