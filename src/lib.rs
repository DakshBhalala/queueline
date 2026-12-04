mod broker_redis;
mod broker_sqlite;
mod error;
mod job;
mod queue;
mod runtime;
mod worker;

use pyo3::prelude::*;

use crate::error::{BrokerError, JobTimeoutError, QueueError, SerializationError, TaskError};
use crate::queue::{JobHandle, Queue, TaskDecorator, TaskWrapper};
use crate::worker::Worker;

#[pymodule]
fn _queueline(m: &Bound<'_, PyModule>) -> PyResult<()> {
    runtime::init_async_runtime();

    m.add_class::<Queue>()?;
    m.add_class::<Worker>()?;
    m.add_class::<JobHandle>()?;
    m.add_class::<TaskWrapper>()?;
    m.add_class::<TaskDecorator>()?;

    m.add("QueueError", m.py().get_type::<QueueError>())?;
    m.add("BrokerError", m.py().get_type::<BrokerError>())?;
    m.add("TaskError", m.py().get_type::<TaskError>())?;
    m.add("JobTimeoutError", m.py().get_type::<JobTimeoutError>())?;
    m.add(
        "SerializationError",
        m.py().get_type::<SerializationError>(),
    )?;

    Ok(())
}
