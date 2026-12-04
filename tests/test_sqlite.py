from __future__ import annotations

import asyncio
import threading
import time
from pathlib import Path

import pytest
from queueline import (
    BrokerError,
    JobTimeoutError,
    Queue,
    SerializationError,
    TaskError,
    Worker,
)


def _sqlite_url(tmp_path: Path, name: str = "jobs.db") -> str:
    return f"sqlite:///{tmp_path / name}"


def test_sync_and_async_tasks(tmp_path: Path) -> None:
    q = Queue(_sqlite_url(tmp_path))

    @q.task
    def add(x: int, y: int = 0) -> int:
        return x + y

    @q.task(name="custom.mul")
    async def multiply(a: int, b: int) -> int:
        await asyncio.sleep(0.01)
        return a * b

    assert add(2, 3) == 5
    h1 = add.enqueue(10, y=5)
    h2 = multiply.enqueue(6, 7)
    assert h1.status() == "pending"

    worker = Worker(q, concurrency=2, poll_interval=0.01)
    processed = worker.run(max_jobs=2)
    assert processed == 2

    assert h1.status() == "completed"
    assert h1.result(timeout=2.0) == 15
    assert h2.status() == "completed"
    assert h2.result(timeout=2.0) == 42

    stats = q.stats()
    assert stats == {
        "pending": 0,
        "delayed": 0,
        "running": 0,
        "completed": 2,
        "dead": 0,
    }


def test_enqueue_batch_and_delayed_execution(tmp_path: Path) -> None:
    q = Queue(_sqlite_url(tmp_path))
    order: list[int] = []
    lock = threading.Lock()

    @q.task
    def record(val: int) -> int:
        with lock:
            order.append(val)
        return val * 2

    ids = q.enqueue_batch(
        [
            (record, (1,), None, 0.0),
            (record.name, [2], {}, 0.0),
            (record, (99,), None, 0.15),
        ]
    )
    assert len(ids) == 3
    assert q.stats()["pending"] == 2
    assert q.stats()["delayed"] == 1

    worker = Worker(q, concurrency=1, poll_interval=0.01)
    start = time.monotonic()
    processed = worker.run(max_jobs=3)
    elapsed = time.monotonic() - start
    assert processed == 3
    assert elapsed >= 0.12
    assert order[-1] == 99
    assert q.job(ids[2]).result(timeout=2.0) == 198


def test_retries_exponential_backoff_and_dlq_requeue(tmp_path: Path) -> None:
    q = Queue(_sqlite_url(tmp_path))
    state = {"calls": 0, "should_fail": True}

    @q.task(max_retries=2, retry_backoff=0.04)
    def flaky(value: str) -> str:
        state["calls"] += 1
        if state["should_fail"]:
            raise ValueError(f"boom-{state['calls']}")
        return f"ok:{value}"

    handle = flaky.enqueue("abc")
    worker = Worker(q, concurrency=1, poll_interval=0.01)
    # 1 initial attempt + 2 retries = 3 executions before landing in dead letter queue.
    processed = worker.run(max_jobs=3)
    assert processed == 3
    assert state["calls"] == 3
    assert handle.status() == "dead"

    with pytest.raises(TaskError, match="boom-3"):
        handle.result(timeout=1.0)

    dead = q.dead_letters()
    assert len(dead) == 1
    assert dead[0]["id"] == handle.id
    assert dead[0]["attempts"] == 3

    state["should_fail"] = False
    q.requeue_dead_letter(handle.id)
    assert handle.status() == "pending"
    assert worker.run(max_jobs=1) == 1
    assert handle.status() == "completed"
    assert handle.result(timeout=1.0) == "ok:abc"
    assert q.dead_letters() == []


def test_task_timeout_and_stop(tmp_path: Path) -> None:
    q = Queue(_sqlite_url(tmp_path))

    @q.task(max_retries=0, timeout=0.05)
    def too_slow() -> str:
        time.sleep(0.4)
        return "done"

    handle = too_slow.enqueue()
    worker = Worker(q, concurrency=1, poll_interval=0.01)
    assert worker.run(max_jobs=1) == 1
    assert handle.status() == "dead"

    with pytest.raises(JobTimeoutError, match="exceeded"):
        handle.result(timeout=1.0)

    slow_pending = too_slow.enqueue()
    bg = Worker(q, concurrency=1, poll_interval=0.01)
    t = threading.Thread(target=bg.run, daemon=True)
    t.start()
    bg.stop()
    t.join(timeout=2.0)
    assert not t.is_alive()

    with pytest.raises(JobTimeoutError):
        slow_pending.result(timeout=0.05)


def test_concurrent_workers_no_double_execution(tmp_path: Path) -> None:
    db_url = _sqlite_url(tmp_path)
    q1 = Queue(db_url)
    q2 = Queue(db_url)
    seen: list[int] = []
    lock = threading.Lock()

    def work(n: int) -> int:
        time.sleep(0.01)
        with lock:
            seen.append(n)
        return n

    t1 = q1.task(work, name="shared.work")
    q2.task(work, name="shared.work")

    ids = q1.enqueue_batch([(t1, (i,), None, 0.0) for i in range(40)])

    w1 = Worker(q1, concurrency=2, poll_interval=0.005)
    w2 = Worker(q2, concurrency=2, poll_interval=0.005)

    th1 = threading.Thread(target=w1.run, kwargs={"max_jobs": 40})
    th2 = threading.Thread(target=w2.run, kwargs={"max_jobs": 40})
    th1.start()
    th2.start()

    for jid in ids:
        assert q1.job(jid).result(timeout=10.0) >= 0

    w1.stop()
    w2.stop()
    th1.join(timeout=5.0)
    th2.join(timeout=5.0)

    assert sorted(seen) == list(range(40))


def test_error_conditions(tmp_path: Path) -> None:
    with pytest.raises(BrokerError):
        Queue("amqp://localhost/vhost")

    q = Queue(_sqlite_url(tmp_path))

    @q.task
    def echo(payload: object) -> object:
        return payload

    with pytest.raises(SerializationError):
        echo.enqueue(object())
