from __future__ import annotations

import asyncio
import threading
import time

import pytest
from queueline import Queue, TaskError, Worker


def test_redis_end_to_end(redis_server: tuple[str, int]) -> None:
    host, port = redis_server
    q = Queue(f"redis://{host}:{port}/0", default_queue="redis_q")

    @q.task
    def square(x: int) -> int:
        return x * x

    @q.task
    async def async_greet(name: str) -> str:
        await asyncio.sleep(0.01)
        return f"hi {name}"

    h1 = square.enqueue(9)
    h2 = async_greet.enqueue("rust")
    batch_ids = q.enqueue_batch(
        [
            (square, (3,), None, 0.0),
            (square, (4,), None, 0.08),
        ]
    )

    stats_before = q.stats("redis_q")
    assert stats_before["pending"] == 3
    assert stats_before["delayed"] == 1

    worker = Worker(q, queues=["redis_q"], concurrency=2, poll_interval=0.01)
    assert worker.run(max_jobs=4) == 4

    assert h1.result(timeout=2.0) == 81
    assert h2.result(timeout=2.0) == "hi rust"
    assert q.job(batch_ids[0]).result(timeout=2.0) == 9
    assert q.job(batch_ids[1]).result(timeout=2.0) == 16

    stats_after = q.stats("redis_q")
    assert stats_after["pending"] == 0
    assert stats_after["delayed"] == 0
    assert stats_after["completed"] == 4


def test_redis_retry_and_dead_letter(redis_server: tuple[str, int]) -> None:
    host, port = redis_server
    q = Queue(f"redis://{host}:{port}/0", default_queue="dlq_q")
    attempts = {"count": 0, "fail": True}

    @q.task(max_retries=1, retry_backoff=0.03)
    def fragile() -> str:
        attempts["count"] += 1
        if attempts["fail"]:
            raise RuntimeError("redis-fail")
        return "recovered"

    handle = fragile.enqueue()
    worker = Worker(q, queues=["dlq_q"], concurrency=1, poll_interval=0.01)

    t = threading.Thread(target=worker.run, kwargs={"max_jobs": 2}, daemon=True)
    t.start()
    t.join(timeout=5.0)
    assert not t.is_alive()

    assert attempts["count"] == 2
    assert handle.status() == "dead"
    with pytest.raises(TaskError, match="redis-fail"):
        handle.result(timeout=1.0)

    dead = q.dead_letters()
    assert len(dead) == 1
    assert dead[0]["id"] == handle.id

    attempts["fail"] = False
    q.requeue_dead_letter(handle.id)
    time.sleep(0.01)
    assert worker.run(max_jobs=1) == 1
    assert handle.result(timeout=2.0) == "recovered"
    assert q.dead_letters() == []
