# queueline

`queueline` is a Rust-driven background task queue for Python where `tokio` owns broker I/O, scheduling, exponential-backoff retries, and dead-letter queues against embedded WAL SQLite or Redis/Valkey, acquiring the GIL only to invoke Python callables. In v0.1 it does not cover AMQP brokers, `pickle` serialization, task DAGs/chords, or cron schedules.

## Install

```bash
pip install queueline
```

## Usage

```python
from queueline import Queue, Worker

q = Queue("sqlite:///jobs.db")


@q.task(max_retries=3, retry_backoff=1.0)
def add(x: int, y: int) -> int:
    return x + y


handle = add.enqueue(20, 22)
worker = Worker(q, concurrency=4)
worker.run(max_jobs=1)
print(handle.result(timeout=5.0))
```

## v0.1 Benchmarks

Measured via `benchmarks/bench_queueline.py` on Windows 11 x86_64, CPython 3.14.6 (`queueline` 0.1.0, `huey` 3.5.4, `celery` 5.7.0, `SQLAlchemy` 2.1.9; 5 isolated subprocess runs per benchmark with SQLite brokers and 4 worker threads):

| Workload | Median (ms) | p95 (ms) | Throughput (jobs/s) | Peak RSS (MB) |
| --- | ---: | ---: | ---: | ---: |
| `queueline` single enqueue (5,000 jobs) | 731.47 | 1148.36 | 6,835.6 | 29.08 |
| `queueline` batch enqueue (5,000 jobs) | 31.16 | 63.57 | 160,478.6 | 29.08 |
| `huey` single enqueue (5,000 jobs) | 12905.19 | 13288.83 | 387.4 | 30.16 |
| `celery` `sqla+sqlite` single enqueue (500 jobs) | 5058.27 | 8303.75 | 98.8 | 70.89 |
| `queueline` drain (2,000 jobs) | 1159.23 | 1272.75 | 1,725.3 | 25.96 |
| `huey` drain (2,000 jobs) | 8783.44 | 8814.73 | 227.7 | 30.22 |
| `celery` `threads` drain (500 jobs) | 4571.98 | 4744.30 | 109.4 | 72.81 |

## v0.1 Limits

- Task arguments, keyword arguments, and return values must be JSON-serializable (`SerializationError` on non-JSON objects); no `pickle` codec, workflows/chains, or periodic cron scheduler.
- Supports `sqlite:///` (single-node embedded WAL database) and `redis://` (standard Redis commands without Lua scripts); no RabbitMQ/AMQP or Redis Cluster support.
- Per-task timeouts (`JobTimeoutError`) apply cooperatively around sync calls and `asyncio` coroutines via Tokio timers without forcefully terminating native OS threads stuck in C extensions.

## Related

- [figline](https://github.com/DakshBhalala/figline) - 2D scientific plotting library backed by `tiny-skia`, `parley`, and `krilla`
- [pdfline](https://github.com/DakshBhalala/pdfline) - Programmatic PDF builder backed by `parley` and `krilla`
- [sshline](https://github.com/DakshBhalala/sshline) - Synchronous and `asyncio` SSHv2 and SFTP client backed by `russh`
