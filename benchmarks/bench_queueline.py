from __future__ import annotations

import ctypes
import importlib.metadata
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from ctypes import wintypes
from pathlib import Path

from queueline import Queue, Worker

RUNS = 5
ENQUEUE_COUNT = 5_000
DRAIN_COUNT = 2_000
CELERY_COUNT = 500


class _ProcessMemoryCounters(ctypes.Structure):
    _fields_ = [
        ("cb", wintypes.DWORD),
        ("PageFaultCount", wintypes.DWORD),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def peak_rss_mb() -> float:
    if os.name == "nt":
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        kernel32.K32GetProcessMemoryInfo.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(_ProcessMemoryCounters),
            wintypes.DWORD,
        ]
        kernel32.K32GetProcessMemoryInfo.restype = wintypes.BOOL
        counters = _ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(_ProcessMemoryCounters)
        ok = kernel32.K32GetProcessMemoryInfo(
            kernel32.GetCurrentProcess(),
            ctypes.byref(counters),
            counters.cb,
        )
        if not ok:
            raise OSError("K32GetProcessMemoryInfo failed")
        return counters.PeakWorkingSetSize / (1024.0 * 1024.0)

    import resource

    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    divisor = 1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0
    return usage / divisor


def _run_queueline_enqueue(single_n: int, batch_n: int, workdir: str) -> tuple[float, float, float]:
    db_path = Path(workdir) / "queueline_enq.db"
    q = Queue(f"sqlite:///{db_path}")

    @q.task
    def noop(x: int) -> int:
        return x + 1

    t0 = time.perf_counter()
    for i in range(single_n):
        noop.enqueue(i)
    single_s = time.perf_counter() - t0

    t1 = time.perf_counter()
    q.enqueue_batch([(noop, (i,), None, 0.0) for i in range(batch_n)])
    batch_s = time.perf_counter() - t1

    return single_s, batch_s, peak_rss_mb()


def _run_queueline_drain(n: int, workdir: str) -> tuple[float, float]:
    db_path = Path(workdir) / "queueline_drain.db"
    q = Queue(f"sqlite:///{db_path}")

    @q.task
    def compute(x: int) -> int:
        return x * 2 + 1

    q.enqueue_batch([(compute, (i,), None, 0.0) for i in range(n)])
    worker = Worker(q, concurrency=4, poll_interval=0.002)

    t0 = time.perf_counter()
    done = worker.run(max_jobs=n)
    elapsed = time.perf_counter() - t0
    if done != n:
        raise RuntimeError(f"Expected {n} processed jobs, got {done}")
    return elapsed, peak_rss_mb()


def _run_huey_enqueue(n: int, workdir: str) -> tuple[float, float]:
    from huey import SqliteHuey

    db_path = Path(workdir) / "huey_enq.db"
    huey = SqliteHuey(filename=str(db_path))

    @huey.task()
    def noop(x: int) -> int:
        return x + 1

    t0 = time.perf_counter()
    for i in range(n):
        noop(i)
    elapsed = time.perf_counter() - t0
    return elapsed, peak_rss_mb()


def _run_huey_drain(n: int, workdir: str) -> tuple[float, float]:
    from huey import SqliteHuey
    from huey.consumer import Consumer

    db_path = Path(workdir) / "huey_drain.db"
    huey = SqliteHuey(filename=str(db_path))
    counter = 0

    @huey.task()
    def compute(x: int) -> int:
        nonlocal counter
        counter += 1
        return x * 2 + 1

    for i in range(n):
        compute(i)

    consumer = Consumer(
        huey, workers=4, worker_type="thread", periodic=False, check_worker_health=False
    )
    consumer.start()
    t0 = time.perf_counter()
    try:
        while huey.pending_count() > 0 or counter < n:
            time.sleep(0.005)
        elapsed = time.perf_counter() - t0
    finally:
        consumer.stop(graceful=True)
    return elapsed, peak_rss_mb()


def _run_celery_enqueue(n: int, workdir: str) -> tuple[float, float]:
    from celery import Celery

    db_path = Path(workdir) / "celery_enq.db"
    app = Celery(
        "bench",
        broker=f"sqla+sqlite:///{db_path}",
    )
    app.conf.task_ignore_result = True

    @app.task
    def noop(x: int) -> int:
        return x + 1

    t0 = time.perf_counter()
    for i in range(n):
        noop.delay(i)
    elapsed = time.perf_counter() - t0
    return elapsed, peak_rss_mb()


def _run_celery_drain(n: int, workdir: str) -> tuple[float, float]:
    import threading

    from celery import Celery

    db_path = Path(workdir) / "celery_drain.db"
    app = Celery(
        "bench",
        broker=f"sqla+sqlite:///{db_path}",
    )
    app.conf.task_ignore_result = True
    app.conf.worker_hijack_root_logger = False
    app.conf.worker_redirect_stdouts = False
    app.conf.worker_redirect_stdouts_level = "ERROR"

    done_lock = threading.Lock()
    done_count = 0
    finished = threading.Event()

    @app.task
    def compute(x: int) -> int:
        nonlocal done_count
        with done_lock:
            done_count += 1
            if done_count >= n:
                finished.set()
        return x * 2 + 1

    for i in range(n):
        compute.delay(i)

    worker = app.Worker(
        pool="threads",
        concurrency=4,
        loglevel="CRITICAL",
        quiet=True,
        without_gossip=True,
        without_mingle=True,
        without_heartbeat=True,
    )
    t0 = time.perf_counter()
    thread = threading.Thread(target=worker.start, daemon=True)
    thread.start()
    if not finished.wait(timeout=120.0):
        raise TimeoutError(f"Celery only completed {done_count}/{n} jobs")
    elapsed = time.perf_counter() - t0
    return elapsed, peak_rss_mb()


def _run_isolated(mode: str, n1: int, n2: int = 0) -> dict[str, float]:
    with tempfile.TemporaryDirectory() as tmpdir:
        proc = subprocess.run(
            [sys.executable, __file__, "--worker", mode, str(n1), str(n2), tmpdir],
            check=True,
            capture_output=True,
            text=True,
        )
    return json.loads(proc.stdout.strip().splitlines()[-1])


def _pkg_version(name: str) -> str:
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return "not-installed"


def _summarize(label: str, timings: list[float], rss_values: list[float], jobs: int) -> None:
    med = statistics.median(timings)
    p95 = sorted(timings)[max(0, min(len(timings) - 1, int(0.95 * len(timings)) - 1))]
    peak_rss = max(rss_values)
    throughput = jobs / med if med > 0 else 0.0
    print(
        f"{label:32s} | median={med * 1000:8.2f} ms | p95={p95 * 1000:8.2f} ms "
        f"| throughput={throughput:10.1f} jobs/s | peak_rss={peak_rss:6.2f} MB",
        flush=True,
    )


def main() -> None:
    if len(sys.argv) >= 6 and sys.argv[1] == "--worker":
        mode = sys.argv[2]
        n1 = int(sys.argv[3])
        n2 = int(sys.argv[4])
        workdir = sys.argv[5]
        if mode == "ql_enq":
            s, b, rss = _run_queueline_enqueue(n1, n2, workdir)
            payload = {"single_s": s, "batch_s": b, "rss_mb": rss}
        elif mode == "ql_drain":
            t, rss = _run_queueline_drain(n1, workdir)
            payload = {"time_s": t, "rss_mb": rss}
        elif mode == "huey_enq":
            t, rss = _run_huey_enqueue(n1, workdir)
            payload = {"time_s": t, "rss_mb": rss}
        elif mode == "huey_drain":
            t, rss = _run_huey_drain(n1, workdir)
            payload = {"time_s": t, "rss_mb": rss}
        elif mode == "celery_enq":
            t, rss = _run_celery_enqueue(n1, workdir)
            payload = {"time_s": t, "rss_mb": rss}
        elif mode == "celery_drain":
            t, rss = _run_celery_drain(n1, workdir)
            payload = {"time_s": t, "rss_mb": rss}
        else:
            raise ValueError(f"Unknown mode: {mode}")
        out = sys.__stdout__ or sys.stdout
        out.write(json.dumps(payload) + "\n")
        out.flush()
        return

    print(
        f"Versions: queueline={_pkg_version('queueline')}, "
        f"celery={_pkg_version('celery')}, huey={_pkg_version('huey')}, "
        f"sqlalchemy={_pkg_version('SQLAlchemy')}",
        flush=True,
    )
    print(f"Runs per benchmark: {RUNS} (each in an isolated subprocess)", flush=True)

    ql_single, ql_batch, ql_enq_rss = [], [], []
    huey_enq_t, huey_enq_rss = [], []
    cel_enq_t, cel_enq_rss = [], []

    for _ in range(RUNS):
        r = _run_isolated("ql_enq", ENQUEUE_COUNT, ENQUEUE_COUNT)
        ql_single.append(r["single_s"])
        ql_batch.append(r["batch_s"])
        ql_enq_rss.append(r["rss_mb"])

        if _pkg_version("huey") != "not-installed":
            rh = _run_isolated("huey_enq", ENQUEUE_COUNT)
            huey_enq_t.append(rh["time_s"])
            huey_enq_rss.append(rh["rss_mb"])

        if _pkg_version("celery") != "not-installed":
            rc = _run_isolated("celery_enq", CELERY_COUNT)
            cel_enq_t.append(rc["time_s"])
            cel_enq_rss.append(rc["rss_mb"])

    print(
        f"\n--- Enqueue jobs (SQLite broker: {ENQUEUE_COUNT} jobs; celery={CELERY_COUNT}) ---",
        flush=True,
    )
    _summarize("queueline single enqueue", ql_single, ql_enq_rss, ENQUEUE_COUNT)
    _summarize("queueline batch enqueue", ql_batch, ql_enq_rss, ENQUEUE_COUNT)
    if huey_enq_t:
        _summarize("huey single enqueue", huey_enq_t, huey_enq_rss, ENQUEUE_COUNT)
    if cel_enq_t:
        _summarize(f"celery sqla single ({CELERY_COUNT})", cel_enq_t, cel_enq_rss, CELERY_COUNT)

    ql_drain_t, ql_drain_rss = [], []
    huey_drain_t, huey_drain_rss = [], []
    cel_drain_t, cel_drain_rss = [], []

    for _ in range(RUNS):
        r = _run_isolated("ql_drain", DRAIN_COUNT)
        ql_drain_t.append(r["time_s"])
        ql_drain_rss.append(r["rss_mb"])

        if _pkg_version("huey") != "not-installed":
            rh = _run_isolated("huey_drain", DRAIN_COUNT)
            huey_drain_t.append(rh["time_s"])
            huey_drain_rss.append(rh["rss_mb"])

        if _pkg_version("celery") != "not-installed":
            rc = _run_isolated("celery_drain", CELERY_COUNT)
            cel_drain_t.append(rc["time_s"])
            cel_drain_rss.append(rc["rss_mb"])

    print(
        f"\n--- Drain & Execute jobs (4 threads, SQLite: {DRAIN_COUNT}; celery={CELERY_COUNT}) ---",
        flush=True,
    )
    _summarize("queueline drain", ql_drain_t, ql_drain_rss, DRAIN_COUNT)
    if huey_drain_t:
        _summarize("huey drain", huey_drain_t, huey_drain_rss, DRAIN_COUNT)
    if cel_drain_t:
        _summarize(f"celery threads ({CELERY_COUNT})", cel_drain_t, cel_drain_rss, CELERY_COUNT)


if __name__ == "__main__":
    main()
