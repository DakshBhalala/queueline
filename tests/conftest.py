from __future__ import annotations

import os
import subprocess
import time
from collections.abc import Generator
from pathlib import Path

import pytest

PACKAGE_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = PACKAGE_DIR


def _find_redis_server_binary() -> Path | None:
    target_dir = Path(os.environ.get("CARGO_TARGET_DIR", str(REPO_ROOT / "target")))
    exe_name = "redis_server.exe" if os.name == "nt" else "redis_server"
    for profile in ("release", "debug"):
        candidate = target_dir / profile / "examples" / exe_name
        if candidate.is_file():
            return candidate
    return None


@pytest.fixture(scope="session")
def redis_server() -> Generator[tuple[str, int], None, None]:
    binary = _find_redis_server_binary()
    if binary is None:
        subprocess.run(
            [
                "cargo",
                "build",
                "--release",
                "--manifest-path",
                str(PACKAGE_DIR / "Cargo.toml"),
                "--example",
                "redis_server",
            ],
            check=True,
            cwd=str(REPO_ROOT),
        )
        binary = _find_redis_server_binary()
    assert binary is not None, "redis_server example binary was not built"

    proc = subprocess.Popen(
        [str(binary), "0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    deadline = time.monotonic() + 10.0
    port: int | None = None
    while time.monotonic() < deadline:
        line = proc.stdout.readline().strip()
        if line.startswith("READY "):
            port = int(line.split()[1])
            break
        if proc.poll() is not None:
            stderr_out = proc.stderr.read() if proc.stderr else ""
            raise RuntimeError(f"redis_server exited early: {stderr_out}")
        time.sleep(0.02)

    if port is None:
        proc.kill()
        raise RuntimeError("Timed out waiting for redis_server readiness")

    try:
        yield ("127.0.0.1", port)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
