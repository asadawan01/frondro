"""The liveness contract compose's healthcheck relies on (spec L2-M3-I02 D15, AC4): `health` is 0 iff the
heartbeat exists and is at most 15 s old, and `serve`'s loop keeps it fresh until stopped."""

import asyncio
import contextlib
import os
import re
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from sre_agent import heartbeat
from sre_agent.cli import main


async def _await_for(cond: Callable[[], bool], timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return True
        await asyncio.sleep(0.01)
    return cond()


@pytest.mark.parametrize("state", ["fresh", "stale", "missing"])
def test_health(state: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    if state != "missing":
        heartbeat.beat(tmp_path)
    if state == "stale":
        old = time.time() - 60
        os.utime(tmp_path / heartbeat.HEARTBEAT_NAME, (old, old))

    code = main(["health", "--state-dir", str(tmp_path)])
    err = capsys.readouterr().err

    if state == "fresh":
        assert code == 0
        assert err == ""
    elif state == "stale":
        assert code == 1
        age = re.search(r"is (\d+)s old", err)
        assert age is not None, err
        assert int(age.group(1)) >= 60
    else:
        assert code == 1
        assert "no heartbeat" in err
    if code:
        assert err.startswith("sre-agent health: ")
        assert err.count("\n") == 1


@pytest.mark.anyio
async def test_serve_beats_until_stopped(tmp_path: Path) -> None:
    """The heartbeat is a task on serve's own loop (spec L2-M3-S08 D13): it beats until cancelled."""
    state = tmp_path / "state"
    beat_file = state / heartbeat.HEARTBEAT_NAME
    task = asyncio.create_task(heartbeat.arun(state, interval=0.05))
    try:
        assert await _await_for(beat_file.exists), "arun never wrote the first heartbeat"
        beat_file.unlink(missing_ok=True)
        assert await _await_for(beat_file.exists), "arun stopped beating"
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    assert task.cancelled(), "arun ignored the cancellation"
    assert main(["health", "--state-dir", str(state)]) == 0
