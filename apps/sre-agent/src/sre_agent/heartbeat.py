"""The liveness heartbeat (spec L2-M3-I02 D15): `serve` rewrites a file, `health` checks its age.

Standard library only, so the compose probe stays far below its 3 s timeout whatever later cards import. `serve` runs
`arun` as a task on the server's own loop (spec L2-M3-S08 D13), so a wedged loop or a stalled volume makes `health`
fail: liveness of the process that serves.
"""

import asyncio
import os
import time
from pathlib import Path
from typing import Final

HEARTBEAT_NAME: Final = "heartbeat"
INTERVAL_S: Final = 5.0
STALE_AFTER_S: Final = 15.0  # 3 x INTERVAL_S


def beat(state_dir: Path) -> None:
    """Write the current time to <state_dir>/heartbeat atomically (a temporary file, then a rename)."""
    target = state_dir / HEARTBEAT_NAME
    tmp = state_dir / (HEARTBEAT_NAME + ".tmp")
    tmp.write_text(f"{int(time.time())}\n", encoding="ascii")
    os.replace(tmp, target)


async def arun(state_dir: Path, interval: float = INTERVAL_S) -> None:
    """Beat at once and then every `interval` seconds, until the task is cancelled."""
    state_dir.mkdir(parents=True, exist_ok=True)
    while True:
        beat(state_dir)
        await asyncio.sleep(interval)


def stale_reason(state_dir: Path, now: float, stale_after: float = STALE_AFTER_S) -> str | None:
    """None when the heartbeat exists and is at most `stale_after` seconds old; otherwise why not, in one line."""
    path = state_dir / HEARTBEAT_NAME
    try:
        mtime = path.stat().st_mtime
    except FileNotFoundError:
        return f"no heartbeat at {path}"
    age = now - mtime
    if age <= stale_after:
        return None
    return f"heartbeat at {path} is {int(age)}s old (stale after {int(stale_after)}s)"
