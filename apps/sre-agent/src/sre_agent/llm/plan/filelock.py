"""The cross-process refresh lock (spec L2-M3-S04 §6.4; D11).

An OS lock on `.<credentials name>.lock` beside the credential file, so `serve` and a `docker exec ... llm check` (or
two sessions) never race a rotating refresh token: `fcntl.flock` on POSIX, `msvcrt.locking` on Windows, both standard
library. Two descriptors conflict even inside one process (§7 F20), which is what lets one-process tests prove it.
Non-blocking attempts are polled, so the wait is bounded and cancellable (invariant 5). The lock file is never deleted.
"""

import os
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path

import anyio

from sre_agent.llm.plan.endpoints import LOCK_POLL_S


class LockTimeout(Exception):
    """The lock was not acquired within the wait."""


if sys.platform == "win32":
    import msvcrt

    def _try_lock(fd: int) -> bool:
        os.lseek(fd, 0, os.SEEK_SET)  # msvcrt locks from the current position (G12)
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        except OSError:  # PermissionError while another descriptor holds it (F20)
            return False
        return True

    def _unlock(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)

else:
    import fcntl

    def _try_lock(fd: int) -> bool:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        return True

    def _unlock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_UN)


@asynccontextmanager
async def exclusive(
    path: Path,
    *,
    wait_s: float,
    poll_s: float = LOCK_POLL_S,
    sleep: Callable[[float], Awaitable[None]] = anyio.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> AsyncIterator[None]:
    """Hold the exclusive lock on `path` (created 0600) for the block; LockTimeout after `wait_s`."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0), 0o600)
    try:
        deadline = clock() + wait_s
        while not _try_lock(fd):
            if clock() >= deadline:
                raise LockTimeout
            await sleep(poll_s)
        try:
            yield
        finally:
            _unlock(fd)
    finally:
        os.close(fd)
