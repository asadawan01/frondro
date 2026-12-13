"""LangGraph's checkpoints on the agent's volume (spec L2-M3-S08 D20, D27, D35; §7 F6-F8).

`checkpoints.sqlite` is LangGraph's own file, beside S08's event log so the two never contend for one writer lock
(D10). The saver is built inside the running loop (it takes the loop and an asyncio.Lock at construction, §7 F7) with
an explicit msgpack allow-list: every model reachable from the registered state models' field annotations, so each
channel's value round-trips as its type with no "unregistered type" warning, and nothing else is rebuilt from disk.
"""

import dataclasses
import enum
import os
import typing
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import BaseModel

from sre_agent.registry import Registries

if TYPE_CHECKING:
    from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver


def state_models(registries: Registries) -> list[type]:
    """Every pydantic model, dataclass and enum reachable from the registered state models (D20); listing too much
    is harmless (§7 gotcha 8)."""
    seen: set[type] = set()

    def walk(tp: object) -> None:
        if isinstance(tp, typing.TypeAliasType):
            walk(tp.__value__)
            return
        if isinstance(tp, type):
            if tp in seen:
                return
            if issubclass(tp, BaseModel):
                seen.add(tp)
                for field in tp.model_fields.values():
                    walk(field.annotation)
                return
            if dataclasses.is_dataclass(tp):
                seen.add(tp)
                for f in dataclasses.fields(tp):
                    walk(f.type)
                return
            if issubclass(tp, enum.Enum):
                seen.add(tp)
                return
        for arg in typing.get_args(tp):
            walk(arg)

    for name in sorted(registries.states.names()):
        walk(registries.states.get(name))
    return sorted(seen, key=lambda t: f"{t.__module__}.{t.__qualname__}")


def precreate(path: Path) -> None:
    """Create the file 0600 when absent, before SQLite opens it."""
    if not path.exists():
        os.close(os.open(path, os.O_CREAT | os.O_WRONLY, 0o600))


async def open_saver(path: Path, registries: Registries) -> "AsyncSqliteSaver":
    """The saver over its own aiosqlite connection, set up (WAL, its tables); the caller closes `saver.conn`."""
    import aiosqlite
    from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
    from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

    precreate(path)
    conn = await aiosqlite.connect(path)
    saver = AsyncSqliteSaver(conn, serde=JsonPlusSerializer(allowed_msgpack_modules=state_models(registries)))
    ok = False
    try:
        await saver.setup()
        ok = True
    finally:
        if not ok:
            await conn.close()
    return saver
