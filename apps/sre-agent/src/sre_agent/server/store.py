"""The conversation store: conversations, turns and the append-only event log (spec L2-M3-S08 §6.3; D21, D23, D27,
D37).

`conversations.sqlite` on the agent's volume, through stdlib `sqlite3` with one connection used only from the
event-loop thread, synchronously: WAL, `synchronous=NORMAL`, foreign keys on, one transaction per append, so every
check-then-transition in the host is atomic on the single-threaded loop (§6.6) and a kill loses no committed event
(§7 F18). An event's bytes are the wire `ConversationEvent` (D-240); its row effects (a turn row, the title, the route,
the state) are written in the same transaction. The schema moves by `MIGRATIONS` and `PRAGMA user_version`, one
migration per change, never edited once merged; a database newer than this code is refused (StoreError).
"""

import base64
import binascii
import os
import re
import secrets
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Final

from google.protobuf.message import Message

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.server.order import kind_of

TITLE_CHARS: Final = 80
CONVERSATION_ID: Final = re.compile(r"[0-9a-f]{32}")
_TOKEN: Final = re.compile(r"[A-Za-z0-9_-]{1,200}")

MIGRATIONS: Final[tuple[str, ...]] = (
    """
CREATE TABLE conversations (
  conversation_id   TEXT PRIMARY KEY,
  title             TEXT NOT NULL DEFAULT '',
  context           BLOB,
  created_unix_nano INTEGER NOT NULL,
  updated_unix_nano INTEGER NOT NULL,
  last_seq          INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX conversations_by_update ON conversations (updated_unix_nano DESC, conversation_id DESC);
CREATE TABLE turns (
  conversation_id    TEXT NOT NULL REFERENCES conversations (conversation_id) ON DELETE CASCADE,
  turn_id            TEXT NOT NULL,
  number             INTEGER NOT NULL,
  state              INTEGER NOT NULL,
  route              INTEGER NOT NULL DEFAULT 0,
  first_seq          INTEGER NOT NULL,
  started_unix_nano  INTEGER NOT NULL,
  finished_unix_nano INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (conversation_id, turn_id),
  UNIQUE (conversation_id, number)
);
CREATE INDEX turns_open ON turns (state) WHERE state IN (1, 2);
CREATE TABLE events (
  conversation_id TEXT NOT NULL REFERENCES conversations (conversation_id) ON DELETE CASCADE,
  seq             INTEGER NOT NULL,
  turn_id         TEXT NOT NULL,
  kind            TEXT NOT NULL,
  event           BLOB NOT NULL,
  PRIMARY KEY (conversation_id, seq)
) WITHOUT ROWID;
CREATE INDEX events_by_turn ON events (conversation_id, turn_id, seq);
CREATE TABLE pending_thread_deletes (conversation_id TEXT PRIMARY KEY);
""",
)

_CONVERSATION_COLUMNS: Final = (
    "c.conversation_id, c.title, c.context, c.created_unix_nano, c.updated_unix_nano, c.last_seq, "
    "(SELECT t.state FROM turns t WHERE t.conversation_id = c.conversation_id AND t.state IN (1, 2))"
)
_TURN_COLUMNS: Final = "turn_id, number, state, route, first_seq, started_unix_nano, finished_unix_nano"


class StoreError(Exception):
    """The conversation store cannot be used by this agent (a newer schema)."""


def title_of(text: str) -> str:
    """D37: the first non-blank line, whitespace collapsed; at most TITLE_CHARS, cut on a word boundary with '…'."""
    line = next((" ".join(raw.split()) for raw in text.splitlines() if raw.strip()), "")
    if len(line) <= TITLE_CHARS:
        return line
    cut = line.rfind(" ", 0, TITLE_CHARS - 1)
    head = line[:cut].rstrip() if cut > 0 else line[: TITLE_CHARS - 1]
    return head + "…"


def page_token(updated_unix_nano: int, conversation_id: str) -> str:
    """D23: unpadded base64url of `<updated_unix_nano>:<conversation_id>` (keyset paging)."""
    raw = f"{updated_unix_nano}:{conversation_id}".encode("ascii")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def parse_page_token(token: str) -> tuple[int, str]:
    """The keyset a token names; ValueError for anything this agent did not issue."""
    if _TOKEN.fullmatch(token) is None:
        raise ValueError("page_token is not one this agent issued")
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode("ascii")
    except (binascii.Error, UnicodeDecodeError) as exc:
        raise ValueError("page_token is not one this agent issued") from exc
    updated, _, conversation_id = raw.partition(":")
    if not updated.isdigit() or CONVERSATION_ID.fullmatch(conversation_id) is None:
        raise ValueError("page_token is not one this agent issued")
    if page_token(int(updated), conversation_id) != token:
        raise ValueError("page_token is not one this agent issued")
    return int(updated), conversation_id


def _turn(row: tuple[str, int, int, int, int, int, int]) -> pb.Turn:
    turn_id, number, state, route, first_seq, started, finished = row
    return pb.Turn(
        turn_id=turn_id,
        number=number,
        state=pb.TurnState.ValueType(state),
        route=pb.Route.ValueType(route),
        first_seq=first_seq,
        started_unix_nano=started,
        finished_unix_nano=finished,
    )


def _conversation(row: tuple[str, str, bytes | None, int, int, int, int | None]) -> pb.Conversation:
    conversation_id, title, context, created, updated, last_seq, open_state = row
    conv = pb.Conversation(
        conversation_id=conversation_id,
        title=title,
        created_unix_nano=created,
        updated_unix_nano=updated,
        last_seq=last_seq,
        open_turn_state=pb.TurnState.ValueType(open_state or 0),
    )
    if context is not None:
        conv.context.ParseFromString(context)
    return conv


def _event(blob: bytes) -> pb.ConversationEvent:
    event = pb.ConversationEvent()
    event.ParseFromString(blob)
    return event


class Store:
    def __init__(self, conn: sqlite3.Connection, now_ns: Callable[[], int]) -> None:
        self._conn = conn
        self._now_ns = now_ns

    @classmethod
    def open(cls, path: Path, *, now_ns: Callable[[], int]) -> "Store":
        if not path.exists():
            os.close(os.open(path, os.O_CREAT | os.O_WRONLY, 0o600))
        conn = sqlite3.connect(path, isolation_level=None)
        store = cls(conn, now_ns)
        ok = False
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA foreign_keys=ON")
            version = int(conn.execute("PRAGMA user_version").fetchone()[0])
            if version > len(MIGRATIONS):
                raise StoreError(f"{path.name}: schema version {version} is newer than this agent's {len(MIGRATIONS)}")
            for i in range(version, len(MIGRATIONS)):
                with store._tx():
                    for statement in MIGRATIONS[i].split(";"):
                        if statement.strip():
                            conn.execute(statement)
                    conn.execute(f"PRAGMA user_version = {i + 1}")
            ok = True
        finally:
            if not ok:
                conn.close()
        return store

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        self._conn.execute("BEGIN IMMEDIATE")
        ok = False
        try:
            yield self._conn
            ok = True
        finally:
            self._conn.execute("COMMIT" if ok else "ROLLBACK")

    def close(self) -> None:
        self._conn.close()

    # --- conversations -----------------------------------------------------------------------------------------

    def create(self, context: pb.ConversationContext | None) -> pb.Conversation:
        conversation_id = secrets.token_hex(16)
        now = self._now_ns()
        blob = context.SerializeToString() if context is not None else None
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO conversations (conversation_id, context, created_unix_nano, updated_unix_nano) "
                "VALUES (?, ?, ?, ?)",
                (conversation_id, blob, now, now),
            )
        return pb.Conversation(
            conversation_id=conversation_id, context=context, created_unix_nano=now, updated_unix_nano=now
        )

    def conversation(self, conversation_id: str) -> pb.Conversation | None:
        row = self._conn.execute(
            f"SELECT {_CONVERSATION_COLUMNS} FROM conversations c WHERE c.conversation_id = ?",  # noqa: S608
            (conversation_id,),
        ).fetchone()
        return _conversation(row) if row is not None else None

    def context(self, conversation_id: str) -> pb.ConversationContext | None:
        row = self._conn.execute(
            "SELECT context FROM conversations WHERE conversation_id = ?", (conversation_id,)
        ).fetchone()
        if row is None or row[0] is None:
            return None
        context = pb.ConversationContext()
        context.ParseFromString(row[0])
        return context

    def page(self, size: int, token: str) -> tuple[list[pb.Conversation], str]:
        """Newest first by (updated, id); ValueError for a token this agent did not issue."""
        query = f"SELECT {_CONVERSATION_COLUMNS} FROM conversations c"  # noqa: S608
        params: tuple[int | str, ...] = ()
        if token:
            params = parse_page_token(token)
            query += " WHERE (c.updated_unix_nano, c.conversation_id) < (?, ?)"
        query += " ORDER BY c.updated_unix_nano DESC, c.conversation_id DESC LIMIT ?"
        rows = self._conn.execute(query, (*params, size + 1)).fetchall()
        page = [_conversation(r) for r in rows[:size]]
        more = len(rows) > size
        return page, page_token(page[-1].updated_unix_nano, page[-1].conversation_id) if more else ""

    def delete(self, conversation_id: str) -> None:
        """Rows cascade; the LangGraph thread's delete is recorded in the same transaction (D21)."""
        with self._tx() as conn:
            conn.execute("DELETE FROM conversations WHERE conversation_id = ?", (conversation_id,))
            conn.execute("INSERT OR IGNORE INTO pending_thread_deletes VALUES (?)", (conversation_id,))

    def pending_thread_deletes(self) -> list[str]:
        return [r[0] for r in self._conn.execute("SELECT conversation_id FROM pending_thread_deletes")]

    def thread_deleted(self, conversation_id: str) -> None:
        with self._tx() as conn:
            conn.execute("DELETE FROM pending_thread_deletes WHERE conversation_id = ?", (conversation_id,))

    def expired(self, cutoff_unix_nano: int, keep: int) -> list[str]:
        """Conversations with no open turn that are idle since before the cutoff or outside the newest `keep`."""
        rows = self._conn.execute(
            "SELECT conversation_id FROM ("
            " SELECT conversation_id, updated_unix_nano,"
            "  ROW_NUMBER() OVER (ORDER BY updated_unix_nano DESC, conversation_id DESC) AS rank"
            " FROM conversations)"
            " WHERE (updated_unix_nano < ? OR rank > ?)"
            " AND conversation_id NOT IN (SELECT conversation_id FROM turns WHERE state IN (1, 2))"
            " ORDER BY updated_unix_nano, conversation_id",
            (cutoff_unix_nano, keep),
        )
        return [r[0] for r in rows]

    # --- turns -------------------------------------------------------------------------------------------------

    def turns(self, conversation_id: str) -> list[pb.Turn]:
        rows = self._conn.execute(
            f"SELECT {_TURN_COLUMNS} FROM turns WHERE conversation_id = ? ORDER BY number",  # noqa: S608
            (conversation_id,),
        )
        return [_turn(r) for r in rows]

    def turn(self, conversation_id: str, turn_id: str) -> pb.Turn | None:
        row = self._conn.execute(
            f"SELECT {_TURN_COLUMNS} FROM turns WHERE conversation_id = ? AND turn_id = ?",  # noqa: S608
            (conversation_id, turn_id),
        ).fetchone()
        return _turn(row) if row is not None else None

    def open_turn(self, conversation_id: str) -> pb.Turn | None:
        row = self._conn.execute(
            f"SELECT {_TURN_COLUMNS} FROM turns WHERE conversation_id = ? AND state IN (1, 2)",  # noqa: S608
            (conversation_id,),
        ).fetchone()
        return _turn(row) if row is not None else None

    def running_turns(self) -> list[tuple[str, pb.Turn]]:
        rows = self._conn.execute(
            f"SELECT conversation_id, {_TURN_COLUMNS} FROM turns WHERE state = 1 ORDER BY conversation_id"  # noqa: S608
        )
        return [(r[0], _turn(r[1:])) for r in rows]

    def set_running(self, conversation_id: str, turn_id: str) -> None:
        """ResumeTurn: PAUSED to RUNNING, with no event (rule 6: the turn's next event ends the pause)."""
        with self._tx() as conn:
            conn.execute(
                "UPDATE turns SET state = 1 WHERE conversation_id = ? AND turn_id = ? AND state = 2",
                (conversation_id, turn_id),
            )

    # --- events ------------------------------------------------------------------------------------------------

    def append(self, conversation_id: str, turn_id: str, message: Message) -> pb.ConversationEvent:
        """One transaction: the next seq, the event and its row effects. LookupError for an unknown conversation."""
        kind = kind_of(message)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT last_seq FROM conversations WHERE conversation_id = ?", (conversation_id,)
            ).fetchone()
            if row is None:
                raise LookupError(f"no conversation {conversation_id}")
            seq, now = int(row[0]) + 1, self._now_ns()
            event = pb.ConversationEvent(seq=seq, time_unix_nano=now, turn_id=turn_id)
            getattr(event, kind).CopyFrom(message)
            conn.execute(
                "INSERT INTO events (conversation_id, seq, turn_id, kind, event) VALUES (?, ?, ?, ?, ?)",
                (conversation_id, seq, turn_id, kind, event.SerializeToString()),
            )
            conn.execute(
                "UPDATE conversations SET last_seq = ?, updated_unix_nano = ? WHERE conversation_id = ?",
                (seq, now, conversation_id),
            )
            key = (conversation_id, turn_id)
            if kind == "turn_started":
                conn.execute(
                    "INSERT INTO turns (conversation_id, turn_id, number, state, first_seq, started_unix_nano) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (conversation_id, turn_id, event.turn_started.number, pb.TURN_STATE_RUNNING, seq, now),
                )
            elif kind == "user_message":
                conn.execute(
                    "UPDATE conversations SET title = ? WHERE conversation_id = ? AND EXISTS "
                    "(SELECT 1 FROM turns WHERE conversation_id = ? AND turn_id = ? AND number = 1)",
                    (title_of(event.user_message.text), conversation_id, *key),
                )
            elif kind == "route_chosen":
                conn.execute(
                    "UPDATE turns SET route = ? WHERE conversation_id = ? AND turn_id = ?",
                    (event.route_chosen.route, *key),
                )
            elif kind == "paused":
                conn.execute(
                    "UPDATE turns SET state = ? WHERE conversation_id = ? AND turn_id = ?",
                    (pb.TURN_STATE_PAUSED, *key),
                )
            elif kind == "turn_finished":
                conn.execute(
                    "UPDATE turns SET state = ?, finished_unix_nano = ? WHERE conversation_id = ? AND turn_id = ?",
                    (event.turn_finished.state, now, *key),
                )
        return event

    def events(self, conversation_id: str, from_seq: int, to_seq: int, limit: int) -> list[pb.ConversationEvent]:
        rows = self._conn.execute(
            "SELECT event FROM events WHERE conversation_id = ? AND seq >= ? AND seq <= ? ORDER BY seq LIMIT ?",
            (conversation_id, from_seq, to_seq, limit),
        )
        return [_event(r[0]) for r in rows]

    def turn_events(self, conversation_id: str, turn_id: str) -> list[pb.ConversationEvent]:
        rows = self._conn.execute(
            "SELECT event FROM events WHERE conversation_id = ? AND turn_id = ? ORDER BY seq",
            (conversation_id, turn_id),
        )
        return [_event(r[0]) for r in rows]

    def all_events(self, conversation_id: str) -> list[pb.ConversationEvent]:
        rows = self._conn.execute("SELECT event FROM events WHERE conversation_id = ? ORDER BY seq", (conversation_id,))
        return [_event(r[0]) for r in rows]
