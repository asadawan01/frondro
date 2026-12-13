"""The turn host (spec L2-M3-S08 §6.6, §6.9; D4, D11, D17, D21, D22, D24, D29, D31, D36; invariant 5).

One `run_turn` (S09) per SendMessage or ResumeTurn, as a plain asyncio task held in a set, at most
`server.max_running_turns` at once and at most one open turn per conversation. Every event a turn produces passes
`_append`: the order check, the store's transaction, then the hub, synchronously, so "appended before sent" holds by
construction and every check-then-transition below has no await between the check and the write. What the runner
raises is mapped per D31 with no `except Exception`: a pausing ModelError pauses the turn, another ModelError,
GatewayNotReady and EventOrderError fail it, a CancelTurn cancels it; anything else reaches the task's done callback,
which fails the turn and keeps the server serving. A shutdown appends nothing: recovery at the next start pauses each
turn left running (`Paused{INTERRUPTED}`), and ResumeTurn continues it from its last checkpoint. Scopes are held in
an LRU of `server.scopes_held`, never evicting a running turn's, and rebuilt from the log (D29). Logs carry ids,
numbers, states, reasons and counts only.
"""

import asyncio
import functools
import logging
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

import anyio
import grpc
from google.protobuf.message import Message

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.loader import LoadedConfig
from sre_agent.conversation.runner import Resume, TurnInput, TurnOutcome, rebuild_scope, subject_of
from sre_agent.conversation.state import ConversationState
from sre_agent.gateway import ConversationScope, Gateway, GatewayNotReady
from sre_agent.graph.context import NodeContext
from sre_agent.investigation.recon import parse_duration
from sre_agent.llm.client import USAGE_SINK, LLMClient
from sre_agent.llm.errors import ModelError
from sre_agent.llm.status import paused
from sre_agent.server.hub import Hub, Subscriber
from sre_agent.server.order import EventOrderError, TurnOrder, kind_of
from sre_agent.server.runs import NodeRuns
from sre_agent.server.store import Store

if TYPE_CHECKING:
    from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

    from sre_agent.graph.compiler import CompiledGraph

INTERRUPTED_DETAIL: Final = "the agent restarted while the turn ran"
_OPEN: Final = {pb.TURN_STATE_RUNNING: "running", pb.TURN_STATE_PAUSED: "paused"}

Runner = Callable[..., Awaitable[TurnOutcome]]  # run_turn's signature (conversation/runner.py)

log = logging.getLogger("sre_agent")


class Refusal(Exception):
    """A call refused with a gRPC status code and a detail for people (never a secret)."""

    def __init__(self, code: grpc.StatusCode, detail: str) -> None:
        super().__init__(detail)
        self.code = code
        self.detail = detail


def _state_name(state: int) -> str:
    return pb.TurnState.Name(pb.TurnState.ValueType(state)).removeprefix("TURN_STATE_").lower()


@dataclass(eq=False)
class _Run:
    """One running segment of a turn."""

    conversation_id: str
    turn_id: str
    number: int
    task: "asyncio.Task[None] | None" = None
    cancel: anyio.CancelScope | None = None
    cancel_requested: bool = False
    ended: bool = False  # the segment appended its own end (TurnFinished or Paused)
    events: int = 0


class ScopeCache:
    """The conversations' scopes, least recently used first (D29)."""

    def __init__(self, held: int) -> None:
        self._held = held
        self._scopes: OrderedDict[str, ConversationScope] = OrderedDict()

    def __contains__(self, conversation_id: object) -> bool:
        return conversation_id in self._scopes

    def get(
        self, conversation_id: str, build: Callable[[], ConversationScope], pinned: Callable[[str], bool]
    ) -> ConversationScope:
        scope = self._scopes.get(conversation_id)
        if scope is None:
            scope = self._scopes[conversation_id] = build()
        self._scopes.move_to_end(conversation_id)
        for held in list(self._scopes):
            if len(self._scopes) <= self._held:
                break
            if held != conversation_id and not pinned(held):
                del self._scopes[held]
        return scope

    def drop(self, conversation_id: str) -> None:
        self._scopes.pop(conversation_id, None)


class TurnHost:
    def __init__(
        self,
        *,
        store: Store,
        hub: Hub,
        loaded: LoadedConfig,
        compiled: "CompiledGraph",
        gateway: Gateway,
        llm: LLMClient,
        saver: "AsyncSqliteSaver",
        runner: Runner,
        now_ns: Callable[[], int],
        monotonic_ns: Callable[[], int],
    ) -> None:
        self._store = store
        self._hub = hub
        self._loaded = loaded
        self._compiled = compiled
        self._gateway = gateway
        self._llm = llm
        self._saver = saver
        self._runner = runner
        self._now_ns = now_ns
        self._monotonic_ns = monotonic_ns
        self.bounds = loaded.agent.server
        self.stopping = False
        self.scopes = ScopeCache(self.bounds.scopes_held)
        self._running: dict[str, _Run] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._orders: dict[tuple[str, str], TurnOrder] = {}

    @property
    def running(self) -> int:
        return len(self._running)

    # --- the append path (§6.4) --------------------------------------------------------------------------------

    def _append(self, conversation_id: str, turn_id: str, message: Message) -> pb.ConversationEvent:
        kind = kind_of(message)
        key = (conversation_id, turn_id)
        order = self._orders.get(key)
        if order is None:
            order = self._orders[key] = TurnOrder.fold(self._store.turn_events(conversation_id, turn_id))
        order.check(kind, message)
        event = self._store.append(conversation_id, turn_id, message)
        self._hub.publish(conversation_id, event)
        if kind in ("paused", "turn_finished"):
            self._orders.pop(key, None)  # rebuilt from the log if the turn resumes
        return event

    # --- the calls (§6.6) --------------------------------------------------------------------------------------

    def _conversation(self, conversation_id: str) -> pb.Conversation:
        conv = self._store.conversation(conversation_id)
        if conv is None:
            raise Refusal(grpc.StatusCode.NOT_FOUND, f"no conversation {conversation_id}")
        return conv

    def _turn(self, conversation_id: str, turn_id: str) -> pb.Turn:
        self._conversation(conversation_id)
        turn = self._store.turn(conversation_id, turn_id)
        if turn is None:
            raise Refusal(grpc.StatusCode.NOT_FOUND, f"no turn {turn_id} in conversation {conversation_id}")
        return turn

    def _at_capacity(self) -> None:
        if len(self._running) >= self.bounds.max_running_turns:
            n = self.bounds.max_running_turns
            raise Refusal(
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                f"the agent is running its maximum of {n} turns; try again when one finishes",
            )

    def _scope(self, conversation_id: str) -> ConversationScope:
        def build() -> ConversationScope:
            return rebuild_scope(conversation_id, self._loaded.agent, self._store.all_events(conversation_id))

        return self.scopes.get(conversation_id, build, pinned=lambda c: c in self._running)

    def start(self, conversation_id: str, text: str) -> tuple[pb.Turn, Subscriber]:
        """SendMessage: refuse, or open the turn and start its task; the subscriber follows that turn (D4)."""
        if not text.strip():
            raise Refusal(grpc.StatusCode.INVALID_ARGUMENT, "the message is empty")
        if len(text) > self.bounds.message_chars:
            limit = self.bounds.message_chars
            raise Refusal(grpc.StatusCode.INVALID_ARGUMENT, f"the message is longer than {limit} characters")
        conv = self._conversation(conversation_id)
        open_turn = self._store.open_turn(conversation_id)
        if open_turn is not None:
            raise Refusal(
                grpc.StatusCode.FAILED_PRECONDITION,
                f"turn {open_turn.turn_id} is {_OPEN[open_turn.state]}; send after it finishes, or cancel or resume it",
            )
        self._at_capacity()
        turns = self._store.turns(conversation_id)
        number = turns[-1].number + 1 if turns else 1
        turn_id = f"t{number}"
        scope = self._scope(conversation_id)
        sub = self._hub.subscribe(
            conversation_id, cutoff=conv.last_seq, turn_id=turn_id, buffer=self.bounds.subscriber_buffer
        )
        self._append(conversation_id, turn_id, pb.TurnStarted(number=number, config_digest=self._compiled.digest))
        self._append(conversation_id, turn_id, pb.UserMessage(text=text))
        turn_input = TurnInput(turn_id, number, text, subject_of(self._store.context(conversation_id)))
        self._launch(_Run(conversation_id, turn_id, number), turn_input, None, scope)
        log.info("turn %s %d: started", conversation_id, number)
        turn = self._store.turn(conversation_id, turn_id)
        return turn or pb.Turn(turn_id=turn_id, number=number), sub

    def resume(self, conversation_id: str, turn_id: str) -> pb.Turn:
        """ResumeTurn: a PAUSED turn continues from its last checkpoint; a plan hold is cleared (D11, D17)."""
        turn = self._turn(conversation_id, turn_id)
        if turn.state != pb.TURN_STATE_PAUSED:
            raise Refusal(grpc.StatusCode.FAILED_PRECONDITION, f"turn {turn_id} is not paused")
        self._at_capacity()
        self._llm.clear_pause()
        events = self._store.turn_events(conversation_id, turn_id)
        ticks = [e.budget_tick for e in events if e.HasField("budget_tick")]
        evidence = frozenset(e.evidence_added.evidence.evidence_id for e in events if e.HasField("evidence_added"))
        text = next((e.user_message.text for e in events if e.HasField("user_message")), "")
        scope = self._scope(conversation_id)
        self._store.set_running(conversation_id, turn_id)
        turn_input = TurnInput(turn_id, turn.number, text, subject_of(self._store.context(conversation_id)))
        resume = Resume(tick=ticks[-1] if ticks else None, evidence=evidence)
        self._launch(_Run(conversation_id, turn_id, turn.number), turn_input, resume, scope)
        log.info("turn %s %d: resumed", conversation_id, turn.number)
        return self._store.turn(conversation_id, turn_id) or turn

    async def cancel(self, conversation_id: str, turn_id: str) -> pb.Turn:
        """CancelTurn (D24): a PAUSED turn ends at once; a RUNNING one when its task unwinds."""
        turn = self._turn(conversation_id, turn_id)
        if turn.state not in _OPEN:
            raise Refusal(
                grpc.StatusCode.FAILED_PRECONDITION, f"turn {turn_id} already finished ({_state_name(turn.state)})"
            )
        run = self._running.get(conversation_id)
        if turn.state == pb.TURN_STATE_RUNNING and run is not None and run.turn_id == turn_id and run.task is not None:
            run.cancel_requested = True
            if run.cancel is not None:
                run.cancel.cancel()
            await asyncio.wait({run.task})
            turn = self._turn(conversation_id, turn_id)
        if turn.state == pb.TURN_STATE_PAUSED:
            self._append(conversation_id, turn_id, pb.TurnFinished(state=pb.TURN_STATE_CANCELLED))
            log.info("turn %s %d: cancelled (0 events)", conversation_id, turn.number)
            turn = self._turn(conversation_id, turn_id)
        if turn.state != pb.TURN_STATE_CANCELLED:
            raise Refusal(
                grpc.StatusCode.FAILED_PRECONDITION, f"turn {turn_id} already finished ({_state_name(turn.state)})"
            )
        return turn

    async def delete(self, conversation_id: str) -> None:
        """DeleteConversation (D21): rows, events, subscribers, scope, then the LangGraph thread."""
        self._conversation(conversation_id)
        open_turn = self._store.open_turn(conversation_id)
        if open_turn is not None and open_turn.state == pb.TURN_STATE_RUNNING:
            raise Refusal(grpc.StatusCode.FAILED_PRECONDITION, f"turn {open_turn.turn_id} is running; cancel it first")
        self._remove(conversation_id, "request")
        await self._delete_thread(conversation_id)

    def _remove(self, conversation_id: str, reason: str) -> None:
        self._store.delete(conversation_id)
        self._hub.close(conversation_id)
        self.scopes.drop(conversation_id)
        for key in [k for k in self._orders if k[0] == conversation_id]:
            del self._orders[key]
        log.info("conversation %s: deleted (%s)", conversation_id, reason)

    async def _delete_thread(self, conversation_id: str) -> None:
        await self._saver.adelete_thread(conversation_id)
        self._store.thread_deleted(conversation_id)

    # --- the turn task (§6.6) ----------------------------------------------------------------------------------

    def _launch(self, run: _Run, turn_input: TurnInput, resume: Resume | None, scope: ConversationScope) -> None:
        self._running[run.conversation_id] = run
        task = asyncio.create_task(self._drive(run, turn_input, resume, scope))
        run.task = task
        self._tasks.add(task)
        task.add_done_callback(functools.partial(self._done, run))

    def _emit_for(self, run: _Run) -> Callable[[Message], None]:
        def emit(message: Message) -> None:
            self._append(run.conversation_id, run.turn_id, message)
            run.events += 1

        return emit

    def _end(self, run: _Run, *messages: Message) -> None:
        for message in messages:
            self._append(run.conversation_id, run.turn_id, message)
            run.events += 1
        run.ended = True

    def _fail(self, run: _Run, node_id: str, message: str) -> None:
        self._end(run, pb.Failed(node_id=node_id, message=message), pb.TurnFinished(state=pb.TURN_STATE_FAILED))
        log.info("turn %s %d: failed (%d events)", run.conversation_id, run.number, run.events)

    async def _drive(self, run: _Run, turn_input: TurnInput, resume: Resume | None, scope: ConversationScope) -> None:
        emit = self._emit_for(run)
        runs = NodeRuns(
            self._loaded.graph,
            self._loaded.prompts,
            self._store.turn_events(run.conversation_id, run.turn_id),
            emit=emit,
            monotonic_ns=self._monotonic_ns,
        )
        token = USAGE_SINK.set(runs.record_usage)  # in the turn's own task, so concurrent turns never mix
        ctx = NodeContext(self._gateway, scope, now_ns=self._now_ns, llm=self._llm, config=self._loaded)
        try:
            with anyio.CancelScope() as cancel:
                run.cancel = cancel
                if run.cancel_requested:
                    cancel.cancel()
                try:
                    outcome = await self._runner(
                        self._compiled,
                        ctx,
                        turn_input,
                        emit=emit,
                        modes=("tasks",),
                        observe=runs.observe,
                        resume=resume,
                    )
                except ModelError as exc:
                    if not self.stopping:
                        pause = paused(exc)
                        if pause is None:
                            self._fail(run, runs.first_error(), str(exc))
                        else:
                            self._end(run, pause)
                            log.info("turn %s %d: paused (%s)", run.conversation_id, run.number, exc.reason)
                except (GatewayNotReady, EventOrderError) as exc:
                    if not self.stopping:
                        self._fail(run, runs.first_error(), str(exc))
                else:
                    self._end(run, pb.TurnFinished(state=outcome.state))
                    state = _state_name(outcome.state)
                    log.info("turn %s %d: %s (%d events)", run.conversation_id, run.number, state, run.events)
            if cancel.cancelled_caught and not run.ended and not self.stopping:
                self._end(run, pb.TurnFinished(state=pb.TURN_STATE_CANCELLED))
                log.info("turn %s %d: cancelled (%d events)", run.conversation_id, run.number, run.events)
        finally:
            USAGE_SINK.reset(token)
            if self._running.get(run.conversation_id) is run:
                del self._running[run.conversation_id]

    def _done(self, run: _Run, task: "asyncio.Task[None]") -> None:
        """D31's catch-all: whatever else the turn raised fails it, and the server keeps serving."""
        self._tasks.discard(task)
        if task.cancelled() or run.ended or self.stopping:
            return
        exc = task.exception()
        if exc is None:
            return
        name = type(exc).__name__
        log.error("turn %s %d: internal error %s", run.conversation_id, run.number, name)
        try:
            self._fail(run, "", f"internal error: {name}")
        except EventOrderError as order:  # the turn already answered: recovery closes it at the next start
            log.error("turn %s %d: not closed: %s", run.conversation_id, run.number, order)

    async def stop(self) -> None:
        """Shutdown (D22): cancel every turn task and await them, before the saver closes (§7 gotcha 5)."""
        self.stopping = True
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks)

    # --- recovery and retention (§6.9; D21, D36) ---------------------------------------------------------------

    async def recover(self) -> None:
        threads = 0
        for conversation_id in self._store.pending_thread_deletes():
            await self._delete_thread(conversation_id)
            threads += 1
        interrupted = closed = 0
        for conversation_id, turn in self._store.running_turns():
            events = self._store.turn_events(conversation_id, turn.turn_id)
            if any(e.HasField("answer_ready") for e in events):
                cfg: Any = {"configurable": {"thread_id": conversation_id}}
                values = (await self._compiled.graph.aget_state(cfg)).values
                limit = ConversationState.model_validate(values).limit if values else ""
                state = pb.TURN_STATE_OVER_BUDGET if limit else pb.TURN_STATE_COMPLETED
                self._append(conversation_id, turn.turn_id, pb.TurnFinished(state=state))
                closed += 1
            else:
                interrupted_by = pb.Paused(
                    reason=pb.PAUSE_REASON_INTERRUPTED, detail=INTERRUPTED_DETAIL, resume_after_unix_nano=0
                )
                self._append(conversation_id, turn.turn_id, interrupted_by)
                interrupted += 1
        log.info("recovery: %d turns interrupted, %d closed, %d threads deleted", interrupted, closed, threads)
        await self.sweep()

    async def sweep(self) -> None:
        """Retention (D21): the expired conversations with no open turn, through the delete path."""
        retention = self.bounds.retention
        cutoff = self._now_ns() - parse_duration(retention.max_age) * 10**9
        removed = 0
        while True:
            expired = [c for c in self._store.expired(cutoff, retention.max_conversations) if c not in self._running]
            if not expired:
                break
            self._remove(expired[0], "retention")
            await self._delete_thread(expired[0])
            removed += 1
        if removed:
            log.info("retention: %d conversations removed", removed)
