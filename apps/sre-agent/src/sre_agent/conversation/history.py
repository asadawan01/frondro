"""Bounded context (spec L2-M3-S09 §6.6; D8, D9, D29): what every model request of a turn carries, all pure.

A request's input is, in order: the rolling summary as one assistant message, the last `history.turns` answered turns
as user/assistant pairs (the operator's message, then the verified answer in the answer form, each cut at
`turn_chars`), one data message with the compact cited evidence items and the case-file blocks, then the operator's
new message. The summary is built by Python, one line per turn that leaves the window, oldest lines dropped to fit
`summary_chars`: no model call (D8, owner review point R2). MCP-derived text reaches the model only as data blocks;
the instructions get the trusted values of `trusted_context` only (D29).
"""

import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Final

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.claims import Claim
from sre_agent.config.models import EvidenceItems, HistoryBounds
from sre_agent.conversation.state import ConversationState, TurnRecord
from sre_agent.gateway.normalize import format_time_ns
from sre_agent.investigation.casefile import span
from sre_agent.investigation.skeptic import trusted_title
from sre_agent.investigation.state import CaseFileData
from sre_agent.llm.request import DataBlock, DataMessage, InputMessage

SUMMARY_PREFIX: Final = "Earlier in this conversation:\n"
SUMMARY_ASK_CHARS: Final = 160
SUMMARY_ANSWER_CHARS: Final = 320
NO_ANSWER: Final = "(nothing in this answer was verified)"
EMPTY_MESSAGE: Final = "(no text)"
MAX_CASE_FILES: Final = 3
CASE_BLOCK_CHARS: Final = 3000
BUDGET_NOTE: Final = " (stopped at a budget)"

_SPACE: Final = re.compile(r"\s+")


def mark(text: str, ids: Sequence[str]) -> str:
    """One segment of the answer form (S07 D14): `text [e1, e2]`, or `text [general]` with no ids."""
    return f"{text} [{', '.join(ids)}]" if ids else f"{text} [general]"


def render_answer(claims: Sequence[Claim]) -> str:
    """A verified answer in the answer form, or NO_ANSWER when nothing survived."""
    return " ".join(mark(c.text, c.evidence_ids) for c in claims) or NO_ANSWER


def one_line(text: str) -> str:
    return _SPACE.sub(" ", text).strip()


def record_of(state: ConversationState, answer: Sequence[Claim], limit: str, h: HistoryBounds) -> TurnRecord:
    """The turn's history record: the message and the longest claim prefix that render within `turn_chars`."""
    kept: list[Claim] = []
    for claim in answer:
        if len(render_answer([*kept, claim])) > h.turn_chars:
            break
        kept.append(claim)
    if not kept and answer:  # the first claim alone is too long: cut its text to fit
        first = answer[0]
        room = max(0, h.turn_chars - len(mark("", first.evidence_ids)))
        kept = [Claim(text=first.text[:room], evidence_ids=list(first.evidence_ids), general=first.general)]
    return TurnRecord(
        number=state.number,
        route=state.route.outcome if state.route is not None else "answer",
        message=state.message[: h.turn_chars],
        answer=kept,
        over_budget=bool(limit),
    )


def summary_line(r: TurnRecord) -> str:
    asked = one_line(r.message)[:SUMMARY_ASK_CHARS]
    answered = one_line(render_answer(r.answer))[:SUMMARY_ANSWER_CHARS]
    return f'#{r.number} {r.route}: asked "{asked}"; answered "{answered}"' + (BUDGET_NOTE if r.over_budget else "")


def fold(
    turns: Sequence[TurnRecord], summary: str, record: TurnRecord, h: HistoryBounds
) -> tuple[list[TurnRecord], str]:
    """The window after `record`: the last `h.turns` records, and the summary with one line per record that left it,
    whole oldest lines dropped (the last one cut) to fit `h.summary_chars`."""
    everything = [*turns, record]
    kept, out = everything[-h.turns :], everything[: -h.turns]
    lines = [*summary.splitlines(), *(summary_line(r) for r in out)]
    while len("\n".join(lines)) > h.summary_chars:
        if len(lines) > 1:
            lines.pop(0)
        else:
            lines = [lines[0][: h.summary_chars]]
    return kept, "\n".join(lines)


def history_items(turns: Sequence[TurnRecord], summary: str, h: HistoryBounds) -> list[InputMessage]:
    items = [InputMessage("assistant", SUMMARY_PREFIX + summary)] if summary else []
    for r in turns:
        items.append(InputMessage("user", r.message[: h.turn_chars] or EMPTY_MESSAGE))
        items.append(InputMessage("assistant", render_answer(r.answer)[: h.turn_chars]))
    return items


def request_input(
    history: Sequence[InputMessage], blocks: Sequence[DataBlock], message: str, turn_chars: int
) -> tuple[InputMessage | DataMessage, ...]:
    data: tuple[DataMessage, ...] = (DataMessage(tuple(blocks)),) if blocks else ()
    current = message[:turn_chars] if message.strip() else EMPTY_MESSAGE
    return (*history, *data, InputMessage("user", current))


def cited_ids(turns: Sequence[TurnRecord], case_files: Sequence[CaseFileData]) -> list[str]:
    """Distinct, in priority order: the ids the turns cite, newest turn first, then the newest case file's timeline
    and rejected-hypothesis ids."""
    ids: list[str] = [i for r in reversed(turns) for c in r.answer for i in c.evidence_ids]
    if case_files:
        case = case_files[-1]
        ids += [i for e in case.timeline for i in e.evidence_ids]
        ids += [i for r in case.rejected for i in r.evidence_ids]
    return list(dict.fromkeys(ids))


def compact(ev: pb.Evidence, chars: int) -> str:
    """One compact cited item: what it is, the container's 12-character prefix, its time, then the excerpt."""
    text = f"{ev.signal or ev.tool} | {ev.container.container_id[:12] or '-'} | {span(ev)} | {ev.excerpt}"
    return text[:chars]


def evidence_items(ledger: Mapping[str, pb.Evidence], prefer: Iterable[str], e: EvidenceItems) -> list[DataBlock]:
    """At most `e.items` records: `prefer` first, then the newest; returned in ledger order."""
    order = dict.fromkeys([*prefer, *reversed(list(ledger))])
    chosen = set([i for i in order if i in ledger][: e.items])
    return [DataBlock(i, compact(ev, e.item_chars)) for i, ev in ledger.items() if i in chosen]


def _case_text(case: CaseFileData) -> str:
    lines = [f"verdict: {case.verdict}", f"confidence: {case.confidence:.2f}"]
    lines += [f"timeline: {format_time_ns(e.time_unix_nano)} {mark(e.text, e.evidence_ids)}" for e in case.timeline]
    lines += [f"rejected: {mark(f'{r.hypothesis_id}: {r.reason}', r.evidence_ids)}" for r in case.rejected]
    lines += [f"next step: {s}" for s in case.next_steps]
    return "\n".join(lines)


def case_blocks(case_files: Sequence[CaseFileData]) -> list[DataBlock]:
    """One block per kept case file, `case-1` the oldest: model text derived from MCP data, so a block (D9)."""
    kept = case_files[-MAX_CASE_FILES:]
    return [DataBlock(f"case-{k}", _case_text(c)[:CASE_BLOCK_CHARS]) for k, c in enumerate(kept, 1)]


def trusted_context(state: ConversationState, now_ns: int) -> dict[str, object]:
    """The common prompt variables (§6.10): trusted values only; never a message, an answer or MCP text (D29)."""
    t = state.target
    target = (
        None
        if t is None
        else {
            "host_id": t.host_id,
            "container_id": t.container_id,
            "start": format_time_ns(t.start_unix_nano),
            "end": format_time_ns(t.end_unix_nano),
        }
    )
    return {
        "scope": "free" if t is None else "container",
        "target": target,
        "now": format_time_ns(now_ns),
        "hypotheses": [{"id": h.id, "title": trusted_title(h), "status": h.status} for h in state.hypotheses],
    }
