"""Helpers for the recon and signal tests (spec L2-M3-S05 §10.2, D28): the authored scenarios, the recon fixture graph
compiled with the real S05 functions, a run with a NodeContext, and synthetic extracts for the pure signal tests."""

import json
import shutil
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from google.protobuf.message import Message
from mcpfake import CID1, FakeMcp, Reply, error_text

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config import load_and_compile
from sre_agent.gateway.normalize import parse_time_ns
from sre_agent.graph.context import NodeContext
from sre_agent.investigation import recon, signals
from sre_agent.investigation.state import (
    DetailExtract,
    HistogramExtract,
    InvestigationState,
    LinesExtract,
    ReconResult,
    StatsExtract,
    Subject,
)
from sre_agent.registry import Registries

TESTS: Final = Path(__file__).parent
SCENARIOS: Final = TESTS / "fixtures" / "scenarios"
MIB: Final = 1048576
S: Final = 1_000_000_000
NOW: Final = "2026-11-26T12:00:00Z"
INCIDENT: Final = ("2026-11-26T09:00:00Z", "2026-11-26T09:30:00Z")  # W = 08:45:00Z-09:45:00Z (spec §6.4)


def ns(text: str) -> int:
    t = parse_time_ns(text)
    assert t is not None, text
    return t


def subject_of(start: str, end: str) -> Subject:
    return Subject(host_id="host_01", container_id=CID1, start_unix_nano=ns(start), end_unix_nano=ns(end))


@dataclass(frozen=True)
class Scenario:
    now_ns: int
    subject: Subject
    replies: list[dict[str, Any]]


def load_scenario(name: str) -> Scenario:
    doc = json.loads((SCENARIOS / f"{name}.json").read_text(encoding="utf-8"))
    s = doc["subject"]
    subject = Subject(
        host_id=s["host_id"], container_id=s["container_id"], start_unix_nano=ns(s["start"]), end_unix_nano=ns(s["end"])
    )
    return Scenario(ns(doc["now"]), subject, doc["replies"])


def script(fake: FakeMcp, scenario: Scenario, *, errors: Mapping[str, str] | None = None) -> None:
    """Each reply in file order (the first whose `when` matches wins); a tool in `errors` answers that error code."""
    errors = errors or {}
    for tool, code in errors.items():
        fake.script(tool, Reply(error=error_text(code)))
    for reply in scenario.replies:
        if reply["tool"] not in errors:
            fake.script(reply["tool"], Reply(reply["result"]), when=reply["when"])


def recon_subgraph(tmp_path: Path, stub_registries: Callable[..., Registries]) -> tuple[Any, int]:
    """The recon fixture graph over the committed agent.yaml, with the real S05 functions; its `investigate` body."""
    config = tmp_path / "config"
    config.mkdir()
    shutil.copy(TESTS.parent / "config" / "agent.yaml", config / "agent.yaml")
    shutil.copy(TESTS / "fixtures" / "recon" / "graph.yaml", config / "graph.yaml")
    reg = stub_registries([])
    reg.node("recon.evidence_pack")(recon.evidence_pack)
    reg.node("recon.fetch")(recon.fetch)
    reg.node("signals.detect")(signals.detect)
    reg.state("investigation.v1")(InvestigationState)
    _, compiled = load_and_compile(config, reg)
    return dict(compiled.graph.get_subgraphs())["investigate"], compiled.recursion_limit


async def run(
    subgraph: Any, limit: int, subject: Subject | None, ctx: NodeContext | None
) -> tuple[dict[str, Any], list[Message]]:
    """The final state and the custom events of one run of the investigation subgraph."""
    final: dict[str, Any] = {}
    events: list[Message] = []
    start = {"subject": subject.model_dump()} if subject is not None else {}
    kwargs = {"context": ctx} if ctx is not None else {}
    async for mode, chunk in subgraph.astream(
        start, {"recursion_limit": limit}, stream_mode=["custom", "values"], **kwargs
    ):
        if mode == "custom":
            events.append(chunk)
        else:
            final = chunk
    return final, events


# --- synthetic extracts for the pure signal tests ------------------------------------------------------------------

PLAN: Final = {c.key: c for c in recon.plan_recon(subject_of(*INCIDENT), ns(NOW))}


def stats(
    window: str = "incident",
    *,
    memory: Sequence[float | None] | None = None,
    cpu: Sequence[float | None] | None = None,
    memory_max: Sequence[float | None] | None = None,
    limit: int | None = 512 * MIB,
) -> StatsExtract:
    """60 points of 60 s over the window; memory defaults to a flat 200 MiB, CPU to 5 %."""
    w0 = PLAN[f"stats@{window}"].start_unix_nano
    mem: list[float | None] = list(memory) if memory is not None else [200.0 * MIB] * 60
    return StatsExtract(
        step_s=60,
        times_ns=[w0 + 60 * S * (i + 1) for i in range(60)],
        memory=mem,
        memory_max=list(memory_max) if memory_max is not None else [None] * 60,
        cpu=list(cpu) if cpu is not None else [5.0] * 60,
        limit_bytes=limit,
    )


def histogram(window: str, counts: Sequence[int]) -> HistogramExtract:
    w0 = PLAN[f"errors_histogram@{window}"].start_unix_nano
    return HistogramExtract(step_s=30, starts_ns=[w0 + 30 * S * j for j in range(len(counts))], counts=list(counts))


def lines(entries: Sequence[tuple[str, str]], *, more: bool = False) -> LinesExtract:
    return LinesExtract(
        times_ns=[ns(t) for t, _ in entries], times=[t for t, _ in entries], texts=[m for _, m in entries], more=more
    )


def detail(state: str, started_at: str, finished_at: str, exit_code: int | None) -> DetailExtract:
    return DetailExtract(state=state, started_at=started_at, finished_at=finished_at, exit_code=exit_code)


def step(n: int, at: int, a: float, b: float) -> list[float]:
    return [a if i < at else b for i in range(n)]


def alternating(n: int, centre: float, amplitude: float) -> list[float]:
    return [centre + (amplitude if i % 2 == 0 else -amplitude) for i in range(n)]


def recon_of(extracts: Mapping[str, Any]) -> signals.Recon:
    """A Recon over the worked example's plan whose given keys are OK with these extracts; the rest were not read."""
    results = {
        key: ReconResult(
            key=key, call_id=f"c{i}", outcome=pb.TOOL_OUTCOME_OK, cached=False, evidence_ids=[f"e{i}"], extract=ex
        )
        for i, (key, ex) in enumerate(extracts.items(), start=1)
    }
    return signals.Recon(subject_of(*INCIDENT), results, PLAN)


def nan_except(values: Sequence[float], keep: int) -> list[float | None]:
    return [v if i < keep else None for i, v in enumerate(values)]
