"""The analysts (spec L2-M3-S06 §6.11; D1, D2, D22): `analysts` fans the planned tests out by `Send`, and each
`analyst` run executes one registered diagnostic through the gateway, with no model call (🔶9 choice 11 (a)).

`run_test` checks the outcome's shape, records a computed finding once as derived evidence (D-273) and emits its
`EvidenceAdded` outside any call bracket (D-275). `BudgetExhausted` and `GatewayNotReady` are never caught. The log
carries the test name, its status and counts, never an argument, a query or an excerpt (§6.15).
"""

import logging
from typing import Any

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.gateway import ConversationScope, normalize
from sre_agent.gateway.values import Emit, JsonValue
from sre_agent.graph.context import NodeContext, node_context
from sre_agent.investigation.diagnostics import DIAGNOSTICS, Derived, Outcome, Reads
from sre_agent.investigation.state import DiagnosticResult, InvestigationState, PlannedTest
from sre_agent.registry import NAME_PATTERN, REGISTRIES

log = logging.getLogger("sre_agent")


def _checked(use: str, out: Outcome, scope: ConversationScope) -> None:
    """The outcome's shape (§6.11 step 3); a violation is a programming error in the diagnostic."""
    if out.status == "found" and not (out.evidence_ids or out.derived):
        raise ValueError(f"diagnostic {use!r} found nothing to cite")
    if out.status == "none" and not out.evidence_ids:
        raise ValueError(f"diagnostic {use!r} saw nothing but cites no read")
    if out.status == "blind" and (not NAME_PATTERN.fullmatch(out.blind_spot) or out.evidence_ids or out.derived):
        raise ValueError(f"diagnostic {use!r} is blind without a blind-spot name, or with evidence")
    unknown = [i for i in out.evidence_ids if i not in scope.ledger]
    if unknown:
        raise ValueError(f"diagnostic {use!r} cites ids not in the ledger: {unknown}")


def _derived_evidence(use: str, d: Derived) -> pb.Evidence:
    sources: list[JsonValue] = [*d.derived_from]
    span: list[JsonValue] = [d.start_ns, d.end_ns]
    ev = pb.Evidence(
        signal=use,
        arguments_digest=normalize.arguments_digest({"test": use, "derived_from": sources, "range": span}),
        excerpt=d.excerpt,
        link=d.link,
    )
    ev.derived_from.extend(d.derived_from)
    ev.container.CopyFrom(d.container)
    ev.range.CopyFrom(pb.TimeRange(start_unix_nano=d.start_ns, end_unix_nano=d.end_ns))
    return ev


async def run_test(test: PlannedTest, ctx: NodeContext, *, node_id: str, emit: Emit) -> DiagnosticResult:
    """One planned test through its diagnostic, its reads capped at the declared calls."""
    d = DIAGNOSTICS.get(test.use)
    if d is None:
        raise ValueError(f"no diagnostic {test.use!r} is registered")
    reads = Reads(ctx, name=d.name, limit=d.calls, node_id=node_id, emit=emit)
    out = await d.fn(test, reads)
    _checked(test.use, out, ctx.scope)
    evidence_ids = list(out.evidence_ids)
    if out.derived is not None:
        record, created = ctx.scope.record_derived(_derived_evidence(test.use, out.derived))
        if created:
            emit(pb.EvidenceAdded(evidence=record))
        evidence_ids = [record.evidence_id]
    return DiagnosticResult(
        use=test.use, status=out.status, evidence_ids=evidence_ids, blind_spot=out.blind_spot, calls=reads.calls
    )


@REGISTRIES.node("analysts.dispatch")
async def dispatch(state: InvestigationState) -> None:
    """`analysts`: nothing to compute; the compiler's send fans out over `planned_tests`."""
    log.debug("analysts %d tests", len(state.planned_tests))


@REGISTRIES.node("analysts.run")
async def run(item: Any) -> dict[str, list[DiagnosticResult]]:
    """`analyst`: one planned test. `item` is typed Any on purpose: a Pydantic annotation would make LangGraph add the
    model's fields as graph channels (D-276)."""
    from langgraph.config import get_config, get_stream_writer  # LangGraph is imported only by what runs a graph

    test = item if isinstance(item, PlannedTest) else PlannedTest.model_validate(item)
    ctx = node_context()
    node_id = str(get_config()["metadata"]["langgraph_node"])
    result = await run_test(test, ctx, node_id=node_id, emit=get_stream_writer())
    if result.status == "blind":
        log.info(
            "test %s %s: %s (%s), %d calls",
            ctx.scope.conversation_id,
            test.use,
            result.status,
            result.blind_spot,
            result.calls,
        )
    else:
        log.info("test %s %s: %s, %d calls", ctx.scope.conversation_id, test.use, result.status, result.calls)
    return {"test_results": [result]}
