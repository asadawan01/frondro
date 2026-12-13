"""`sre-agent llm check [--smoke]` (spec L2-M3-S03 §6.8; D7, D13; L2-M3-S04 §6.11): readiness, then, when asked, the
one paid smoke call (`manual` M1; with the ChatGPT plan, part of its deferred live check). Prints ids and counts only,
never the model's text, the key or a token.
"""

import time
from collections.abc import Callable
from typing import Literal

from google.protobuf.message import Message
from pydantic import BaseModel

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import AgentConfig
from sre_agent.gateway.budget import BudgetMeter
from sre_agent.llm.client import LLMClient, Usage, build_llm
from sre_agent.llm.errors import ModelError
from sre_agent.llm.key import ApiKey, KeyProblem
from sre_agent.llm.plan.session import PlanSession
from sre_agent.llm.provider import PlanProblem, ProviderName
from sre_agent.llm.request import InputMessage, Instructions, ModelRequest

SmokeKind = Literal["structured", "text"]
PREFIX = "sre-agent llm check"


class SmokeAck(BaseModel):
    word: Literal["ready"]


async def run_check(
    agent: AgentConfig,
    provider: ProviderName,
    credentials: ApiKey | PlanSession | KeyProblem | PlanProblem,
    *,
    smoke: bool,
    kind: SmokeKind,
    role: str,
    out: Callable[[str], None],
    clock: Callable[[], float] = time.monotonic,
) -> int:
    """0 when ready (and the smoke call, if asked, succeeded); 1 otherwise; 2 for an unknown --role."""
    client = build_llm(agent, provider, credentials)
    try:
        readiness = await client.check()
        if not readiness.ready:
            roles = f" ({', '.join(readiness.missing)})" if readiness.missing else ""
            out(f"{PREFIX}: not ready: {readiness.reason}{roles}")
            return 1
        source: str = "none"
        if isinstance(credentials, ApiKey):
            source = credentials.source
        elif isinstance(credentials, PlanSession):
            source = "sign-in"
        out(
            f"{PREFIX}: ready ({provider}, key from {source}, {len(readiness.models)} roles, "
            f"{readiness.listed} model ids listed)"
        )
        if not smoke:
            return 0
        if role not in readiness.models:
            out(f"{PREFIX}: --role {role} is not a configured role ({', '.join(sorted(readiness.models))})")
            return 2
        return await _smoke(client, agent, kind, role, out, clock)
    finally:
        await client.aclose()


async def _smoke(
    client: LLMClient,
    agent: AgentConfig,
    kind: SmokeKind,
    role: str,
    out: Callable[[str], None],
    clock: Callable[[], float],
) -> int:
    budget = BudgetMeter(agent.budgets)
    budget.begin_turn()
    emitted: list[Message] = []
    started = clock()
    usage: Usage
    extra = ""
    try:
        if kind == "structured":
            request = ModelRequest(
                Instructions("Call smoke_ack with word set to ready."), (InputMessage("user", "Smoke check."),)
            )
            ack = await client.structured(
                role,
                request,
                SmokeAck,
                name="smoke_ack",
                description="Acknowledge the smoke check.",
                budget=budget,
                emit=emitted.append,
            )
            usage = ack.usage
        else:
            request = ModelRequest(
                Instructions("Reply with the single word: ready."), (InputMessage("user", "Smoke check."),)
            )
            reply = await client.text(role, request, budget=budget, emit=emitted.append, deltas=pb.AnswerDelta)
            usage = reply.usage
            shown = sum(1 for message in emitted if isinstance(message, pb.AnswerDelta))
            extra = f", {shown} deltas, {len(reply.text)} chars"
    except ModelError as exc:
        status = f" (HTTP {exc.status})" if exc.status else ""
        out(f"{PREFIX}: smoke {kind} failed: {exc.reason}{status}")
        return 1
    ms = round((clock() - started) * 1000)
    out(
        f"{PREFIX}: smoke {kind} ok: {role} {usage.model_id}, {usage.requests} request(s), {usage.tokens} tokens, "
        f"{ms} ms{extra}"
    )
    return 0
