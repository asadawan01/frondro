"""A compiled node calls the model (spec L2-M3-S03 T2-T5; AC1 legs 1-2, AC3; L2-M3-S04 T18: the plan's pause).

The fixture graph runs route -> answer (model: writer) -> check -> END. Both answer and check use `stub.noop`, here
the model node: it calls the model only when the compiler gave it a role (D11), with the client, the meter and
LangGraph's stream writer bound by closure, and keeps what it received: a result or the caught ModelError.
"""

from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, Literal

import pytest
from authfake import FakeAuth, credential_file
from langchain_core.runnables import RunnableConfig
from langgraph.config import get_stream_writer
from llmfake import FakeOpenAI, Sleeps, call, failed, text
from mcpfake import Clock
from pydantic import BaseModel

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config import load_and_compile
from sre_agent.gateway import BudgetMeter, Emit
from sre_agent.llm import (
    InputMessage,
    Instructions,
    LLMClient,
    ModelError,
    ModelRequest,
    PlanSession,
    TextResult,
    load_plan,
    node_model_role,
    paused,
)
from sre_agent.llm.plan.endpoints import LIMIT_CODE
from sre_agent.registry import Registries

pytestmark = pytest.mark.anyio
ASK = ModelRequest(Instructions("Judge the evidence."), (InputMessage("user", "Is it ok?"),))


class Verdict(BaseModel):
    label: Literal["ok", "bad"]
    score: int


type Call = Callable[[LLMClient, str, BudgetMeter, Emit], Awaitable[object]]


async def compiled_with_model(
    config_dir: Path, stub_registries: Callable[..., Registries], fake: FakeOpenAI, model_call: Call, **client_kw: Any
) -> tuple[Any, dict[str, Any], list[object], LLMClient]:
    """The fixture graph with the model node, its client ready on FakeOpenAI (`client_kw` picks the provider), the list
    the node fills, and the client."""
    received: list[object] = []
    holder: dict[str, LLMClient] = {}

    async def model_node(state: Any, config: RunnableConfig) -> None:
        try:
            role = node_model_role(config)
        except LookupError:
            return  # check: no model role, no call
        budget = BudgetMeter(loaded.agent.budgets, clock=Clock())
        budget.begin_turn()
        try:
            received.append(await model_call(holder["client"], role, budget, get_stream_writer()))
        except ModelError as exc:
            received.append(exc)

    reg = stub_registries([], turn=lambda state: "answer", noop=model_node)
    loaded, compiled = load_and_compile(config_dir, reg)
    plan = client_kw.get("provider") == "chatgpt_plan"
    providers = loaded.agent.providers
    fake.listed = list((providers.chatgpt_plan if plan else providers.openai_api_key).models.values())
    fake.plan = plan
    holder["client"] = fake.client(loaded.agent, **{"sleep": Sleeps(), "clock": Clock(), **client_kw})
    assert (await holder["client"].check()).ready
    return compiled.graph, {"recursion_limit": compiled.recursion_limit}, received, holder["client"]


async def judge(client: LLMClient, role: str, budget: BudgetMeter, emit: Emit) -> object:
    result = await client.structured(role, ASK, Verdict, name="verdict", description="The verdict.", budget=budget)
    return result.value


@pytest.mark.parametrize("case", ["valid", "retried", "invalid_twice"])
async def test_a_node_receives_a_result_or_a_typed_error(
    case: str, config_dir: Path, stub_registries: Callable[..., Registries]
) -> None:
    """T2-T4 (AC1 leg 1, AC3): the role comes from node metadata; one invalid reply is retried once, two raise."""
    fake = FakeOpenAI()
    graph, config, received, _ = await compiled_with_model(config_dir, stub_registries, fake, judge)
    if case == "valid":
        fake.script(call("verdict", {"label": "ok", "score": 2}))
    elif case == "retried":
        fake.script(text("not a call"), call("verdict", {"label": "ok", "score": 2}))
    else:
        fake.script(*[call("verdict", {"label": "maybe", "score": "x"})] * 2)

    await graph.ainvoke({}, config)

    posts = [r.json for r in fake.posts()]
    assert all(p is not None and p["model"] == "m-2" and p["tools"][0]["strict"] is False for p in posts), posts
    if case == "valid":
        assert received == [Verdict(label="ok", score=2)] and len(posts) == 1  # check made no request
        return
    assert len(posts) == 2
    second = posts[1]
    assert second is not None
    note = second["input"][-1]
    assert note["role"] == "developer"
    if case == "retried":
        assert received == [Verdict(label="ok", score=2)] and "(no call)" in note["content"]
        return
    (error,) = received
    assert isinstance(error, ModelError) and error.reason == "invalid_result"
    assert "label: literal_error" in note["content"] and "score: int_parsing" in note["content"]
    assert "maybe" not in note["content"] and '"x"' not in note["content"]


async def test_a_streamed_answer_arrives_as_ordered_deltas(
    config_dir: Path, stub_registries: Callable[..., Registries]
) -> None:
    """T5 (AC1 leg 2, AC3): AnswerDeltas of at least min_chars (but the last), in order, then the BudgetTick."""
    fake = FakeOpenAI()
    results: list[str] = []

    async def answer(client: LLMClient, role: str, budget: BudgetMeter, emit: Emit) -> object:
        result = await client.text(role, ASK, budget=budget, emit=emit, deltas=pb.AnswerDelta)
        results.append(result.text)
        return result

    graph, config, _, _ = await compiled_with_model(config_dir, stub_registries, fake, answer)
    chunks = [f"{i:02d}abc" for i in range(20)]
    fake.script(text(*chunks, usage=(10, 30)))

    streamed = [chunk async for chunk in graph.astream({}, config, stream_mode="custom")]

    assert [type(m).__name__ for m in streamed] == ["AnswerDelta", "AnswerDelta", "AnswerDelta", "BudgetTick"]
    deltas = [m.text for m in streamed[:3]]
    assert [len(d) for d in deltas] == [35, 35, 30]
    assert "".join(deltas) == "".join(chunks) == results[0]
    assert streamed[3].turn.tokens.used == 40


async def test_a_plan_limit_pauses_the_running_turn(
    config_dir: Path,
    stub_registries: Callable[..., Registries],
    mutate: Callable[[Path, str, str, str], None],
    tmp_path: Path,
) -> None:
    """T18 (S04 AC1 pause, AC6): the plan's limit after shown deltas stops the node's call with a pausing ModelError,
    one request, no retry and no API key; the provider holds PAUSED and refuses the next turn's call unsent until
    clear_pause()."""
    mutate(config_dir, "agent.yaml", "min_chars: 32", "min_chars: 1")
    auth = FakeAuth()
    credential_file(tmp_path / "chatgpt-credentials.json", auth)
    session = load_plan(tmp_path / "chatgpt-credentials.json", http=auth.client())
    assert isinstance(session, PlanSession)
    fake, sleeps = FakeOpenAI(), Sleeps()

    async def answer(client: LLMClient, role: str, budget: BudgetMeter, emit: Emit) -> object:
        return await client.text(role, ASK, budget=budget, emit=emit, deltas=pb.AnswerDelta)

    graph, config, received, client = await compiled_with_model(
        config_dir, stub_registries, fake, answer, provider="chatgpt_plan", credentials=session, sleep=sleeps
    )
    fake.script(failed("Hel", "lo", code=LIMIT_CODE))
    streamed = [chunk async for chunk in graph.astream({}, config, stream_mode="custom")]

    assert [(type(m).__name__, getattr(m, "text", "")) for m in streamed] == [
        ("AnswerDelta", "Hel"),
        ("AnswerDelta", "lo"),
        ("BudgetTick", ""),
    ]
    (exc,) = received
    assert isinstance(exc, ModelError)
    assert (exc.reason, exc.pauses, exc.after_output, exc.retryable) == ("plan_limit", True, True, False)
    assert len(fake.posts()) == 1 and sleeps == []
    assert {r.headers["authorization"] for r in fake.requests} == {f"Bearer {auth.issued[-1][0]}"}
    assert paused(exc) == pb.Paused(
        reason=pb.PAUSE_REASON_PLAN, detail=f"plan_limit: {LIMIT_CODE}", resume_after_unix_nano=0
    )
    assert client.status().state == pb.PROVIDER_STATE_PAUSED

    received.clear()
    await graph.ainvoke({}, config)
    (held,) = received
    assert isinstance(held, ModelError) and held.reason == "plan_limit" and len(fake.posts()) == 1

    received.clear()
    assert client.clear_pause() is True
    fake.script(text("ok"))
    await graph.ainvoke({}, config)
    (result,) = received
    assert isinstance(result, TextResult) and result.text == "ok"
    assert client.status().state == pb.PROVIDER_STATE_READY
