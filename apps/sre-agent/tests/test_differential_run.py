"""The differential end to end (spec L2-M3-S06 T1, T15, T16; AC1-AC7; invariants 5, 11).

The fixture graph's investigation body runs S05's and S06's real nodes over the committed catalog, a gateway over the
fake MCP (S05's scenario plus S06's overlay) and the fake model. Expected weights are read from the loaded YAML, never
written as literals (D27), so tuning the catalog does not edit these tests.
"""

import logging
import math
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from differentialkit import QUESTION, Investigation
from llmfake import call

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.config.models import Hypothesis
from sre_agent.investigation.beliefs import by_confidence
from sre_agent.investigation.state import Contribution, HypothesisEntry
from sre_agent.llm import ModelError
from sre_agent.registry import Registries

pytestmark = pytest.mark.anyio
STATUS = {"live": pb.HYPOTHESIS_STATUS_LIVE, "untestable": pb.HYPOTHESIS_STATUS_UNTESTABLE}


def weight(h: Hypothesis, line: str) -> float:
    """The catalog's weight for a found line: its YAML strength, moderate when unlisted (D6)."""
    return float(getattr(h.weights, h.strengths.get(line, "moderate")))


def of(events: list[Any], kind: type[Any]) -> list[Any]:
    return [e for e in events if isinstance(e, kind)]


async def test_memory_to_limit_ranks_oom_kill_first(tmp_path: Path, stub_registries: Callable[..., Registries]) -> None:
    """T1, the *Done when* (AC1; AC3, AC5, AC6): the computed order wins over the model's, every contribution cites a
    ledger id, and the hypothesis whose only test hits a known blind spot is untestable, not refuted."""
    ranked = ["memory-leak", "oom-kill", "cpu-throttling"]
    r = await Investigation(tmp_path, stub_registries, [call("differential", {"ranked": ranked, "added": []})]).go()
    final, events, ledger = r.trace.final, r.trace.events, r.scope.ledger
    hypotheses: list[HypothesisEntry] = final["hypotheses"]
    contributions: list[Contribution] = final["contributions"]

    assert final["playbook"] == "memory-spike"
    assert [h.id for h in hypotheses] == [*ranked, "traffic-burst", "noisy-neighbour"]  # model order, then the seed
    leader = by_confidence(hypotheses)[0]
    assert (leader.id, leader.status) == ("oom-kill", "live")

    oom = r.loaded.hypotheses["oom-kill"]
    first: dict[str, str] = {}  # the first record of each signal or tool
    for i, e in ledger.items():
        first.setdefault(e.signal or e.tool, i)
    expected = {
        ("memory.near_limit", first["memory.near_limit"], weight(oom, "memory.near_limit"), "supports"),
        ("memory.rise", first["memory.rise"], weight(oom, "memory.rise"), "supports"),
        ("lifecycle.killed", first["get_container"], -oom.weights.weak, "refutes"),
        ("logs.oom_messages", first["search_container_logs"], -oom.weights.weak, "refutes"),
    }
    mine = [c for c in contributions if c.hypothesis_id == "oom-kill"]
    assert {(c.line, c.evidence_id, c.weight, c.stance) for c in mine} == expected and len(mine) == 4
    emitted = of(events, pb.BeliefContribution)
    stance = {pb.STANCE_SUPPORTS: "supports", pb.STANCE_REFUTES: "refutes"}
    assert sorted((e.evidence_id, e.weight, stance[e.stance]) for e in emitted if e.hypothesis_id == "oom-kill") == (
        sorted((c.evidence_id, c.weight, c.stance) for c in mine)
    )
    assert len(emitted) == len(contributions) and all(e.evidence_id in ledger for e in emitted)

    last = {e.hypothesis_id: e for e in of(events, pb.HypothesisChanged)}
    for h in hypotheses:
        total = math.fsum(c.weight for c in contributions if c.hypothesis_id == h.id)
        assert last[h.id].log_odds == pytest.approx(total) == h.log_odds, h.id
        assert last[h.id].confidence == pytest.approx(1 / (1 + math.exp(-total))), h.id
        assert last[h.id].status == STATUS[h.status], h.id

    throttling = next(h for h in hypotheses if h.id == "cpu-throttling")
    (blind,) = [t for t in final["test_results"] if t.use == "metrics.cpu_throttling"]
    assert (blind.status, blind.calls) == ("blind", 0)
    assert blind.blind_spot in r.loaded.hypotheses["cpu-throttling"].blind_spots
    assert throttling.status == "untestable"
    assert not [c for c in contributions if c.line == "metrics.cpu_throttling"]
    leak = next(h for h in hypotheses if h.id == "memory-leak")
    assert leak.log_odds < leader.log_odds

    posts = r.llm.posts()
    assert len(posts) == 1 and posts[0].json is not None
    assert posts[0].json["model"] == r.loaded.agent.providers.openai_api_key.models["reasoner"]
    turn = r.scope.budget.tick().turn
    assert (turn.tool_calls.used, turn.model_calls.used, r.mcp.calls()) == (13, 1, 13)  # 9 recon + 2 + 1 + 1


async def test_model_error_is_not_swallowed(tmp_path: Path, stub_registries: Callable[..., Registries]) -> None:
    """T15 (AC3): two invalid results raise ModelError out of the run; nothing is announced and no analyst ran."""
    bad = call("differential", {"ranked": "oom-kill"})
    r = Investigation(tmp_path, stub_registries, [bad, bad])
    with pytest.raises(ModelError) as raised:
        await r.go()

    assert raised.value.reason == "invalid_result"
    assert not of(r.trace.events, pb.HypothesisChanged)
    assert r.scope.budget.tick().turn.tool_calls.used == r.mcp.calls() == 9


async def test_loop_reenters_without_repeating(
    tmp_path: Path, stub_registries: Callable[..., Registries], caplog: pytest.LogCaptureFixture
) -> None:
    """T16 (AC2, AC3, AC4, AC6, AC7): the playbook's baselines drive the recon; a looped pass plans nothing new, skips
    to beliefs and emits nothing; S06's logs carry ids and counts only."""
    caplog.set_level(logging.DEBUG)

    def one_baseline(config: Path) -> None:
        book = config / "playbooks" / "memory-spike.yaml"
        text = book.read_text(encoding="utf-8")
        assert text.count("baselines: [24h, 7d]") == 1
        book.write_text(text.replace("baselines: [24h, 7d]", "baselines: [24h]"), encoding="utf-8")

    added = {"id": "cache-thrash", "title": "Cache thrash CANARY-T-7", "predicts": ["memory.rise"], "refuted_by": []}
    r = await Investigation(
        tmp_path,
        stub_registries,
        [call("differential", {"ranked": ["oom-kill"], "added": [added]})],
        question=f"{QUESTION} CANARY-Q-7",
        edit=one_baseline,
        stubs={"after_verify": lambda state: "again"},
    ).go()
    final, trace = r.trace.final, r.trace

    assert not [c for c in final["recon_plan"] if c.key.endswith("@7d")] and len(final["recon"]) == 8
    (thrash,) = [h for h in final["hypotheses"] if h.id == "added-cache-thrash"]
    assert thrash.origin == "model"
    (rise,) = [c for c in final["contributions"] if c.hypothesis_id == thrash.id]
    playbook_added = r.loaded.playbooks["memory-spike"].added
    assert playbook_added is not None and (rise.line, rise.weight) == ("memory.rise", playbook_added.weight)

    visits = trace.visits
    assert visits.count("verify") == 2 and visits.count("analyst") == 3  # oom_events, oom_messages, neighbours
    assert visits[visits.index("verify") + 1 :] == ["plan_tests", "beliefs", "verify"]  # skip, then the forced end
    assert final["planned_tests"] == [] and final["loops"]["verify"] == 2

    passes = [(update, at) for node, update, at in trace.steps if node == "beliefs"]
    (first_update, first_at), (second_update, _) = passes
    assert not of(trace.events[first_at:], pb.BeliefContribution) + of(trace.events[first_at:], pb.HypothesisChanged)
    assert final["contributions"] == first_update["contributions"] == second_update["contributions"]

    # The agent's own records (AC7: S06's nodes); third-party DEBUG output is outside the card (Implementation Notes).
    messages = [record.getMessage() for record in caplog.records if record.name == "sre_agent"]
    for prefix in (
        "frame conv-s06:",
        "differential conv-s06:",
        "plan conv-s06:",
        "test conv-s06 ",
        "beliefs conv-s06:",
    ):
        assert any(m.startswith(prefix) for m in messages), prefix
    excerpts = [e.excerpt for e in r.scope.ledger.values() if len(e.excerpt) >= 8]
    for m in messages:
        for content in ("CANARY-Q-7", "CANARY-T-7", "out of memory", "outofmemory", *excerpts):
            assert content not in m, m
