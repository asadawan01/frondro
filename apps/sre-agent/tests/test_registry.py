"""Registration-time guards (spec L2-M3-S01 T25; AC3; D14, D27): names are unique, and a turn router can only
declare the outcomes derived from the wire's Route enum."""

from typing import Any

import pytest

from sre_agent.registry import Registries


def _noop(state: Any) -> str:
    return "answer"


def test_registry_refuses_duplicates_and_foreign_turn_outcomes() -> None:
    reg = Registries()
    reg.node("stub.a")(_noop)
    with pytest.raises(ValueError, match=r"'stub\.a' is already registered"):
        reg.node("stub.a")(_noop)

    with pytest.raises(ValueError, match="Route outcomes"):
        reg.router("stub.turn", outcomes={"answer", "lookup"}, turn=True)
    reg.router("stub.turn", outcomes={"answer", "lookup", "investigate"}, turn=True)(_noop)
    assert reg.routers.names() == {"stub.turn"}
