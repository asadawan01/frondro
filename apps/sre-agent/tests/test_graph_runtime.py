"""The compiled graph enforces its own bounds (spec L2-M3-S01 T21-T22; AC5; invariant 5, D17).

The fixture's investigation loops verify -> think -> verify through `again`, bounded by max_loops 2 with
on_max_loops give_up; its gather node sends one fetch per item of `items` ([1, 2]).
"""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from sre_agent.config import load_and_compile
from sre_agent.graph.compiler import UndeclaredOutcomeError
from sre_agent.registry import Registries


@pytest.mark.parametrize("case", ["max_loops", "undeclared_outcome"])
def test_compiled_bounds(case: str, config_dir: Path, stub_registries: Callable[..., Registries]) -> None:
    calls: list[str] = []
    verdict = "again" if case == "max_loops" else "maybe"
    reg = stub_registries(calls, after_verify=lambda state: verdict)
    _, compiled = load_and_compile(config_dir, reg)
    run_config: Any = {"recursion_limit": compiled.recursion_limit}

    if case == "undeclared_outcome":
        with pytest.raises(UndeclaredOutcomeError, match=r"'verify'.*'maybe'"):
            compiled.graph.invoke({}, run_config)
        return

    final = compiled.graph.invoke({}, run_config)
    assert calls.count("verify") == 3, calls  # max_loops + 1 runs, then on_max_loops
    assert calls.count("think") == 3, calls
    assert calls.count("fetch") == 2, calls  # one task per sent item
    assert calls.count("report") == 1 and calls[-1] == "check", calls
    assert final["loops"] == {"verify": 3}
