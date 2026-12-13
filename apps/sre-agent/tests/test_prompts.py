"""Prompts render in Jinja2's immutable sandbox with StrictUndefined (spec L2-M3-S01 T23-T24; AC6; D23)."""

from collections.abc import Callable
from pathlib import Path

import pytest
from jinja2.exceptions import SecurityError, UndefinedError

from sre_agent.config import load_config
from sre_agent.config.prompts import PromptRenderError, Prompts
from sre_agent.registry import Registries


@pytest.mark.parametrize("case", ["undefined", "immutable"])
def test_prompt_sandbox(case: str, config_dir: Path, stub_registries: Callable[..., Registries]) -> None:
    if case == "undefined":
        prompts = load_config(config_dir, stub_registries([])).prompts
        assert prompts.render("differential.j2", question="why?").endswith("why?\n")
        with pytest.raises(PromptRenderError) as caught:
            prompts.render("differential.j2")
        assert isinstance(caught.value.__cause__, UndefinedError)
    else:  # the plain SandboxedEnvironment would let a template mutate its context
        prompts = Prompts.from_sources({"m.j2": "{{ ctx.update({'k': 1}) }}"})
        ctx: dict[str, int] = {}
        with pytest.raises(PromptRenderError) as caught:
            prompts.render("m.j2", ctx=ctx)
        assert isinstance(caught.value.__cause__, SecurityError)
        assert ctx == {}
