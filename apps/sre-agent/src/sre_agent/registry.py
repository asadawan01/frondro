"""Registries of decorated Python functions (spec L2-M3-S01 §6.4, D20, D27; L2_SCOPE.md §3.8).

Every `uses`, `router`, `state`, signal and diagnostic-test name in the YAML resolves here, as a dictionary key: never
an import path, `eval` or `getattr` on a module. A duplicate or malformed name raises at registration, so a card that
registers a real function without deleting its placeholder fails at import. The test decorator is `diagnostic`,
never `test`, because pytest collects any `test*` name a test module imports (D27).
"""

import importlib
import inspect
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any, Final, TypeVar

from sre_agent.config.models import Capability
from sre_agent.graph.state import GraphState
from sre_agent.graph.turn import ROUTE_OUTCOMES

NodeFn = Callable[..., Any]  # a LangGraph node: (state[, config, ...]) -> dict | None, sync or async
RouterFn = Callable[[Any], str]  # sync only: reads state, returns an outcome

NAME_PATTERN: Final = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z0-9_]+)*$")
IDENT_PATTERN: Final = re.compile(r"^[a-z][a-z0-9_]*$")

# The modules whose import registers the production functions; each S card adds its own (D27).
_REGISTERING_MODULES: Final = (
    "sre_agent.placeholders",
    "sre_agent.investigation.state",
    "sre_agent.investigation.recon",
    "sre_agent.investigation.signals",
    "sre_agent.investigation.frame",
    "sre_agent.investigation.differential",
    "sre_agent.investigation.planning",
    "sre_agent.investigation.analysts",
    "sre_agent.investigation.beliefs",
    "sre_agent.claims",
    "sre_agent.investigation.skeptic",
    "sre_agent.investigation.standing",
    "sre_agent.investigation.casefile",
    "sre_agent.conversation.state",
    "sre_agent.conversation.router",
    "sre_agent.conversation.answer",
    "sre_agent.conversation.lookup",
)


@dataclass(frozen=True)
class NodeEntry:
    name: str
    fn: NodeFn
    needs: frozenset[Capability]


@dataclass(frozen=True)
class RouterEntry:
    name: str
    fn: RouterFn
    outcomes: frozenset[str]
    turn: bool


@dataclass(frozen=True)
class FunctionEntry:
    """A signal or a diagnostic test: a signal's fn is a `SignalFn` (`sre_agent.investigation.signals`, spec
    L2-M3-S05 §6.11); a diagnostic's is a `DiagnosticFn` (`sre_agent.investigation.diagnostics`, spec L2-M3-S06
    §6.11), whose declared call count lives in `diagnostics.DIAGNOSTICS`."""

    name: str
    fn: Callable[..., Any]


F = TypeVar("F", bound=Callable[..., Any])
S = TypeVar("S", bound=type[GraphState])


class Registry[E]:
    def __init__(self, kind: str) -> None:
        self.kind = kind
        self._entries: dict[str, E] = {}

    def add(self, name: str, entry: E) -> None:
        if not NAME_PATTERN.fullmatch(name):
            raise ValueError(f"{self.kind} name {name!r} does not match {NAME_PATTERN.pattern}")
        if name in self._entries:
            raise ValueError(f"{self.kind} {name!r} is already registered")
        self._entries[name] = entry

    def get(self, name: str) -> E | None:
        return self._entries.get(name)

    def names(self) -> frozenset[str]:
        return frozenset(self._entries)


class Registries:
    """The five registries. Tests build their own instance with stubs; REGISTRIES is the production set."""

    def __init__(self) -> None:
        self.nodes: Registry[NodeEntry] = Registry("node")
        self.routers: Registry[RouterEntry] = Registry("router")
        self.signals: Registry[FunctionEntry] = Registry("signal")
        self.tests: Registry[FunctionEntry] = Registry("diagnostic test")
        self.states: Registry[type[GraphState]] = Registry("state model")

    def node(self, name: str, *, needs: Iterable[Capability] = ()) -> Callable[[F], F]:
        """Register a node function under `name`; `needs` are what it calls on its model (D8)."""
        frozen_needs = frozenset(needs)

        def register(fn: F) -> F:
            self.nodes.add(name, NodeEntry(name, fn, frozen_needs))
            return fn

        return register

    def router(self, name: str, *, outcomes: Iterable[str], turn: bool = False) -> Callable[[F], F]:
        """Register a sync router; a turn router (turn=True) declares exactly the Route outcomes (D14)."""
        frozen_outcomes = frozenset(outcomes)
        for outcome in sorted(frozen_outcomes):
            if not IDENT_PATTERN.fullmatch(outcome):
                raise ValueError(f"router {name!r} outcome {outcome!r} does not match {IDENT_PATTERN.pattern}")
        if turn and frozen_outcomes != set(ROUTE_OUTCOMES):
            raise ValueError(
                f"turn router {name!r} must declare exactly the Route outcomes {sorted(ROUTE_OUTCOMES)}, "
                f"not {sorted(frozen_outcomes)}"
            )

        def register(fn: F) -> F:
            if inspect.iscoroutinefunction(fn):
                raise TypeError(f"router {name!r} must be a plain function, not a coroutine function")
            self.routers.add(name, RouterEntry(name, fn, frozen_outcomes, turn))
            return fn

        return register

    def signal(self, name: str) -> Callable[[F], F]:
        def register(fn: F) -> F:
            self.signals.add(name, FunctionEntry(name, fn))
            return fn

        return register

    def diagnostic(self, name: str) -> Callable[[F], F]:
        def register(fn: F) -> F:
            self.tests.add(name, FunctionEntry(name, fn))
            return fn

        return register

    def state(self, name: str) -> Callable[[S], S]:
        def register(cls: S) -> S:
            if not (isinstance(cls, type) and issubclass(cls, GraphState)):
                raise TypeError(f"state model {name!r} must subclass GraphState")
            self.states.add(name, cls)
            return cls

        return register


REGISTRIES: Final = Registries()


def production_registries() -> Registries:
    """The production registries, after importing every registering module (S01: the placeholders; S05: the
    investigation's state, recon and signals; S06: frame, differential, planning, analysts with the diagnostics,
    and beliefs; S07: the claim verifier, the skeptic, the standing with its router, and the case file; S09: the
    conversation's state, the turn router with route.turn, the answer and brief nodes, and the lookup)."""
    for module in _REGISTERING_MODULES:
        importlib.import_module(module)
    return REGISTRIES
