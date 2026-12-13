"""The turn router's outcomes, derived from the wire's `Route` enum (spec L2-M3-S01 D14; L2-M3-P02 H4).

The YAML cannot rename or add a route without a proto change: a router registered with `turn=True` must declare
exactly these outcomes (registry.py), and the `outcomes` check makes the YAML's outcomes equal the router's.
"""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

from observability.sre.v1 import investigator_pb2

ROUTE_OUTCOMES: Final[Mapping[str, investigator_pb2.Route.ValueType]] = MappingProxyType(
    {
        name.removeprefix("ROUTE_").lower(): value
        for name, value in investigator_pb2.Route.items()
        if value != investigator_pb2.ROUTE_UNSPECIFIED
    }
)


def route_for(outcome: str) -> investigator_pb2.Route.ValueType:
    """The wire `Route` for a turn-router outcome (for `RouteChosen`); KeyError on an unknown outcome."""
    return ROUTE_OUTCOMES[outcome]
