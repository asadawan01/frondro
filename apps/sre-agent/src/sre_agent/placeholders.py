"""Production placeholders for graph.yaml names whose function has not landed yet (spec L2-M3-S01 D3, §6.11;
L2-M3-S09 D16).

They exist so that the committed configuration resolves and `config validate` checks it whole. Each raises
NotImplementedError naming its owner card and declares no `needs`. The owner card deletes its rows here when it
registers the real function; the registry refuses a duplicate name, so a forgotten row fails at import.

After L2-M3-S09 no committed name is a placeholder, so both tables are empty. A later card that adds a name to the
YAML before its function lands adds a row here.
"""

from typing import Any, Final

from sre_agent.registry import REGISTRIES

NODES: Final[dict[str, str]] = {}  # name -> owner card

# name -> (owner, outcomes, turn)
ROUTERS: Final[dict[str, tuple[str, frozenset[str], bool]]] = {}


def _placeholder(name: str, owner: str) -> Any:
    def placeholder(state: Any) -> Any:
        raise NotImplementedError(f"{name} is a placeholder until {owner}")

    placeholder.__name__ = placeholder.__qualname__ = name.replace(".", "_")
    return placeholder


for _name, _owner in NODES.items():
    REGISTRIES.node(_name)(_placeholder(_name, _owner))

for _name, (_owner, _outcomes, _turn) in ROUTERS.items():
    REGISTRIES.router(_name, outcomes=_outcomes, turn=_turn)(_placeholder(_name, _owner))
