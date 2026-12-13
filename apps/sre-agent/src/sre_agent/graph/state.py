"""The base of every registered graph state model (spec L2-M3-S01 §6.6, D17).

`loops` holds each bounded route's counter for the current run of its body. It lives in state, not in a closure, so
that a resume from a checkpoint keeps it, and its reducer overwrites per key, so a subgraph handing its final state
back to its parent never adds a counter twice (§7 gotcha 4).
"""

from typing import Annotated

from pydantic import BaseModel, Field


def merge_counts(a: dict[str, int], b: dict[str, int]) -> dict[str, int]:
    """The `loops` reducer: the newer value of each key wins."""
    return {**a, **b}


class GraphState(BaseModel):
    loops: Annotated[dict[str, int], merge_counts] = Field(default_factory=dict)
