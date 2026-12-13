"""Change points (spec L2-M3-S05 §6.7, D22): ruptures' Pelt with the `rbf` cost, an effect filter, transitions,
merging and baseline recurrence.

`rbf` is scale-free and finds one breakpoint per real shift and none on flat noise; it puts a ramp's change at its
midpoint, so each kept breakpoint is localized as a transition [onset, settled] and adjacent same-direction changes are
merged into one episode. `ruptures` is imported inside `detect_changes` (D25: ~0.9 s and 534 SciPy modules).
"""

import math
from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Final

import numpy as np

MIN_POINTS: Final = 12
PEN_BETA: Final = 3.0  # pen = PEN_BETA * ln(n)
MIN_SIZE: Final = 3
JUMP: Final = 1
BAND_REL: Final = 0.05
MAX_CHANGES: Final = 3  # per series
BURST_RATIO: Final = 3.0  # an error burst: level_B >= BURST_RATIO * max(level_A, BURST_FLOOR)
BURST_FLOOR: Final = 0.5  # per minute
_MAD_TO_SIGMA: Final = 0.6745 * math.sqrt(2)


@dataclass(frozen=True)
class Series:
    times_ns: Sequence[int]  # each point's window end
    step_ns: int
    values: Sequence[float]  # NaN for null


@dataclass(frozen=True)
class ChangeSpec:
    rel_min: float
    abs_min: float  # also the flat-series floor
    burst: bool = False  # the error rule: upward only, by an absolute and a relative margin


MEMORY: Final = ChangeSpec(rel_min=0.10, abs_min=16 * 1024 * 1024)
CPU: Final = ChangeSpec(rel_min=0.50, abs_min=5.0)
ERRORS: Final = ChangeSpec(rel_min=0.0, abs_min=1.0, burst=True)


@dataclass(frozen=True)
class Change:
    direction: int  # +1 a rise, -1 a fall
    level_a: float
    level_b: float
    i0: int  # onset and settled, indices into the series' non-null points
    i1: int
    start_ns: int  # t_{i0} - step
    end_ns: int  # t_{i1}

    @property
    def delta(self) -> float:
        return self.level_b - self.level_a


def _kept(level_a: float, level_b: float, spec: ChangeSpec) -> bool:
    delta = level_b - level_a
    if spec.burst:
        return delta >= spec.abs_min and level_b >= BURST_RATIO * max(level_a, BURST_FLOOR)
    return abs(delta) >= max(spec.rel_min * abs(level_a), spec.abs_min)


def detect_changes(series: Series, spec: ChangeSpec) -> list[Change] | None:
    """The kept changes in time order (at most MAX_CHANGES); [] for none; None when the series is not usable."""
    values = np.asarray(series.values, dtype=float)
    keep = np.flatnonzero(~np.isnan(values))
    if keep.size < MIN_POINTS:
        return None
    v = values[keep]
    t = [int(series.times_ns[int(i)]) for i in keep]
    if float(v.max() - v.min()) < spec.abs_min:
        return []

    import ruptures as rpt  # lazily: D25

    n = int(v.size)
    algo = rpt.Pelt(model="rbf", min_size=MIN_SIZE, jump=JUMP).fit(v.reshape(-1, 1))  # a new Pelt per series
    breakpoints = [int(b) for b in algo.predict(pen=PEN_BETA * math.log(n))][:-1]
    bounds = [0, *breakpoints, n]
    diffs = np.diff(v)
    sigma = float(np.median(np.abs(diffs - np.median(diffs)))) / _MAD_TO_SIGMA

    changes: list[Change] = []
    for j, k in enumerate(breakpoints):
        a, b = bounds[j], bounds[j + 2]
        level_a, level_b = float(np.median(v[a:k])), float(np.median(v[k:b]))
        if not _kept(level_a, level_b, spec):
            continue
        tau = max(3 * sigma, BAND_REL * abs(level_b - level_a))
        settled_a = [i for i in range(a, k) if abs(float(v[i]) - level_a) <= tau]
        settled_b = [i for i in range(k, b) if abs(float(v[i]) - level_b) <= tau]
        i0 = settled_a[-1] + 1 if settled_a else a
        i1 = settled_b[0] if settled_b else b - 1
        change = Change(1 if level_b > level_a else -1, level_a, level_b, i0, i1, t[i0] - series.step_ns, t[i1])
        prev = changes[-1] if changes else None
        if prev is not None and prev.direction == change.direction and prev.i1 >= change.i0 - 1:
            changes[-1] = replace(prev, level_b=change.level_b, i1=change.i1, end_ns=change.end_ns)
        else:
            changes.append(change)
    largest = sorted(changes, key=lambda c: abs(c.delta), reverse=True)[:MAX_CHANGES]
    return sorted(largest, key=lambda c: c.start_ns)


def recurs(
    change: Change, w_start: int, baseline_changes: Sequence[Change], b_start: int, step_ns: int, w_len: int
) -> bool:
    """True when a baseline change has the same direction at about the same offset into its window."""
    offset = change.start_ns - w_start
    tolerance = max(2 * step_ns, w_len // 20)
    return any(
        c.direction == change.direction and abs((c.start_ns - b_start) - offset) <= tolerance for c in baseline_changes
    )
