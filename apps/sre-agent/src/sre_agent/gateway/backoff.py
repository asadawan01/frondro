"""Bounded `busy` backoff with equal jitter (spec L2-M3-S02 D6): retry n sleeps uniform(d/2, d) with
d = min(max_delay_ms, base_delay_ms * 2^(n-1)), so retries keep a floor and never collapse onto the server's own."""

import random

from sre_agent.config.models import BusyBackoff


def bound_ms(n: int, cfg: BusyBackoff) -> int:
    """d for the n-th retry (1-based)."""
    return min(cfg.max_delay_ms, cfg.base_delay_ms * (1 << (n - 1)))


def delay_s(n: int, cfg: BusyBackoff, rng: random.Random) -> float:
    d = bound_ms(n, cfg)
    return rng.uniform(d / 2, d) / 1000
