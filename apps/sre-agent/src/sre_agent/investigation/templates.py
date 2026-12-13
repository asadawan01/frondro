"""New log templates against the baseline, mined with Drain3 (spec L2-M3-S05 §6.8, D14).

The miner is built per call from a configuration made here, with no persistence handler and no `load()`, so no file
is read and no state is written. Baseline lines are fed first, then the incident's, and clusters are compared by id,
never by template text (a singleton's template is its raw masked line). `drain3` is imported inside `_miner` (D25),
and its logger is held at WARNING, so no record carries a line or a template (design §6.9).
"""

import logging
from collections import Counter
from dataclasses import dataclass
from typing import Any, Final

from sre_agent.investigation.state import LinesExtract

MAX_NEW_TEMPLATES: Final = 5
MAX_CLUSTERS: Final = 1024  # more than the 2 x 300 lines a run feeds, so LRU eviction never happens
MAX_TEMPLATE_CHARS: Final = 512

# Drain3's examples/drain3.ini masks, in order, without the two SEQ patterns (they backtrack on long hex runs).
_B, _E = r"((?<=[^A-Za-z0-9])|^)", r"((?=[^A-Za-z0-9])|$)"
MASKS: Final = (
    (_B + r"(([0-9a-f]{2,}:){3,}([0-9a-f]{2,}))" + _E, "ID"),
    (_B + r"(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})" + _E, "IP"),
    (_B + r"(0x[a-f0-9A-F]+)" + _E, "HEX"),
    (_B + r"([\-\+]?\d+)" + _E, "NUM"),
)

logging.getLogger("drain3").setLevel(logging.WARNING)


@dataclass(frozen=True)
class NewTemplate:
    template: str
    count: int  # incident lines in the cluster
    first_ns: int  # the cluster's first incident line
    first: str  # that line's timestamp string, as the reply gave it
    cluster_id: int


def _miner() -> Any:
    from drain3 import TemplateMiner
    from drain3.masking import MaskingInstruction
    from drain3.template_miner_config import TemplateMinerConfig

    config = TemplateMinerConfig()
    config.drain_sim_th = 0.4
    config.drain_depth = 4
    config.drain_max_children = 100
    config.drain_max_clusters = MAX_CLUSTERS
    config.drain_extra_delimiters = []
    config.parametrize_numeric_tokens = True
    config.masking_instructions = [MaskingInstruction(pattern, mask) for pattern, mask in MASKS]
    return TemplateMiner(persistence_handler=None, config=config)


def compare_templates(incident: LinesExtract, baseline: LinesExtract) -> list[NewTemplate]:
    """Clusters with incident lines and no baseline line, earliest first, at most MAX_NEW_TEMPLATES."""
    miner = _miner()
    in_baseline: Counter[int] = Counter()
    in_incident: Counter[int] = Counter()
    first: dict[int, tuple[int, str]] = {}
    for text in baseline.texts:
        in_baseline[int(miner.add_log_message(text)["cluster_id"])] += 1
    for t_ns, stamp, text in zip(incident.times_ns, incident.times, incident.texts, strict=True):
        cluster_id = int(miner.add_log_message(text)["cluster_id"])
        in_incident[cluster_id] += 1
        first.setdefault(cluster_id, (t_ns, stamp))
    new = sorted((cid for cid in in_incident if in_baseline[cid] == 0), key=lambda cid: first[cid][0])
    templates = {int(c.cluster_id): str(c.get_template()) for c in miner.drain.clusters}
    return [
        NewTemplate(templates[cid][:MAX_TEMPLATE_CHARS], in_incident[cid], first[cid][0], first[cid][1], cid)
        for cid in new[:MAX_NEW_TEMPLATES]
    ]
