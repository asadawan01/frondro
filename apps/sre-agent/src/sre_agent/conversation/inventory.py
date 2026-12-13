"""Free-scope inventory and "looked at" (spec L2-M3-S09 §6.9; D10, D21, D29), all pure.

`list_containers` replies feed the containers the conversation has seen; the router offers the newest of them to the
model by key (`k1`, `k2`, …) inside a data block, never by name in instructions. "Looked at" is a Python-rendered,
cited segment that a free-scope turn appends to its answer: the containers it read container data from, plus those its
`list_containers` replies listed. It is verified like any other segment (D10). Names come from inventory data, with
the container id's 12-character prefix and the host id as fallbacks.
"""

from collections.abc import Sequence
from typing import Final

from sre_agent.conversation.history import mark
from sre_agent.conversation.state import Seen
from sre_agent.gateway.values import JsonValue
from sre_agent.llm.request import DataBlock

MAX_SEEN: Final = 200
MAX_OFFERED: Final = 40
MAX_LOOKED_AT: Final = 12


def _objs(value: JsonValue) -> list[dict[str, JsonValue]]:
    return [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []


def _str(value: JsonValue) -> str:
    return value if isinstance(value, str) else ""


def _hosts(data: JsonValue) -> list[dict[str, JsonValue]]:
    return _objs(data.get("hosts")) if isinstance(data, dict) else []


def seen_from(data: JsonValue) -> list[Seen]:
    """Each listed container of each host (`containers: null` for a host that did not answer; `removed` ignored)."""
    out: list[Seen] = []
    for host in _hosts(data):
        host_id, host_name = _str(host.get("hostId")), _str(host.get("name"))
        if not host_id:
            continue
        for c in _objs(host.get("containers")):
            cid = _str(c.get("containerId"))
            if cid:
                out.append(
                    Seen(
                        host_id=host_id,
                        host_name=host_name,
                        container_id=cid,
                        name=_str(c.get("name")),
                        state=_str(c.get("state")),
                    )
                )
    return out


def hosts_from(data: JsonValue) -> list[tuple[str, str]]:
    """(hostId, name) of each host entry of a `list_hosts` or `list_containers` reply."""
    return [(_str(h.get("hostId")), _str(h.get("name"))) for h in _hosts(data) if _str(h.get("hostId"))]


def merge_seen(seen: Sequence[Seen], new: Sequence[Seen]) -> list[Seen]:
    """A container in `new` replaces its old entry and moves to the end; only the last MAX_SEEN are kept."""
    merged = {s.container_id: s for s in seen}
    for s in new:
        merged.pop(s.container_id, None)
        merged[s.container_id] = s
    return list(merged.values())[-MAX_SEEN:]


def offered_containers(seen: Sequence[Seen]) -> list[tuple[str, Seen]]:
    """The newest MAX_OFFERED seen containers, keyed k1…kn in that order."""
    return [(f"k{i}", s) for i, s in enumerate(seen[-MAX_OFFERED:], 1)]


def containers_block(offered: Sequence[tuple[str, Seen]]) -> DataBlock:
    lines = [
        f"{key}: {s.name or s.container_id[:12]} on {s.host_name or s.host_id} ({s.state or 'unknown'})"
        for key, s in offered
    ]
    return DataBlock("containers", "\n".join(lines))


def looked_at_segment(
    looked: Sequence[tuple[str, str]], hosts: Sequence[tuple[str, str]], seen: Sequence[Seen], ids: Sequence[str]
) -> str | None:
    """`Looked at api on central, worker on central, and 3 more. [e1, e2]` for (host id, container id) pairs; the
    hosts' names when no container was looked at; None for neither."""
    if looked:
        by_id = {s.container_id: s for s in seen}
        names: list[str] = []
        for host_id, cid in looked:
            s = by_id.get(cid)
            name = s.name if s is not None and s.name else cid[:12]
            host = s.host_name if s is not None and s.host_name else host_id
            names.append(f"{name} on {host}")
        more = len(names) - MAX_LOOKED_AT
        text = "Looked at " + ", ".join(names[:MAX_LOOKED_AT]) + (f", and {more} more" if more > 0 else "") + "."
    elif hosts:
        distinct = dict.fromkeys(name or host_id for host_id, name in hosts)
        text = "Looked at hosts " + ", ".join(distinct) + "."
    else:
        return None
    return mark(text, ids[:MAX_LOOKED_AT])
