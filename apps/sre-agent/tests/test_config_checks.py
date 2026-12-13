"""The loader's staged checks and the config digest (spec L2-M3-S01 T1-T14, T20; AC1 leg 2, AC2-AC4, AC6).

Each row plants one defect in a copy of the valid fixture and expects exactly one error, of its class, at its file,
key and line: that also proves the base fixture is clean and that the stages keep one defect from cascading.
"""

from collections.abc import Callable
from pathlib import Path

import pytest

from sre_agent.config import ConfigInvalid, load_config
from sre_agent.config.prompts import prompt_hash
from sre_agent.registry import Registries

Mutate = Callable[[Path, str, str, str], None]
INV = "subgraphs.investigation."

# (check, file mutated, old, new, file reported, key reported, a text on the reported line)
DEFECTS = [
    ("document", "agent.yaml", "providers:", "providers: [", "agent.yaml", "", "flags: [streaming, function_calling]"),
    (
        "unsafe",
        "hypotheses/oom-kill.yaml",
        "title: The kernel killed the container for memory",
        'title: !!python/object/apply:os.system ["true"]',
        "hypotheses/oom-kill.yaml",
        "metadata.title",
        "!!python",
    ),
    (
        "duplicate_key",
        "graph.yaml",
        "max_loops: 2\n",
        "max_loops: 2\n        max_loops: 2  # again\n",
        "graph.yaml",
        INV + "routes.verify.max_loops",
        "# again",
    ),
    (
        "header",
        "playbooks/memory-spike.yaml",
        "apiVersion: sre.investigator/v1",
        "apiVersion: sre.investigator/v2",
        "playbooks/memory-spike.yaml",
        "apiVersion",
        "investigator/v2",
    ),
    (
        "unknown_key",
        "graph.yaml",
        "ui: {column: frame}",
        "ui: {column: frame, colour: red}",
        "graph.yaml",
        INV + "nodes[0].ui.colour",
        "colour",
    ),
    (
        "schema",
        "graph.yaml",
        "max_loops: 2",
        'max_loops: "2"',
        "graph.yaml",
        INV + "routes.verify.max_loops",
        'max_loops: "2"',
    ),
    (
        "name",
        "graph.yaml",
        "id: frame, uses: stub.record",
        "id: frame, uses: stub.nope",
        "graph.yaml",
        INV + "nodes[0].uses",
        "stub.nope",
    ),
    (
        "edges",
        "graph.yaml",
        "[fetch, think, verify]",
        "[fetch, thinkk, verify]",
        "graph.yaml",
        INV + "edges[1][1]",
        "thinkk",
    ),
    (
        "outcomes",
        "graph.yaml",
        "give_up: report}",
        "give_up: report, maybe: report}",
        "graph.yaml",
        INV + "routes.verify.outcomes.maybe",
        "maybe",
    ),
    (
        "reachability",
        "graph.yaml",
        "      - {id: report, uses: stub.record}\n    edges:\n",
        "      - {id: report, uses: stub.record}\n      - {id: orphan, uses: stub.record}\n"
        "    edges:\n      - [orphan, report]\n",
        "graph.yaml",
        INV + "nodes[6].id",
        "id: orphan",
    ),
    (
        "loops",
        "graph.yaml",
        "        max_loops: 2\n        on_max_loops: give_up\n",
        "",
        "graph.yaml",
        INV + "routes.verify",
        "verify:",
    ),
    (
        "provider",
        "agent.yaml",
        "flags: [function_calling, streaming]",
        "flags: [streaming]",
        "graph.yaml",
        INV + "nodes[3].model",
        "id: think",
    ),
    (
        "prompt",
        "graph.yaml",
        "prompt: differential.j2",
        "prompt: missing.j2",
        "graph.yaml",
        INV + "nodes[3].prompt",
        "missing.j2",
    ),
    ("turn_router", "graph.yaml", "router: stub.turn", "router: stub.plain3", "graph.yaml", "routes", "routes:"),
    (  # spec L2-M3-S02 T24 (AC7): a playbook naming a tool agent.yaml mcp.tools does not configure
        "mcp_tool",
        "playbooks/memory-spike.yaml",
        "gather_first: [get_container_stats_history]",
        "gather_first: [get_container_statz]",
        "playbooks/memory-spike.yaml",
        "gather_first[0]",
        "get_container_statz",
    ),
]


@pytest.mark.parametrize(
    ("check", "file", "old", "new", "at_file", "key", "marker"), DEFECTS, ids=[d[0] for d in DEFECTS]
)
def test_each_defect_class_fails_with_file_and_key(
    check: str,
    file: str,
    old: str,
    new: str,
    at_file: str,
    key: str,
    marker: str,
    config_dir: Path,
    stub_registries: Callable[..., Registries],
    mutate: Mutate,
) -> None:
    mutate(config_dir, file, old, new)
    with pytest.raises(ConfigInvalid) as caught:
        load_config(config_dir, stub_registries([]))

    errors = caught.value.errors
    assert len(errors) == 1, "\n".join(map(str, errors))
    error = errors[0]
    lines = (config_dir / at_file).read_text(encoding="utf-8").splitlines()
    expected_line = next(i for i, line in enumerate(lines, 1) if marker in line)
    assert (error.check, error.path, error.key, error.line) == (
        check,
        (config_dir / at_file).as_posix(),
        key,
        expected_line,
    ), str(error)
    assert str(error).startswith(f"{error.path}:{error.line}: "), str(error)


def test_digest_is_canonical(config_dir: Path, stub_registries: Callable[..., Registries], mutate: Mutate) -> None:
    reg = stub_registries([])
    base = load_config(config_dir, reg)
    assert base.digest.startswith("sha256:") and len(base.digest) == 71

    prompt_text = (config_dir / "prompts" / "differential.j2").read_text(encoding="utf-8")
    assert base.prompts.hash("differential.j2") == prompt_hash(prompt_text)  # the hash of the LF text

    for path in sorted(p for p in config_dir.rglob("*") if p.is_file()):  # CRLF and new comments: the same config
        text = path.read_text(encoding="utf-8")
        text = "# an added comment\n" + text if path.suffix == ".yaml" else text
        path.write_text(text, encoding="utf-8", newline="\r\n")
    assert b"\r\n" in (config_dir / "prompts" / "differential.j2").read_bytes()
    assert load_config(config_dir, reg).digest == base.digest

    mutate(config_dir, "graph.yaml", "max_loops: 2", "max_loops: 3")
    changed = load_config(config_dir, reg)
    assert changed.digest != base.digest

    mutate(config_dir, "prompts/differential.j2", "Rank", "Order")
    reworded = load_config(config_dir, reg)
    assert reworded.digest not in (base.digest, changed.digest)
    assert reworded.prompts.hash("differential.j2") != base.prompts.hash("differential.j2")
