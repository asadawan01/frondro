"""`config validate` and `serve`'s startup checks (spec L2-M3-S01 T18-T19; AC2, AC7, AC8).

T18 is the negative control of the standing gate sre-config-valid (D9): the entry point the gate runs, on a
deliberate violation, exits 1 with one line per error, sorted. Stage-1 defects keep it independent of the
production registries.
"""

import re
from collections.abc import Callable
from pathlib import Path

import pytest

from sre_agent import heartbeat
from sre_agent.cli import main

Mutate = Callable[[Path, str, str, str], None]


def _break(config_dir: Path, mutate: Mutate) -> None:
    mutate(config_dir, "agent.yaml", "apiVersion: sre.investigator/v1", "apiVersion: sre.investigator/v2")
    mutate(config_dir, "graph.yaml", "ui: {column: frame}", "ui: {column: frame, colour: red}")


def test_validate_reports_every_error(config_dir: Path, mutate: Mutate, capsys: pytest.CaptureFixture[str]) -> None:
    _break(config_dir, mutate)

    code = main(["config", "validate", "--config-dir", str(config_dir)])
    out, err = capsys.readouterr()

    shown = config_dir.as_posix()
    lines = err.splitlines()
    assert (code, out, len(lines)) == (1, "", 3), err
    pattern = re.compile(rf"^{re.escape(shown)}/\S+\.yaml(:\d+)?: \S+: \[(header|unknown_key)\] .+$")
    assert all(pattern.match(line) for line in lines[:2]), err
    assert lines[0].startswith(f"{shown}/agent.yaml:") and "[header]" in lines[0]
    assert lines[1].startswith(f"{shown}/graph.yaml:") and "[unknown_key]" in lines[1]
    assert lines[2] == f"sre-agent config validate: 2 error(s) in {shown}"


def test_serve_refuses_an_invalid_config(
    tmp_path: Path, config_dir: Path, mutate: Mutate, capsys: pytest.CaptureFixture[str]
) -> None:
    _break(config_dir, mutate)
    state = tmp_path / "state"

    code = main(["serve", "--state-dir", str(state), "--config-dir", str(config_dir)])
    err = capsys.readouterr().err

    assert code == 1
    assert not (state / heartbeat.HEARTBEAT_NAME).exists()
    assert f"{config_dir.as_posix()}/agent.yaml:" in err and "[header]" in err
    assert err.rstrip().endswith(f"sre-agent serve: 2 error(s) in {config_dir.as_posix()}")
