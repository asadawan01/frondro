"""The signal rules over synthetic extracts (spec L2-M3-S05 T12-T23; AC3, AC5): change points, new templates, lag
correlation, headroom and lifecycle. Each case runs a registered signal function on a Recon of the worked example's
plan (W = 08:45:00Z-09:45:00Z; stats point i ends 08:46 + i min)."""

from typing import Any

import pytest
from reconkit import MIB, PLAN, S, alternating, detail, histogram, lines, nan_except, ns, recon_of, stats, step

from sre_agent.investigation.recon import parse_lines
from sre_agent.investigation.signals import SIGNALS, NoData

W0 = PLAN["stats@incident"].start_unix_nano
W1 = PLAN["stats@incident"].end_unix_nano
STEP = 60 * S


def t(i: int) -> int:
    """The end of stats point i."""
    return W0 + STEP * (i + 1)


def spans(name: str, extracts: dict[str, Any]) -> list[tuple[int, int]]:
    return [(f.start_ns, f.end_ns) for f in SIGNALS[name](recon_of(extracts))]


# row -> (extracts, {signal: expected [(t index of start, t index of end)], or None for NoData})
CHANGES: dict[str, tuple[dict[str, Any], dict[str, list[tuple[int, int]] | None]]] = {
    "cpu_step_rise": ({"stats@incident": stats(cpu=step(60, 35, 5.0, 40.0))}, {"cpu.rise": [(34, 35)], "cpu.fall": []}),
    "memory_step_fall": (
        {"stats@incident": stats(memory=step(60, 30, 400.0 * MIB, 250.0 * MIB))},
        {"memory.fall": [(29, 30)], "memory.rise": []},
    ),
    "flat_noise": (
        {"stats@incident": stats(memory=alternating(60, 200.0 * MIB, 2.0 * MIB), cpu=alternating(60, 5.0, 0.5))},
        {"memory.rise": [], "memory.fall": [], "cpu.rise": [], "cpu.fall": []},
    ),
    "recurring_in_baseline": (
        {
            "stats@incident": stats(cpu=step(60, 35, 5.0, 40.0)),
            "stats@24h": stats("24h", cpu=step(60, 35, 5.0, 40.0)),
        },
        {"cpu.rise": []},
    ),
    "too_few_points": ({"stats@incident": stats(memory=nan_except([300.0 * MIB] * 60, 10))}, {"memory.rise": None}),
}


@pytest.mark.parametrize("row", list(CHANGES))
def test_change_points(row: str) -> None:
    """T12-T16 (AC3, AC5): one change per real shift, at its transition ± 2 steps; none on noise or a recurrence."""
    extracts, expected = CHANGES[row]
    for name, want in expected.items():
        if want is None:
            with pytest.raises(NoData):
                spans(name, extracts)
            continue
        got = spans(name, extracts)
        assert len(got) == len(want), (name, got)
        for (start, end), (i0, i1) in zip(got, want, strict=True):
            assert abs(start - t(i0)) <= 2 * STEP and abs(end - t(i1)) <= 2 * STEP, (name, got)
    if row == "cpu_step_rise":
        (finding,) = SIGNALS["cpu.rise"](recon_of(extracts))
        assert finding.excerpt.startswith("cpu rose from 5.0% to 40.0% between ")
        assert finding.excerpt.endswith(" (step 60 s); baselines: 24h no data, 7d no data")
        assert (finding.sources, finding.logs_at) == (("stats@incident",), "")


T1 = "ERROR db connection refused host={ip} port={port} attempt {n}"
T2 = "ERROR cache miss key=0x{h} in {ms}ms for tenant {n}"


def reply(rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {"lines": rows, "newerCursor": None}


@pytest.mark.parametrize("row", ["new_since_baseline", "same_template_varied"])
def test_new_templates(row: str) -> None:
    """T17-T18 (AC3): Drain3 clusters against the baseline; gap and divider rows and late lines are not lines (D3)."""
    base = [(f"2026-11-25T09:0{k}:00Z", T1.format(ip=f"10.0.0.{k}", port=5432 + k, n=k)) for k in range(6)]
    incident_rows = [
        {"timestamp": f"2026-11-26T09:0{k}:00Z", "message": T1.format(ip=f"10.1.{k}.7", port=6000 + k, n=k + 3)}
        for k in range(5)
    ]
    if row == "new_since_baseline":
        incident_rows += [
            {"timestamp": "2026-11-26T09:12:00.5Z", "message": T2.format(h="dead", ms=12, n=1)},
            {"kind": "gap"},
            {"kind": "divider", "containerId": "87eba76e7f31"},
            {"timestamp": "2026-11-26T09:13:00Z", "message": T2.format(h="beef01", ms=930, n=27)},
            {"timestamp": "2026-11-26T09:50:00Z", "message": T2.format(h="cafe", ms=4, n=8)},  # after W's end
        ]
    else:
        incident_rows.append(
            {"timestamp": "2026-11-26T09:12:00Z", "message": T1.format(ip="192.168.4.1", port=1, n=99)}
        )
    extracts = {
        "error_lines@incident": parse_lines(reply(incident_rows), W1),
        "error_lines@24h": lines(base),
    }

    found = SIGNALS["logs.new_template"](recon_of(extracts))
    if row == "same_template_varied":
        assert found == []
        return
    (finding,) = found
    assert (finding.start_ns, finding.end_ns) == (ns("2026-11-26T09:12:00.5Z"),) * 2
    assert finding.logs_at == "2026-11-26T09:12:00.5Z"
    assert "\N{MULTIPLICATION SIGN}2 in the window's first 7 error lines" in finding.excerpt
    assert finding.sources == ("error_lines@incident", "error_lines@24h")


@pytest.mark.parametrize("row", ["cpu_follows_errors", "unrelated"])
def test_lag_correlation(row: str) -> None:
    """T19-T20 (AC3): the error rate on the stats grid against CPU, over lags ±10 points."""
    errors = histogram("incident", [1] * 40 + [10] * 80)  # the rate steps at stats point 20
    cpu = step(60, 23, 5.0, 40.0) if row == "cpu_follows_errors" else [5.0 + 2 * (i % 6) for i in range(60)]
    extracts = {"errors_histogram@incident": errors, "stats@incident": stats(cpu=cpu)}

    found = SIGNALS["correlation.errors_cpu"](recon_of(extracts))
    if row == "unrelated":
        assert found == []
        return
    (finding,) = found
    assert "cpu follows errors by 180 s (3 points)" in finding.excerpt and finding.excerpt.startswith(
        "error rate and cpu"
    )
    assert (finding.start_ns, finding.end_ns) == (W0, W1)
    assert finding.sources == ("errors_histogram@incident", "stats@incident")


@pytest.mark.parametrize("row", ["near_limit", "started_in_window", "killed_in_window"])
def test_headroom_and_lifecycle(row: str) -> None:
    """T21-T23 (AC3): headroom at the first point past 90 % of the limit; lifecycle instants inside W, exactly."""
    if row == "near_limit":
        memory = [200.0 * MIB] * 38 + [461.0 * MIB] + [400.0 * MIB] * 21
        peaks: list[float | None] = [m + 4 * MIB for m in memory]
        peaks[38] = None  # no maximum: the point's mean stands in, and 461 MiB is past 90 % of 512 MiB
        peaks[45] = 470.0 * MIB
        (finding,) = SIGNALS["memory.near_limit"](recon_of({"stats@incident": stats(memory=memory, memory_max=peaks)}))
        assert (finding.start_ns, finding.end_ns) == (t(37), t(38))
        assert finding.excerpt.startswith("memory peaked at 470.0 MiB of a 512.0 MiB limit (91.8%)")
        return

    if row == "started_in_window":
        extract = detail("running", "2026-11-26T09:12:30.5Z", "0001-01-01T00:00:00Z", None)
        expected = {"lifecycle.started": "2026-11-26T09:12:30.5Z", "lifecycle.exited": "", "lifecycle.killed": ""}
    else:
        extract = detail("exited", "2026-11-20T08:00:00Z", "2026-11-26T09:41:07.000000123Z", 137)
        at = "2026-11-26T09:41:07.000000123Z"
        expected = {"lifecycle.started": "", "lifecycle.exited": at, "lifecycle.killed": at}
    recon = recon_of({"detail@incident": extract})
    for name, instant in expected.items():
        found = SIGNALS[name](recon)
        if not instant:
            assert found == [], name
            continue
        (finding,) = found
        assert (finding.start_ns, finding.end_ns, finding.logs_at) == (ns(instant), ns(instant), instant), name
    if row == "killed_in_window":
        (killed,) = SIGNALS["lifecycle.killed"](recon)
        assert killed.excerpt == "container was killed (exit code 137, SIGKILL) at 2026-11-26T09:41:07.000000123Z"
