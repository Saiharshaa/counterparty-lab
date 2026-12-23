"""End-to-end over real localhost sockets: client, chaos proxy and broker."""
import asyncio

import pytest

from cplab.cert import PROFILES, SCENARIOS, run_cell, summarise
from cplab.report import matrix_svg, scorecard_md


def run(*cells, **kw):
    async def go():
        return await asyncio.gather(*(run_cell(*c, **kw) for c in cells))
    return asyncio.run(go())


def test_robust_client_passes_every_scenario():
    results = run(*[("robust", s, 1) for s in SCENARIOS])
    assert all(r.fault_fired for r in results)
    assert [(r.scenario, r.reason) for r in results if not r.passed] == []


@pytest.mark.parametrize("profile,scenario,reason", [
    ("no_gap_detection", "drop_exec_report", "missed fills"),
    ("no_gap_detection", "garbled_exec_report", "missed fills"),
    ("no_execid_dedupe", "duplicate_exec_report", "fills booked twice"),
    ("no_dedupe_at_all", "possdup_replay", "fills booked twice"),
    ("resets_seq_on_reconnect", "disconnect_mid_fills", "session down"),
    ("no_heartbeat_watchdog", "silent_stall", "session down"),
    ("gap_fills_everything", "client_orders_lost", "order status wrong"),
])
def test_removing_a_safeguard_fails_the_matching_fault(profile, scenario, reason):
    (r,) = run((profile, scenario, 2))
    assert r.fault_fired and not r.passed and r.reason == reason


def test_either_duplicate_check_alone_stops_an_unasked_replay():
    a, b = run(("no_possdup_filter", "possdup_replay", 3), ("no_execid_dedupe", "possdup_replay", 3))
    assert a.passed and b.passed
    assert a.counters["duplicate_exec_ignored"] > 0 and b.counters["possdup_dropped"] > 0


def test_repairing_a_replay_hole_beats_waiting_for_the_timeout():
    fast = run(*[("robust", "drop_during_resend", s) for s in (1, 2, 3)])
    slow = run(*[("robust", "drop_during_resend", s) for s in (1, 2, 3)], repair_replay_holes=False)
    assert all(r.passed for r in fast + slow)
    assert max(r.resync_ms for r in fast) * 5 < min(r.resync_ms for r in slow)


def test_report_renders():
    cells = summarise(run(*[(p, "drop_exec_report", 1) for p in PROFILES]))
    assert "0/1 missed fills" in scorecard_md(cells, 1)
    assert matrix_svg(cells).startswith("<svg")
