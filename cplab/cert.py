"""Certification suite: run a client against the broker under each fault and check the books.

One run ("cell") = one client profile x one fault scenario x one seed:

    client  <->  chaos proxy  <->  broker simulator        (all on localhost)

The client works through a scripted set of orders and cancels while the fault fires. When
everything has gone quiet, the run passes only if all three hold:

    1. the session is up and both sides agree on sequence numbers
    2. every fill in the broker's books is in the client's books exactly once
    3. every order has the same final status on both sides
"""
from __future__ import annotations

import asyncio
import statistics
import time
from dataclasses import asdict, dataclass, field

from .broker import Broker
from .client import Client
from .proxy import FAULTS, ChaosProxy
from .recon import reconcile
from .session import Session, SessionConfig, run_initiator

# Each profile is the full client with exactly one safeguard removed (one removes two).
PROFILES: dict[str, dict] = {
    "robust": {},
    "no_gap_detection": {"detect_gaps": False},
    "no_possdup_filter": {"filter_possdup": False},
    "no_execid_dedupe": {"dedupe_exec_id": False},
    "no_dedupe_at_all": {"filter_possdup": False, "dedupe_exec_id": False},
    "resets_seq_on_reconnect": {"keep_seq_on_reconnect": False},
    "no_heartbeat_watchdog": {"watchdog": False},
    "gap_fills_everything": {"replay_on_resend": False},
}
PROFILE_NOTES = {
    "robust": "every safeguard on",
    "no_gap_detection": "never asks for a resend when a sequence number is skipped",
    "no_possdup_filter": "treats replayed (PossDup) messages it already has as new",
    "no_execid_dedupe": "books an execution every time it arrives, without checking ExecID",
    "no_dedupe_at_all": "both duplicate checks off",
    "resets_seq_on_reconnect": "starts again from sequence number 1 after a reconnect",
    "no_heartbeat_watchdog": "never checks whether a silent connection is still alive",
    "gap_fills_everything": "answers a resend request with \"skip it\" instead of replaying its orders",
}

BROKER_QUIRKS = {
    "duplicate_exec_report": "the broker sends one fill twice, as two separate messages",
    "possdup_replay": "the broker replays recent history that nobody asked for",
}
SCENARIOS: dict[str, str] = {"clean": "no fault (control)", **{
    k: FAULTS[k] for k in ("tcp_fragmentation", "latency_jitter", "drop_exec_report", "garbled_exec_report",
                           "drop_during_resend")}, **BROKER_QUIRKS, **{
    k: FAULTS[k] for k in ("disconnect_mid_fills", "client_orders_lost", "silent_stall")}}
TIMED = {"drop_exec_report", "garbled_exec_report", "drop_during_resend", "disconnect_mid_fills",
         "client_orders_lost", "silent_stall"}  # one-shot faults with a meaningful "time back in sync"

TIME_SCALE = 0.01   # the session clock runs 100x fast: a 30 s heartbeat is 0.3 s of real time
HEARTBEAT = 30
TIMEOUT = 6.0       # real seconds before a run that has not settled is called


@dataclass
class Result:
    profile: str
    scenario: str
    seed: int
    passed: bool
    reason: str
    fault_fired: bool
    session_ok: bool
    missed_fills: int
    double_booked: int
    state_mismatches: int
    seconds: float
    resync_ms: float | None
    counters: dict = field(default_factory=dict)
    trace: list = field(default_factory=list, repr=False)


async def run_cell(profile: str, scenario: str, seed: int, *, trace: bool = False, **overrides) -> Result:
    flags = {**PROFILES[profile], **overrides}
    dedupe = flags.pop("dedupe_exec_id", True)
    at = 3 + seed % 5  # which fill (or which order + 2) the fault lands on

    broker = Broker(seed, quirk={"duplicate_exec_report": "duplicate", "possdup_replay": "possdup_replay"}.get(scenario),
                    quirk_at=at)
    bsess = Session(SessionConfig("BROKER", "CLIENT", initiator=False, heartbeat=HEARTBEAT, time_scale=TIME_SCALE), broker)
    broker.session = bsess
    server = await asyncio.start_server(bsess.run_connection, "127.0.0.1", 0)
    proxy = ChaosProxy(server.sockets[0].getsockname()[1], scenario if scenario in FAULTS else None,
                       at=at + 2 if scenario == "client_orders_lost" else at, seed=seed)
    port = await proxy.start()

    client = Client(seed, dedupe_exec_id=dedupe)
    events: list = []
    t0 = time.monotonic()
    log = (lambda d, raw: events.append((round(time.monotonic() - t0, 4), d, raw))) if trace else None
    csess = Session(SessionConfig("CLIENT", "BROKER", initiator=True, heartbeat=HEARTBEAT, time_scale=TIME_SCALE, **flags),
                    client, log=log)
    conn = asyncio.create_task(run_initiator(csess, "127.0.0.1", port))
    work = asyncio.create_task(client.run_workload(csess))

    hb = HEARTBEAT * TIME_SCALE
    quirk_at_time: float | None = None
    resync: float | None = None
    try:
        while time.monotonic() - t0 < TIMEOUT:
            await asyncio.sleep(0.001)
            now = time.monotonic()
            if broker.quirk_fired and quirk_at_time is None:
                quirk_at_time = now
            fired = proxy.fired_at
            in_sync = csess.in_sync_with(bsess)
            if in_sync and fired is not None and resync is None:
                resync = (now - fired) * 1000
            quiet = now - max(csess.last_app, bsess.last_app)
            # 1.5 heartbeats of quiet guarantees a heartbeat has crossed since the last real
            # message, so even a loss at the very end has had the chance to be noticed
            if client.done and not broker.busy and in_sync and quiet > 1.5 * hb:
                break
    finally:
        seconds = time.monotonic() - t0
        session_ok = csess.in_sync_with(bsess)
        for task in (conn, work):
            task.cancel()
        server.close()
        await proxy.close()
        broker.close()
        for s in (csess, bsess):
            if s.writer is not None:
                s.writer.transport.abort()
        await asyncio.gather(conn, work, return_exceptions=True)

    breaks = reconcile(client.fills, broker.fills())
    missed = sum(b["kind"] == "missing_at_client" for b in breaks)
    doubled = sum(b["kind"] in ("booked_twice", "unknown_at_broker") for b in breaks)
    states = sum(1 for cl, o in client.orders.items()
                 if o.status != (broker.orders[cl].status if cl in broker.orders else "Unknown"))
    fault_fired = (scenario == "clean" or (scenario in BROKER_QUIRKS and broker.quirk_fired)
                   or proxy.fired_at is not None)
    errors = csess.stats["app_errors"] + bsess.stats["app_errors"]
    if errors:
        reason = "application error"
    elif not session_ok:
        reason = "session down"
    elif missed:
        reason = "missed fills"
    elif doubled:
        reason = "fills booked twice"
    elif states:
        reason = "order status wrong"
    elif len(client.orders) != client.n_orders:
        reason = "workload did not finish"
    else:
        reason = ""
    counters = {
        "client_resend_requests": csess.stats["resend_requests"],
        "broker_replayed": bsess.stats["resent"],
        "broker_resend_requests": bsess.stats["resend_requests"],
        "client_replayed": csess.stats["resent"],
        "gap_fills": csess.stats["gap_fills"] + bsess.stats["gap_fills"],
        "possdup_dropped": csess.stats["possdup_dropped"],
        "duplicate_exec_ignored": client.alerts["duplicate_execution_ignored"],
        "garbled_discarded": csess.stats["garbled"],
        "watchdog_disconnects": csess.stats["watchdog_disconnects"],
        "connections": csess.connections,
        "refused_logons": bsess.stats["logouts_sent"],
        "fills": len(broker.fills()),
        "orders": len(client.orders),
    }
    return Result(profile, scenario, seed, not reason, reason, fault_fired, session_ok, missed, doubled, states,
                  round(seconds, 3), round(resync, 1) if resync is not None and scenario in TIMED else None,
                  counters, events)


async def run_matrix(profiles: list[str], scenarios: list[str], seeds: list[int], *, concurrency: int = 16,
                     progress=None) -> list[Result]:
    gate = asyncio.Semaphore(concurrency)
    done = 0

    async def one(p: str, s: str, seed: int) -> Result:
        nonlocal done
        async with gate:
            r = await run_cell(p, s, seed)
        done += 1
        if progress:
            progress(done, len(jobs))
        return r

    jobs = [(p, s, seed) for s in scenarios for p in profiles for seed in seeds]
    return list(await asyncio.gather(*(one(*j) for j in jobs)))


def summarise(results: list[Result]) -> dict:
    """Roll runs up into one entry per (scenario, profile)."""
    cells: dict[tuple[str, str], dict] = {}
    for r in results:
        c = cells.setdefault((r.scenario, r.profile), {"runs": 0, "passed": 0, "reasons": {}, "resync_ms": [],
                                                       "seconds": [], "counters": {}})
        c["runs"] += 1
        c["passed"] += r.passed
        c["seconds"].append(r.seconds)
        if r.reason:
            c["reasons"][r.reason] = c["reasons"].get(r.reason, 0) + 1
        if r.resync_ms is not None:
            c["resync_ms"].append(r.resync_ms)
        for k, v in r.counters.items():
            c["counters"].setdefault(k, []).append(v)
    for c in cells.values():
        c["resync_ms_median"] = round(statistics.median(c["resync_ms"]), 1) if c["resync_ms"] else None
        c["counters"] = {k: round(statistics.mean(v), 1) for k, v in c["counters"].items()}
        c["reason"] = max(c["reasons"], key=c["reasons"].get) if c["reasons"] else ""
    return cells


def to_json(results: list[Result]) -> list[dict]:
    out = []
    for r in results:
        d = asdict(r)
        d.pop("trace")
        out.append(d)
    return out
