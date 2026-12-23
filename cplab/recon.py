"""Reconciliation: compare the fills the firm booked against the fills the broker reports.

Each execution has a unique ExecID, so the comparison is by ID. Anything that does not line
up is a "break", and each kind of break points at a different cause.
"""
from __future__ import annotations

import csv
from collections import Counter, defaultdict

FIELDS = ["exec_id", "cl_ord_id", "symbol", "side", "qty", "px"]


def reconcile(ours: list[dict], theirs: list[dict]) -> list[dict]:
    breaks: list[dict] = []
    their_by_id = {f["exec_id"]: f for f in theirs}
    counts = Counter(f["exec_id"] for f in ours)
    our_by_id = {f["exec_id"]: f for f in ours}
    for exec_id, f in their_by_id.items():
        if exec_id not in our_by_id:
            breaks.append({"kind": "missing_at_client", "exec_id": exec_id, "detail": _desc(f)})
    for exec_id, f in our_by_id.items():
        other = their_by_id.get(exec_id)
        if other is None:
            breaks.append({"kind": "unknown_at_broker", "exec_id": exec_id, "detail": _desc(f)})
            continue
        if counts[exec_id] > 1:
            breaks.append({"kind": "booked_twice", "exec_id": exec_id,
                           "detail": f"{_desc(f)} booked {counts[exec_id]} times"})
        if int(f["qty"]) != int(other["qty"]) or abs(float(f["px"]) - float(other["px"])) > 1e-9:
            breaks.append({"kind": "terms_differ", "exec_id": exec_id,
                           "detail": f"ours {_desc(f)} / theirs {_desc(other)}"})
    return breaks


def positions(fills: list[dict]) -> dict[str, int]:
    """Net shares per symbol: buys add, sells subtract."""
    net: dict[str, int] = defaultdict(int)
    for f in fills:
        net[f["symbol"]] += int(f["qty"]) if str(f["side"]) == "1" else -int(f["qty"])
    return dict(net)


def _desc(f: dict) -> str:
    side = "buy" if str(f["side"]) == "1" else "sell"
    return f"{side} {f['qty']} {f['symbol']} @ {float(f['px']):.2f} ({f['cl_ord_id']})"


def write_csv(path: str, fills: list[dict]) -> None:
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS, extrasaction="ignore")
        w.writeheader()
        w.writerows(fills)


def read_csv(path: str) -> list[dict]:
    with open(path, newline="") as fh:
        return list(csv.DictReader(fh))
