"""Command line: `cplab cert`, `cplab trace`, `cplab recon`, `cplab decode`."""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from . import cert, recon, report
from .fix import pretty


def _cert(a: argparse.Namespace) -> int:
    profiles = a.profile or list(cert.PROFILES)
    scenarios = a.scenario or list(cert.SCENARIOS)
    seeds = list(range(1, a.seeds + 1))

    def progress(done: int, total: int) -> None:
        if sys.stderr.isatty():
            print(f"\r{done}/{total} runs", end="", file=sys.stderr)

    results = asyncio.run(cert.run_matrix(profiles, scenarios, seeds, concurrency=a.jobs, progress=progress))
    if sys.stderr.isatty():
        print(file=sys.stderr)
    cells = cert.summarise(results)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "scorecard.md").write_text(report.scorecard_md(cells, len(seeds)))
    (out / "matrix.svg").write_text(report.matrix_svg(cells))
    (out / "results.json").write_text(json.dumps(cert.to_json(results), indent=1))
    width = max(map(len, scenarios))
    for s in scenarios:
        print(f"{s:<{width}}  " + "  ".join(
            f"{p}={cells[(s, p)]['passed']}/{cells[(s, p)]['runs']}" for p in profiles))
    not_fired = [r for r in results if not r.fault_fired]
    robust_failed = [r for r in results if r.profile == "robust" and not r.passed]
    print(f"\n{len(results)} runs, {sum(r.passed for r in results)} passed. Written to {out}/")
    for r in not_fired:
        print(f"INVALID: fault never fired in {r.scenario}/{r.profile}/seed {r.seed}")
    for r in robust_failed:
        print(f"ROBUST CLIENT FAILED: {r.scenario} seed {r.seed}: {r.reason}")
    return 1 if a.check and (not_fired or robust_failed) else 0


def _trace(a: argparse.Namespace) -> int:
    r = asyncio.run(cert.run_cell(a.profile, a.scenario, a.seed, trace=True))
    for t, direction, raw in r.trace:
        line = pretty(raw)
        if a.grep and a.grep not in line:
            continue
        print(f"{t:7.3f}s {'<-' if direction == 'IN' else '->'} {line}")
    print(f"\n{'PASS' if r.passed else 'FAIL: ' + r.reason}  {r.counters}")
    return 0


def _recon(a: argparse.Namespace) -> int:
    ours, theirs = recon.read_csv(a.ours), recon.read_csv(a.theirs)
    breaks = recon.reconcile(ours, theirs)
    for b in breaks:
        print(f"{b['kind']:<18} {b['exec_id']:<12} {b['detail']}")
    print(f"{len(ours)} fills ours, {len(theirs)} theirs, {len(breaks)} breaks")
    return 1 if breaks else 0


def _decode(a: argparse.Namespace) -> int:
    for line in (open(a.file) if a.file != "-" else sys.stdin):
        line = line.strip()
        start = line.find("8=FIX")
        if start >= 0:
            print(pretty(line[start:].replace("|", "\x01").replace("^A", "\x01").encode()))
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="cplab", description="Counterparty connectivity lab")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("cert", help="run the certification matrix and write the scorecard")
    c.add_argument("--seeds", type=int, default=5)
    c.add_argument("--profile", action="append", choices=list(cert.PROFILES))
    c.add_argument("--scenario", action="append", choices=list(cert.SCENARIOS))
    c.add_argument("--jobs", type=int, default=16)
    c.add_argument("--out", default="results")
    c.add_argument("--check", action="store_true", help="exit 1 if the robust client fails or a fault never fires")
    c.set_defaults(fn=_cert)
    t = sub.add_parser("trace", help="run one cell and print the client's message log")
    t.add_argument("scenario", choices=list(cert.SCENARIOS))
    t.add_argument("--profile", default="robust", choices=list(cert.PROFILES))
    t.add_argument("--seed", type=int, default=1)
    t.add_argument("--grep", help="only lines containing this text")
    t.set_defaults(fn=_trace)
    r = sub.add_parser("recon", help="reconcile two fill files (CSV: exec_id,cl_ord_id,symbol,side,qty,px)")
    r.add_argument("ours")
    r.add_argument("theirs")
    r.set_defaults(fn=_recon)
    d = sub.add_parser("decode", help="print FIX log lines in readable form ('|' or ^A as the delimiter)")
    d.add_argument("file")
    d.set_defaults(fn=_decode)
    a = p.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    raise SystemExit(main())
