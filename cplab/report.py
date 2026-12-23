"""Turn certification results into a Markdown scorecard and an SVG grid."""
from __future__ import annotations

from .cert import PROFILE_NOTES, PROFILES, SCENARIOS, TIMED

PASS, FAIL, MIXED = "#0aac23", "#dc3c3d", "#fbb315"
INK, MUTED = "#0b0b0b", "#5f5f5f"
SHORT = {"missed fills": "missed fills", "fills booked twice": "booked twice", "session down": "session down",
         "order status wrong": "status wrong", "application error": "app error",
         "workload did not finish": "unfinished"}


def scorecard_md(cells: dict, seeds: int) -> str:
    profiles = [p for p in PROFILES if any(k[1] == p for k in cells)]
    scenarios = [s for s in SCENARIOS if any(k[0] == s for k in cells)]
    lines = [f"# Certification scorecard", "",
             f"{len(scenarios)} scenarios x {len(profiles)} client profiles x {seeds} seeds "
             f"= {len(scenarios) * len(profiles) * seeds} runs. A cell shows runs passed; a failing cell names what broke.",
             "", "| Scenario | " + " | ".join(f"`{p}`" for p in profiles) + " |",
             "|---|" + "---|" * len(profiles)]
    for s in scenarios:
        row = []
        for p in profiles:
            c = cells[(s, p)]
            row.append(f"{c['passed']}/{c['runs']}" + (f" {c['reason']}" if c["reason"] else ""))
        lines.append(f"| `{s}` | " + " | ".join(row) + " |")
    lines += ["", "## What each scenario does", "", "| Scenario | Fault |", "|---|---|"]
    lines += [f"| `{s}` | {SCENARIOS[s]} |" for s in scenarios]
    lines += ["", "## What each profile is missing", "", "| Profile | Behaviour |", "|---|---|"]
    lines += [f"| `{p}` | {PROFILE_NOTES[p]} |" for p in profiles]
    if "robust" in profiles:
        lines += ["", "## What recovery cost the robust client", "",
                  "Averages per run. \"Back in sync\" is the median real time from the fault to both sides "
                  "agreeing on sequence numbers again, with the heartbeat at 0.3 s (30 s run 100x fast).", "",
                  "| Scenario | Resend requests (client / broker) | Messages replayed (broker / client) | Gap fills "
                  "| Duplicates ignored | Connections | Back in sync |", "|---|---|---|---|---|---|---|"]
        for s in scenarios:
            c = cells[(s, "robust")]
            k = c["counters"]
            dup = k["possdup_dropped"] + k["duplicate_exec_ignored"]
            sync = f"{c['resync_ms_median']:.0f} ms" if s in TIMED and c["resync_ms_median"] is not None else "n/a"
            lines.append(f"| `{s}` | {k['client_resend_requests']:g} / {k['broker_resend_requests']:g} "
                         f"| {k['broker_replayed']:g} / {k['client_replayed']:g} | {k['gap_fills']:g} | {dup:g} "
                         f"| {k['connections']:g} | {sync} |")
    return "\n".join(lines) + "\n"


def matrix_svg(cells: dict) -> str:
    profiles = [p for p in PROFILES if any(k[1] == p for k in cells)]
    scenarios = [s for s in SCENARIOS if any(k[0] == s for k in cells)]
    left, top, cw, ch, gap = 190, 96, 104, 40, 2
    width = left + len(profiles) * cw + 16
    height = top + len(scenarios) * ch + 46
    font = "font-family='-apple-system,Segoe UI,Helvetica,Arial,sans-serif'"
    out = [f"<svg xmlns='http://www.w3.org/2000/svg' width='{width}' height='{height}' viewBox='0 0 {width} {height}' "
           f"role='img' aria-label='Certification results: runs passed for each fault scenario and client profile'>",
           f"<rect width='{width}' height='{height}' fill='#ffffff'/>",
           f"<text x='16' y='26' {font} font-size='15' font-weight='600' fill='{INK}'>"
           "Which safeguard does each fault need?</text>",
           f"<text x='16' y='46' {font} font-size='12' fill='{MUTED}'>"
           "Runs passed, per fault (rows) and per client with one safeguard removed (columns)</text>"]
    for j, p in enumerate(profiles):
        x = left + j * cw + cw / 2
        words = p.split("_")
        half = (len(words) + 1) // 2
        for n, part in enumerate([" ".join(words[:half]), " ".join(words[half:])]):
            out.append(f"<text x='{x}' y='{top - 22 + n * 14}' text-anchor='middle' {font} font-size='11' "
                       f"font-weight='{600 if p == 'robust' else 400}' fill='{INK}'>{part}</text>")
    for i, s in enumerate(scenarios):
        y = top + i * ch
        out.append(f"<text x='{left - 10}' y='{y + ch / 2 + 4}' text-anchor='end' {font} font-size='12' "
                   f"fill='{INK}'>{s.replace('_', ' ')}</text>")
        for j, p in enumerate(profiles):
            c = cells[(s, p)]
            ok, n = c["passed"], c["runs"]
            fill = PASS if ok == n else FAIL if ok == 0 else MIXED
            ink = INK if fill == MIXED else "#ffffff"
            x = left + j * cw
            label = f"{ok}/{n}"
            out.append(f"<g><title>{s} / {p}: {ok} of {n} passed{'; ' + c['reason'] if c['reason'] else ''}</title>"
                       f"<rect x='{x + gap / 2}' y='{y + gap / 2}' width='{cw - gap}' height='{ch - gap}' rx='4' fill='{fill}'/>")
            if c["reason"]:
                out.append(f"<text x='{x + cw / 2}' y='{y + 17}' text-anchor='middle' {font} font-size='12' "
                           f"font-weight='600' fill='{ink}'>{'&#10005; ' if ok == 0 else ''}{label}</text>"
                           f"<text x='{x + cw / 2}' y='{y + 31}' text-anchor='middle' {font} font-size='10.5' "
                           f"fill='{ink}'>{SHORT.get(c['reason'], c['reason'])}</text></g>")
            else:
                out.append(f"<text x='{x + cw / 2}' y='{y + ch / 2 + 4}' text-anchor='middle' {font} font-size='12' "
                           f"font-weight='600' fill='{ink}'>&#10003; {label}</text></g>")
    ly = top + len(scenarios) * ch + 26
    for k, (colour, text) in enumerate([(PASS, "every run passed"), (MIXED, "some runs failed"), (FAIL, "every run failed")]):
        x = left + k * 150
        out.append(f"<rect x='{x}' y='{ly - 10}' width='12' height='12' rx='3' fill='{colour}'/>"
                   f"<text x='{x + 18}' y='{ly}' {font} font-size='11' fill='{MUTED}'>{text}</text>")
    out.append("</svg>")
    return "\n".join(out) + "\n"
