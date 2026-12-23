# counterparty-lab

[![ci](https://github.com/Saiharshaa/counterparty-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/Saiharshaa/counterparty-lab/actions/workflows/ci.yml)

When a trading firm connects to a broker, the two sides talk FIX over a TCP connection that will,
sooner or later, drop a message, repeat one, or go quiet. The protocol has a safeguard for each of
these. This project measures what each safeguard is for, by taking them away one at a time.

It contains a FIX 4.4 session engine, a broker simulator, a proxy that breaks the connection on
purpose, and a certification suite that runs a client through 11 fault scenarios and then checks its
books against the broker's. Python standard library only; the full suite runs in about 80 seconds.

![Runs passed for each fault scenario and client profile](results/matrix.svg)

Each column is the same client with one safeguard removed. Each cell is 10 seeded runs. A run passes
only if the session ends healthy, every broker fill is in the client's books exactly once, and every
order has the same final status on both sides. Full tables: [`results/scorecard.md`](results/scorecard.md).

## What the 880 runs show

**1. The dangerous failures are the quiet ones.** Without gap detection, the client missed fills in
every run of five scenarios (1.9 fills per run on average, out of about 33). In all of those runs the
session finished logged on with both sides agreeing on sequence numbers. Nothing on a connectivity
dashboard would be red; the positions are simply wrong. The client that resets its sequence numbers
after a reconnect fails loudly instead: the broker refuses every logon with `MsgSeqNum too low` and
no fill is ever lost, because none can arrive.

**2. Only the application-level check stops a duplicate sent as a new message.** FIX marks replays
with `PossDupFlag`, and the session layer drops the ones it has already processed. That handles a
broker replaying history nobody asked for. It does nothing when a broker sends the same execution
twice as two ordinary messages, each with its own sequence number. Only remembering `ExecID` catches
that one (`no_execid_dedupe` booked a fill twice in 10 of 10 runs). The reverse does not hold: with
the session filter off and `ExecID` dedupe on, an unasked replay is still harmless. If a client can
have one duplicate check, it should be the `ExecID` one.

**3. Recovery is fast; noticing is slow.** After a lost or corrupted fill the robust client was back
in step in 9 ms, because the very next message exposes the gap. A connection that stays open but
passes nothing (half-open TCP) took 747 ms, which is 2.5 heartbeat intervals: the time to notice the
silence, send a TestRequest, give up, and reconnect. The suite runs the clock 100x fast, so at a
normal 30-second heartbeat that is over a minute of not seeing fills. The heartbeat interval is the
setting that decides how long a firm can be blind.

**4. The suite found a flaw in this engine.** In the first version, if a fill was lost and its replay
was lost too, the client kept waiting for the replay and threw away everything behind it until a
timeout fired. Median time back in step was 948 ms with 78 messages replayed. The fix is small: a
replayed message that arrives ahead of the one being waited for means the replay has a hole, so ask
again at once. After the fix: 10 ms and 4 messages. The old behaviour is kept behind
`repair_replay_holes=False`, and a test asserts the difference.

**5. Faults do not stay in their lane.** `client_orders_lost` is aimed at the client's outgoing
orders, so a client with no gap detection should survive it, and in 9 of 10 seeds it did. In seed 6
the forced disconnect also caught a fill travelling the other way, and that client lost it.

**6. Answering a resend request with "skip it" is not free.** A client that gap-fills everything
instead of replaying its orders passed every scenario where the connection stayed up, and failed all
three where it dropped: about 18 of 24 orders per run ended with a different status on each side,
mostly orders the client believed were working that the broker had never seen. Real desks often do
refuse to replay stale orders, for good reason (see Limits), but then something has to mark them dead.

## How a run works

```
client  <-->  chaos proxy  <-->  broker simulator          all on localhost, real TCP sockets
(orders)      (one fault)        (fills, books)
```

The client sends 24 orders and their cancels from a seeded script. The broker acknowledges, rejects
about 10%, fills marketable orders in one to four pieces, and leaves passive ones resting until
cancelled. The proxy reads whole FIX messages, so a fault lands on an exact message ("the 5th fill")
and each run can be repeated. When traffic has been quiet for 1.5 heartbeats the run is scored.

Here is the robust client noticing a dropped fill. Sequence 8 never arrives; 9 does; the client asks
for everything from 8, and the broker replays it flagged as a possible duplicate (`cplab trace drop_exec_report`):

```
0.038s <- ExecutionReport    seq=7    ClOrdID=C1-002 ExecType=New ...
0.057s <- ExecutionReport    seq=9    ClOrdID=C1-002 ExecType=Trade LastQty=500 ...
0.057s -> ResendRequest      seq=5    BeginSeqNo=8 EndSeqNo=0
0.057s <- ExecutionReport    seq=8    PossDupFlag=Y ClOrdID=C1-001 ExecType=Trade LastQty=100 ...
0.057s <- ExecutionReport    seq=9    PossDupFlag=Y ClOrdID=C1-002 ExecType=Trade LastQty=500 ...
```

And the client that forgets its sequence numbers, being refused for the rest of the run
(`cplab trace disconnect_mid_fills --profile resets_seq_on_reconnect`):

```
0.097s -> Logon              seq=1    HeartBtInt=30
0.448s <- Logout             seq=12   Text=MsgSeqNum too low, expecting 5 but received 1
```

## Run it

```
uv venv -p 3.12 .venv && uv pip install -p .venv -e ".[dev]"
.venv/bin/python -m pytest -q        # 32 tests, about 25 s
.venv/bin/cplab cert --seeds 10      # the full matrix; writes results/
.venv/bin/cplab trace silent_stall   # one run, with the client's message log decoded
.venv/bin/cplab trace possdup_replay --profile no_dedupe_at_all
.venv/bin/cplab recon ours.csv theirs.csv
```

## What is in the box

| File | What it does |
|---|---|
| [`cplab/fix.py`](cplab/fix.py) | Builds messages, cuts a byte stream into messages, checks length and checksum |
| [`cplab/session.py`](cplab/session.py) | Logon, heartbeats, sequence numbers, resend requests, gap fills, the silence watchdog |
| [`cplab/broker.py`](cplab/broker.py) | The counterparty: acknowledges, rejects, fills, cancels, keeps the books |
| [`cplab/client.py`](cplab/client.py) | Sends the order script and tracks every order's state |
| [`cplab/proxy.py`](cplab/proxy.py) | Drops, corrupts, delays, fragments, disconnects and stalls the connection |
| [`cplab/recon.py`](cplab/recon.py) | Compares the client's fills with the broker's and names each break |
| [`cplab/cert.py`](cplab/cert.py) | Profiles, scenarios, the runner and the pass rules |
| [`docs/RUNBOOK.md`](docs/RUNBOOK.md) | Symptom, cause, what to check, for each failure seen here |

## Limits

- **A simulator, on one machine.** The broker follows a script; it is not a market. Faults are
  injected by a proxy on localhost, not by a real network. This has not been run against QuickFIX or
  any broker's certification environment.
- **Time is scaled.** A 30-second heartbeat runs as 0.3 s. Millisecond figures are real elapsed time
  on an Apple-silicon laptop and are for comparing scenarios with each other, not for quoting as latency.
- **A subset of FIX 4.4.** Orders, cancels, execution reports and the session messages. No
  cancel/replace, no `ResetSeqNumFlag`, no encryption, one session per broker.
- **State lives in memory.** A dropped connection is covered; a crashed process is not. A real engine
  writes sequence numbers and sent messages to disk so that a restart can resume the session.
  [breakfix](https://github.com/Saiharshaa/breakfix) does that part: an exchange in C++ that writes to a
  journal before it answers, and a simulator that crashes it at random.
- **Replaying orders is treated as correct.** Here the robust client replays orders that were sent
  while the line was down. In production a stale order replayed minutes later can be worse than a
  lost one, so many firms gap-fill orders and cancel them internally. That policy is not modelled.
- **The seven stripped-down clients are strawmen by design.** They exist to show what each safeguard
  prevents. They are not claims about how any real system behaves.

MIT licence.
