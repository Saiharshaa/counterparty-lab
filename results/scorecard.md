# Certification scorecard

11 scenarios x 8 client profiles x 10 seeds = 880 runs. A cell shows runs passed; a failing cell names what broke.

| Scenario | `robust` | `no_gap_detection` | `no_possdup_filter` | `no_execid_dedupe` | `no_dedupe_at_all` | `resets_seq_on_reconnect` | `no_heartbeat_watchdog` | `gap_fills_everything` |
|---|---|---|---|---|---|---|---|---|
| `clean` | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 |
| `tcp_fragmentation` | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 |
| `latency_jitter` | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 |
| `drop_exec_report` | 10/10 | 0/10 missed fills | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 |
| `garbled_exec_report` | 10/10 | 0/10 missed fills | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 |
| `drop_during_resend` | 10/10 | 0/10 missed fills | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 | 10/10 |
| `duplicate_exec_report` | 10/10 | 10/10 | 10/10 | 0/10 fills booked twice | 0/10 fills booked twice | 10/10 | 10/10 | 10/10 |
| `possdup_replay` | 10/10 | 10/10 | 10/10 | 10/10 | 0/10 fills booked twice | 10/10 | 10/10 | 10/10 |
| `disconnect_mid_fills` | 10/10 | 0/10 missed fills | 10/10 | 10/10 | 10/10 | 0/10 session down | 10/10 | 0/10 order status wrong |
| `client_orders_lost` | 10/10 | 9/10 missed fills | 10/10 | 10/10 | 10/10 | 0/10 session down | 10/10 | 0/10 order status wrong |
| `silent_stall` | 10/10 | 0/10 missed fills | 10/10 | 10/10 | 10/10 | 0/10 session down | 0/10 session down | 0/10 order status wrong |

## What each scenario does

| Scenario | Fault |
|---|---|
| `clean` | no fault (control) |
| `tcp_fragmentation` | bytes arrive in pieces of 1 to 9 bytes |
| `latency_jitter` | each message is delayed by 0 to 20 ms |
| `drop_exec_report` | one fill from the broker never arrives |
| `garbled_exec_report` | one fill arrives with a corrupted byte |
| `drop_during_resend` | a fill is lost, and so is its first replay |
| `duplicate_exec_report` | the broker sends one fill twice, as two separate messages |
| `possdup_replay` | the broker replays recent history that nobody asked for |
| `disconnect_mid_fills` | the connection drops while fills are in flight; the line is down for a while |
| `client_orders_lost` | three client messages vanish, then the connection drops |
| `silent_stall` | the connection stays open but nothing gets through (half-open TCP) |

## What each profile is missing

| Profile | Behaviour |
|---|---|
| `robust` | every safeguard on |
| `no_gap_detection` | never asks for a resend when a sequence number is skipped |
| `no_possdup_filter` | treats replayed (PossDup) messages it already has as new |
| `no_execid_dedupe` | books an execution every time it arrives, without checking ExecID |
| `no_dedupe_at_all` | both duplicate checks off |
| `resets_seq_on_reconnect` | starts again from sequence number 1 after a reconnect |
| `no_heartbeat_watchdog` | never checks whether a silent connection is still alive |
| `gap_fills_everything` | answers a resend request with "skip it" instead of replaying its orders |

## What recovery cost the robust client

Averages per run. "Back in sync" is the median real time from the fault to both sides agreeing on sequence numbers again, with the heartbeat at 0.3 s (30 s run 100x fast).

| Scenario | Resend requests (client / broker) | Messages replayed (broker / client) | Gap fills | Duplicates ignored | Connections | Back in sync |
|---|---|---|---|---|---|---|
| `clean` | 0 / 0 | 0 / 0 | 0 | 0 | 1 | n/a |
| `tcp_fragmentation` | 0 / 0 | 0 / 0 | 0 | 0 | 1 | n/a |
| `latency_jitter` | 0 / 0 | 0 / 0 | 0 | 0 | 1 | n/a |
| `drop_exec_report` | 1 / 0 | 2.1 / 0 | 0 | 0 | 1 | 9 ms |
| `garbled_exec_report` | 1 / 0 | 2.1 / 0 | 0 | 0 | 1 | 9 ms |
| `drop_during_resend` | 2 / 0 | 4.2 / 0 | 0 | 0 | 1 | 9 ms |
| `duplicate_exec_report` | 0 / 0 | 0 / 0 | 0 | 1 | 1 | n/a |
| `possdup_replay` | 0 / 0 | 5.8 / 0 | 0.2 | 6 | 1 | n/a |
| `disconnect_mid_fills` | 1 / 1 | 3.4 / 20.2 | 3 | 0 | 2 | 405 ms |
| `client_orders_lost` | 0.1 / 1 | 0.1 / 21.7 | 1.2 | 0 | 2 | 454 ms |
| `silent_stall` | 1 / 1 | 3.4 / 44.3 | 3 | 0 | 2 | 747 ms |
