# Runbook

One entry per failure this lab reproduces: what you would see, what it means, what to check first.
Each one can be replayed with the command shown.

## Logon refused: `MsgSeqNum too low, expecting N but received M`

`cplab trace disconnect_mid_fills --profile resets_seq_on_reconnect`

- **Means:** our side is sending a lower sequence number than the counterparty has already seen.
  Usually our sequence store was reset or lost (restart, failover to a box with stale state).
- **Check:** what number we last sent before the drop, and what the counterparty expects (it is in
  the Logout text).
- **Do:** set our outgoing sequence number to at least N and log on again. Do not log on with a
  sequence reset unless both sides have agreed to it: a reset discards the chance to recover
  messages from before it.

## Session is up, positions do not match the broker

`cplab trace drop_exec_report --profile no_gap_detection`

- **Means:** fills were lost and nobody asked for them again, or fills were booked twice.
- **Check:** run the reconciliation. `missing_at_client` points at a gap that was never repaired
  (look for a jump in incoming sequence numbers with no ResendRequest after it). `booked_twice`
  points at a duplicate that was not recognised (same ExecID more than once).
- **Do:** ask the counterparty to resend the range, or book the missing fills from their end-of-day
  file. Then find out why the gap or the duplicate got through.

## ResendRequest sent, but the gap is still open

`cplab trace drop_during_resend`

- **Means:** the replay itself lost a message, or the request never arrived.
- **Check:** whether replayed messages (PossDupFlag=Y) are arriving with numbers above the one we
  are waiting for. If so, the replay has a hole.
- **Do:** request the range again. This engine does so automatically; the scorecard shows what
  waiting for a timeout costs instead.

## Connection open, no messages, no heartbeats

`cplab trace silent_stall` and `cplab trace silent_stall --profile no_heartbeat_watchdog`

- **Means:** a half-open connection. A firewall or a dead host is swallowing traffic without closing
  the socket, so neither side is told.
- **Check:** time since the last message received, compared with the heartbeat interval.
- **Do:** send a TestRequest. If nothing comes back within one heartbeat, drop the connection and
  reconnect; the missing messages are recovered at logon. Without this check the client waits forever.

## Orders we think are working are unknown to the broker

`cplab trace client_orders_lost --profile gap_fills_everything`

- **Means:** our orders were sent while the line was down, and when the broker asked us to resend
  we answered with a gap fill, which tells it to skip them.
- **Check:** cancel one. `OrderCancelReject` with `CxlRejReason=1` (unknown order) confirms it.
- **Do:** mark those orders dead on our side and tell the trader. Whether to replay or skip old
  orders is a policy decision; skipping is only safe if the order book is updated to match.

## The same execution arrives twice

`cplab trace duplicate_exec_report` and `cplab trace possdup_replay`

- **Means:** either a replay (PossDupFlag=Y, an old sequence number), or the counterparty really
  sent it twice (new sequence number, same ExecID).
- **Check:** the ExecID. Same ID is the same trade, however it arrived.
- **Do:** nothing, if the client dedupes on ExecID. If it does not, reverse the second booking.

## Garbled message

`cplab trace garbled_exec_report`

- **Means:** a message failed its length or checksum test. The FIX rule is to ignore it and let the
  sequence gap that follows trigger a resend.
- **Check:** the `garbled_discarded` counter, and whether it keeps climbing. Once is line noise;
  repeatedly is a fault in someone's encoder or a device on the path.
