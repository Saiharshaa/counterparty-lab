"""FIX session layer: the part of the protocol that keeps two firms in step.

Every message carries a sequence number. Each side remembers the next number it will send
(`out_seq`) and the next it expects to receive (`in_seq`). Almost everything here follows
from one rule: if the number that arrives is not the one expected, something was lost or
repeated, and the session has to repair that before the application sees anything else.

    arrives == expected   process it
    arrives  > expected   a gap: ask for the missing range again (ResendRequest)
    arrives  < expected   a repeat: ignore it if it is marked PossDup, otherwise the two
                          sides disagree about history, so log out

A Session outlives its TCP connections. When a connection drops, messages are still given
sequence numbers and stored; the other side finds the gap at the next logon and asks for them.

Five of the safeguards can be switched off in SessionConfig. Nobody would run that way on
purpose; the certification suite does it to measure what each safeguard is for.
"""
from __future__ import annotations

import asyncio
import time
from collections import Counter
from dataclasses import dataclass
from typing import Callable, Protocol

from .fix import Fields, Framer, Msg, decode, encode, utc_timestamp

ADMIN = frozenset({"0", "1", "2", "4", "5", "A"})  # session-level types, never replayed


class App(Protocol):
    def on_app(self, msg: Msg) -> None: ...


@dataclass
class SessionConfig:
    sender: str
    target: str
    initiator: bool
    heartbeat: int = 30            # HeartBtInt (tag 108), in FIX seconds
    time_scale: float = 1.0        # real seconds per FIX second; 0.01 runs the clock 100x fast
    detect_gaps: bool = True       # ask for a resend when a sequence number is skipped
    filter_possdup: bool = True    # ignore PossDup messages that were already processed
    keep_seq_on_reconnect: bool = True  # carry sequence numbers across a reconnect
    watchdog: bool = True          # TestRequest, then disconnect, when the line goes silent
    replay_on_resend: bool = True  # answer a ResendRequest with the messages, not a gap fill
    repair_replay_holes: bool = True  # re-request at once when a replay itself loses a message

    @property
    def hb(self) -> float:
        return self.heartbeat * self.time_scale


class Session:
    def __init__(self, cfg: SessionConfig, app: App,
                 log: Callable[[str, bytes], None] | None = None) -> None:
        self.cfg = cfg
        self.app = app
        self.log = log
        self.out_seq = 1
        self.in_seq = 1
        self.store: dict[int, tuple[str, Fields, str]] = {}  # seq -> (type, body, sent at)
        self.writer: asyncio.StreamWriter | None = None
        self.logged_on = False
        self.logon_event = asyncio.Event()
        self.connections = 0
        self.stats: Counter[str] = Counter()
        self.last_app = time.monotonic()  # last application message sent, for "is it quiet yet"
        self._last_rx = self._last_tx = time.monotonic()
        self._test_req_at: float | None = None
        self._resend_pending = False
        self._resend_at = 0.0
        self._replay_seen: int | None = None  # highest replayed number seen while waiting

    # ------------------------------------------------------------------ sending

    def send(self, msg_type: str, body: Fields) -> int:
        """Send an application message. It always gets a sequence number and a place in the
        store; it only goes on the wire if the session is logged on right now."""
        self.last_app = time.monotonic()
        return self._emit(msg_type, body, force=False)

    def _emit(self, msg_type: str, body: Fields, *, force: bool) -> int:
        seq = self.out_seq
        self.out_seq += 1
        ts = utc_timestamp()
        self.store[seq] = (msg_type, body, ts)
        if force or self.logged_on:
            self._write(encode(msg_type, self.cfg.sender, self.cfg.target, seq, body, sending_time=ts))
        return seq

    def _write(self, raw: bytes) -> None:
        w = self.writer
        if w is None or w.is_closing():
            return
        w.write(raw)
        self._last_tx = time.monotonic()
        if self.log:
            self.log("OUT", raw)

    def _logout(self, text: str) -> None:
        self.stats["logouts_sent"] += 1
        self._emit("5", [(58, text)], force=True)
        self._close()

    def _close(self) -> None:
        if self.writer is not None:
            self.writer.close()

    # ---------------------------------------------------------------- receiving

    def _on_raw(self, raw: bytes) -> None:
        if self.log:
            self.log("IN", raw)
        m = decode(raw)
        self._last_rx = time.monotonic()
        self._test_req_at = None
        if m.get(49) != self.cfg.target or m.get(56) != self.cfg.sender:
            self.stats["compid_mismatch"] += 1
            self._close()
            return
        if not self.logged_on:
            if m.type == "A":
                self._on_logon(m)
            else:  # includes a Logout sent in reply to our Logon
                self.stats["refused_before_logon"] += 1
                self._close()
            return

        t, seq = m.type, m.seq
        if t == "4" and m.get(123) != "Y":  # SequenceReset in reset mode ignores MsgSeqNum
            self.in_seq = max(self.in_seq, int(m.get(36, "0")))
            return
        if seq > self.in_seq:
            if self.cfg.detect_gaps:
                if t == "2":  # serve their request first, then ask for what we are missing
                    self._serve_resend(int(m.get(7, "1")), int(m.get(16, "0")))
                if (self._resend_pending and m.poss_dup and self.cfg.repair_replay_holes
                        and self._replay_has_hole(seq)):
                    self._resend_pending = False
                    self.stats["replay_holes"] += 1
                self._request_resend()
                return
            self.stats["gaps_ignored"] += 1
            self.in_seq = seq
        elif seq < self.in_seq:
            if not m.poss_dup:
                self._logout(f"MsgSeqNum too low, expecting {self.in_seq} but received {seq}")
                return
            if self.cfg.filter_possdup or t in ADMIN:
                self.stats["possdup_dropped"] += 1
                return
            self.stats["possdup_processed"] += 1
            self._to_app(m)
            return

        # in sequence
        self._resend_pending = False
        self._replay_seen = None
        if t == "4":  # gap fill: "nothing worth resending up to NewSeqNo"
            self.in_seq = max(self.in_seq + 1, int(m.get(36, "0")))
            return
        self.in_seq += 1
        if t == "0" or t == "A":
            pass
        elif t == "1":
            self._emit("0", [(112, m.get(112, ""))], force=True)
        elif t == "2":
            self._serve_resend(int(m.get(7, "1")), int(m.get(16, "0")))
        elif t == "3":
            self.stats["session_rejects"] += 1
        elif t == "5":
            self._emit("5", [], force=True)
            self._close()
        else:
            self._to_app(m)

    def _on_logon(self, m: Msg) -> None:
        seq = m.seq
        if seq < self.in_seq and not m.poss_dup:
            self._logout(f"MsgSeqNum too low, expecting {self.in_seq} but received {seq}")
            return
        self.logged_on = True
        self.stats["logons"] += 1
        if not self.cfg.initiator:
            self._emit("A", [(98, "0"), (108, str(self.cfg.heartbeat))], force=True)
        if seq > self.in_seq:
            if self.cfg.detect_gaps:
                self._request_resend()
            else:
                self.stats["gaps_ignored"] += 1
                self.in_seq = seq + 1
        else:
            self.in_seq += 1
        self.logon_event.set()

    def _to_app(self, m: Msg) -> None:
        try:
            self.app.on_app(m)
        except Exception:  # an application bug must not take the session down with it
            self.stats["app_errors"] += 1

    # ------------------------------------------------------------ gap recovery

    def _request_resend(self) -> None:
        """Ask for everything from the first missing number onward (EndSeqNo 0 = "to the end").
        Later messages that arrive before the replay starts are dropped: they are part of the
        range just asked for, so they will come again."""
        if self._resend_pending:
            return
        self._resend_pending = True
        self._resend_at = time.monotonic()
        self.stats["resend_requests"] += 1
        self._emit("2", [(7, str(self.in_seq)), (16, "0")], force=True)

    def _replay_has_hole(self, seq: int) -> bool:
        """While waiting for a replay, a replayed message that is ahead of the one we need
        means the replay itself lost a message: waiting longer will not bring it. A replay
        arrives in ascending order, so this is true for the first such message, and again
        only when the numbers start over (a fresh replay that has the same hole)."""
        seen, self._replay_seen = self._replay_seen, seq
        return seen is None or seq <= seen

    def _serve_resend(self, begin: int, end: int) -> None:
        """Replay stored messages begin..end with their original sequence numbers and PossDup=Y.
        Session-level messages (heartbeats, logons) are not replayed; a run of them is covered
        by one SequenceReset-GapFill that tells the other side to skip ahead."""
        last = self.out_seq - 1
        if end == 0 or end > last:
            end = last
        self.stats["resend_served"] += 1
        gap_from: int | None = None
        for seq in range(begin, end + 1):
            rec = self.store.get(seq)
            if rec is None or rec[0] in ADMIN or not self.cfg.replay_on_resend:
                if gap_from is None:
                    gap_from = seq
                continue
            if gap_from is not None:
                self._gap_fill(gap_from, seq)
                gap_from = None
            msg_type, body, sent_at = rec
            self.stats["resent"] += 1
            self.last_app = time.monotonic()
            self._write(encode(msg_type, self.cfg.sender, self.cfg.target, seq, body,
                               sending_time=utc_timestamp(), poss_dup=True, orig_sending_time=sent_at))
        if gap_from is not None:
            self._gap_fill(gap_from, end + 1)

    def _gap_fill(self, seq: int, new_seq: int) -> None:
        self.stats["gap_fills"] += 1
        self._write(encode("4", self.cfg.sender, self.cfg.target, seq, [(123, "Y"), (36, str(new_seq))],
                           sending_time=utc_timestamp(), poss_dup=True))

    def replay(self, begin: int, end: int) -> None:
        """Resend a range nobody asked for. Some counterparties do this after a failover."""
        self._serve_resend(begin, end)

    # --------------------------------------------------------------- connection

    def in_sync_with(self, other: "Session") -> bool:
        return (self.logged_on and other.logged_on
                and self.in_seq == other.out_seq and other.in_seq == self.out_seq)

    async def run_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Drive the session over one TCP connection until that connection ends."""
        if self.writer is not None:  # a newer connection replaces a stale one
            self.writer.transport.abort()
        if self.cfg.initiator and self.connections and not self.cfg.keep_seq_on_reconnect:
            self.out_seq = self.in_seq = 1
            self.store.clear()
        self.connections += 1
        self.writer = writer
        self.logged_on = False
        self.logon_event.clear()
        self._resend_pending = False
        self._replay_seen = None
        self._test_req_at = None
        self._last_rx = self._last_tx = time.monotonic()
        framer = Framer()
        if self.cfg.initiator:
            self._emit("A", [(98, "0"), (108, str(self.cfg.heartbeat))], force=True)
        timer = asyncio.create_task(self._timer(writer))
        try:
            while self.writer is writer:
                data = await reader.read(8192)
                if not data:
                    break
                seen = framer.garbled
                for raw in framer.feed(data):
                    if self.writer is not writer:
                        break
                    self._on_raw(raw)
                self.stats["garbled"] += framer.garbled - seen
        except (ConnectionError, OSError):
            pass
        finally:
            timer.cancel()
            if self.writer is writer:
                self.writer = None
                self.logged_on = False
            writer.close()

    async def _timer(self, writer: asyncio.StreamWriter) -> None:
        hb = self.cfg.hb
        while self.writer is writer:
            await asyncio.sleep(hb / 5)
            if self.writer is not writer:
                return
            now = time.monotonic()
            if self.logged_on and now - self._last_tx >= hb:
                self._emit("0", [], force=True)
            if self.cfg.watchdog:
                if self._test_req_at is None:
                    if now - self._last_rx > 1.2 * hb:  # too quiet: ask "are you there?"
                        if self.logged_on:
                            self._emit("1", [(112, f"T{self.out_seq}")], force=True)
                        self._test_req_at = now
                elif now - self._test_req_at > hb:  # no answer: the link is dead, drop it
                    self.stats["watchdog_disconnects"] += 1
                    writer.transport.abort()
                    return
            if self._resend_pending and now - self._resend_at > 2 * hb:
                self._resend_pending = False  # the request itself may have been lost; allow another


async def run_initiator(session: Session, host: str, port: int, reconnect_delay: float = 0.05) -> None:
    """Connect, run the session, and reconnect whenever the connection ends."""
    while True:
        try:
            reader, writer = await asyncio.open_connection(host, port)
        except OSError:
            await asyncio.sleep(reconnect_delay)
            continue
        await session.run_connection(reader, writer)
        await asyncio.sleep(reconnect_delay)
