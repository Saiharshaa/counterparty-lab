"""Chaos proxy: sits on the wire between client and broker and breaks things on purpose.

    client  <->  proxy  <->  broker

It reads whole FIX messages, so a fault can be aimed at an exact message ("the 5th fill")
instead of a moment in time. That makes every run repeatable. Each fault fires once.
"""
from __future__ import annotations

import asyncio
import random
import socket
import time

from .fix import Framer, decode

FAULTS = {
    "drop_exec_report": "one fill from the broker never arrives",
    "garbled_exec_report": "one fill arrives with a corrupted byte",
    "drop_during_resend": "a fill is lost, and so is its first replay",
    "disconnect_mid_fills": "the connection drops while fills are in flight; the line is down for a while",
    "client_orders_lost": "three client messages vanish, then the connection drops",
    "silent_stall": "the connection stays open but nothing gets through (half-open TCP)",
    "tcp_fragmentation": "bytes arrive in pieces of 1 to 9 bytes",
    "latency_jitter": "each message is delayed by 0 to 20 ms",
}


class ChaosProxy:
    def __init__(self, upstream_port: int, fault: str | None, *, at: int = 5, seed: int = 0,
                 outage: float = 0.4) -> None:
        self.upstream_port = upstream_port
        self.fault = fault
        self.at = at                # the fault fires on this fill (or this order, for client faults)
        self.outage = outage        # seconds the line stays down after a forced disconnect
        self.rng = random.Random(f"proxy:{seed}")
        self.fired_at: float | None = None
        self.fills_seen = 0
        self.orders_seen = 0
        self._swallow = 0
        self._drop_next_replay = False
        self._down_until = 0.0
        self._server: asyncio.AbstractServer | None = None
        self._writers: list[asyncio.StreamWriter] = []

    async def start(self) -> int:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        return self._server.sockets[0].getsockname()[1]

    async def close(self) -> None:
        if self._server:
            self._server.close()
        for w in self._writers:
            w.transport.abort()

    def _fire(self) -> None:
        self.fired_at = time.monotonic()

    async def _handle(self, c_reader: asyncio.StreamReader, c_writer: asyncio.StreamWriter) -> None:
        wait = self._down_until - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        try:
            b_reader, b_writer = await asyncio.open_connection("127.0.0.1", self.upstream_port)
        except OSError:
            c_writer.transport.abort()
            return
        for w in (c_writer, b_writer):
            self._writers.append(w)
            w.get_extra_info("socket").setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        link = {"blackhole": False}
        await asyncio.gather(self._pump(b_reader, c_writer, b_writer, "to_client", link),
                             self._pump(c_reader, b_writer, c_writer, "to_broker", link),
                             return_exceptions=True)

    async def _pump(self, reader, writer, other_writer, direction: str, link: dict) -> None:
        framer = Framer()
        try:
            while True:
                data = await reader.read(8192)
                if not data:
                    break
                if link["blackhole"]:
                    continue
                if self.fault == "tcp_fragmentation":
                    self.fired_at = self.fired_at or time.monotonic()
                    i = 0
                    while i < len(data):
                        n = self.rng.randint(1, 9)
                        writer.write(data[i:i + n])
                        await writer.drain()
                        await asyncio.sleep(0)
                        i += n
                    continue
                for raw in framer.feed(data):
                    action = self._decide(raw, direction)
                    if action == "drop":
                        continue
                    if action == "kill":
                        self._down_until = time.monotonic() + self.outage
                        writer.transport.abort()
                        other_writer.transport.abort()
                        return
                    if action == "blackhole":
                        link["blackhole"] = True
                        break
                    if action == "garble":
                        i = raw.find(b"\x0117=") + 4
                        raw = raw[:i] + (b"#" if raw[i:i + 1] != b"#" else b"!") + raw[i + 1:]
                    if self.fault == "latency_jitter":
                        self.fired_at = self.fired_at or time.monotonic()
                        await asyncio.sleep(self.rng.uniform(0, 0.02))
                    writer.write(raw)
        except (ConnectionError, OSError):
            pass
        finally:
            if not link["blackhole"]:  # a stalled link gives neither side a clean close
                writer.close()

    def _decide(self, raw: bytes, direction: str) -> str:
        """What to do with one message: pass, drop, kill, blackhole or garble."""
        m = decode(raw)
        if direction == "to_client":
            if m.type == "8" and m.poss_dup and self._drop_next_replay:
                self._drop_next_replay = False
                return "drop"
            if m.type == "8" and m.get(150) == "F" and not m.poss_dup:
                self.fills_seen += 1
                if self.fills_seen == self.at and self.fired_at is None:
                    if self.fault == "drop_exec_report":
                        self._fire()
                        return "drop"
                    if self.fault == "drop_during_resend":
                        self._fire()
                        self._drop_next_replay = True
                        return "drop"
                    if self.fault == "garbled_exec_report":
                        self._fire()
                        return "garble"
                    if self.fault == "disconnect_mid_fills":
                        self._fire()
                        return "kill"
                    if self.fault == "silent_stall":
                        self._fire()
                        return "blackhole"
        elif self.fault == "client_orders_lost":
            if self._swallow:
                self._swallow -= 1
                return "drop" if self._swallow else "kill"
            if m.type == "D" and not m.poss_dup:
                self.orders_seen += 1
                if self.orders_seen == self.at and self.fired_at is None:
                    self._fire()
                    self._swallow = 2
                    return "drop"
        return "pass"
