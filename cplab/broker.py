"""Broker simulator: the counterparty on the other end of the line.

It accepts orders and cancels, acknowledges them, and fills marketable orders in one to four
pieces spread over a short time. Its books (`execs`) are the truth the client is reconciled
against at the end of a run.

What happens to an order depends only on the seed and the order's ID, not on arrival time,
so the same order meets the same fate whichever client profile sends it.
"""
from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass

from .fix import Msg, utc_timestamp
from .session import Session

REF_PX = {"AAPL": 231.40, "MSFT": 448.10, "NVDA": 139.75, "SPY": 602.30, "TSLA": 352.60}
TERMINAL = {"Filled", "Canceled", "Rejected"}
STATUS_CODE = {"New": "0", "PartiallyFilled": "1", "Filled": "2", "Canceled": "4", "Rejected": "8"}


@dataclass
class BrokerOrder:
    cl_ord_id: str
    order_id: str
    symbol: str
    side: str
    qty: int
    px: float
    cum: int = 0
    notional: float = 0.0
    status: str = "New"


class Broker:
    def __init__(self, seed: int, *, reject_rate: float = 0.1, tick: float = 0.008,
                 quirk: str | None = None, quirk_at: int = 5) -> None:
        self.seed = seed
        self.reject_rate = reject_rate
        self.tick = tick
        self.quirk = quirk          # "duplicate" or "possdup_replay"
        self.quirk_at = quirk_at    # fires on this fill
        self.quirk_fired = False
        self.session: Session | None = None
        self.orders: dict[str, BrokerOrder] = {}
        self.execs: list[dict] = []
        self.fills_sent = 0
        self.pending = 0            # fills scheduled but not yet sent
        self._timers: list[asyncio.TimerHandle] = []
        self._n = 0

    @property
    def busy(self) -> bool:
        return self.pending > 0

    def close(self) -> None:
        for t in self._timers:
            t.cancel()

    def on_app(self, m: Msg) -> None:
        if m.type == "D":
            self._new_order(m)
        elif m.type == "F":
            self._cancel(m)

    # ------------------------------------------------------------------ orders

    def _new_order(self, m: Msg) -> None:
        cl = m.get(11)
        if cl in self.orders:  # same ClOrdID twice: never open a second order for it
            return
        self._n += 1
        o = BrokerOrder(cl, f"O{self._n:05d}", m.get(55), m.get(54), int(m.get(38)), float(m.get(44)))
        self.orders[cl] = o
        rng = random.Random(f"{self.seed}:{cl}")
        if o.symbol not in REF_PX or rng.random() < self.reject_rate:
            o.status = "Rejected"
            self._report(o, "8", text="Rejected by risk check")
            return
        self._report(o, "0")
        ref = REF_PX[o.symbol]
        marketable = o.px >= ref if o.side == "1" else o.px <= ref
        if not marketable:
            return  # rests on the book until cancelled
        pieces = rng.randint(1, 4)
        cuts = sorted(rng.sample(range(1, o.qty // 100), min(pieces - 1, o.qty // 100 - 1))) if o.qty >= 200 else []
        sizes = [(b - a) * 100 for a, b in zip([0] + cuts, cuts + [o.qty // 100])]
        delay = 0.0
        loop = asyncio.get_running_loop()
        for size in sizes:
            delay += self.tick * rng.uniform(0.5, 2.5)
            px = round(ref * (1 + rng.uniform(-0.0005, 0.0005)), 2)
            self.pending += 1
            self._timers.append(loop.call_later(delay, self._fill, o, size, px))

    def _fill(self, o: BrokerOrder, qty: int, px: float) -> None:
        self.pending -= 1
        if o.status in TERMINAL:  # cancelled before this piece traded
            return
        o.cum += qty
        o.notional += qty * px
        o.status = "Filled" if o.cum >= o.qty else "PartiallyFilled"
        body = self._report(o, "F", last_qty=qty, last_px=px)
        self.fills_sent += 1
        if self.quirk and not self.quirk_fired and self.fills_sent == self.quirk_at:
            self.quirk_fired = True
            if self.quirk == "duplicate":      # the same execution again, as a brand-new message
                self.session.send("8", body)
            elif self.quirk == "possdup_replay":  # replay recent history nobody asked for
                last = self.session.out_seq - 1
                self.session.replay(max(1, last - 5), last)

    def _cancel(self, m: Msg) -> None:
        orig = m.get(41)
        o = self.orders.get(orig)
        if o is None or o.status in TERMINAL:
            status = STATUS_CODE[o.status] if o else "8"
            reason = "0" if o else "1"  # 0 = too late to cancel, 1 = unknown order
            self.session.send("9", [(37, o.order_id if o else "NONE"), (11, m.get(11)), (41, orig),
                                    (39, status), (434, "1"), (102, reason)])
            return
        o.status = "Canceled"
        self._report(o, "4", cl_ord_id=m.get(11), orig=orig)

    def _report(self, o: BrokerOrder, exec_type: str, *, last_qty: int = 0, last_px: float = 0.0,
                text: str | None = None, cl_ord_id: str | None = None, orig: str | None = None) -> list:
        exec_id = f"E{self.seed}-{len(self.execs) + 1:05d}"
        self.execs.append({"exec_id": exec_id, "cl_ord_id": o.cl_ord_id, "symbol": o.symbol, "side": o.side,
                           "exec_type": exec_type, "qty": last_qty, "px": last_px})
        avg = o.notional / o.cum if o.cum else 0.0
        body = [(37, o.order_id), (11, cl_ord_id or o.cl_ord_id)]
        if orig:
            body.append((41, orig))
        body += [(17, exec_id), (150, exec_type), (39, STATUS_CODE[o.status]), (55, o.symbol), (54, o.side),
                 (38, str(o.qty)), (32, str(last_qty)), (31, f"{last_px:.2f}"), (14, str(o.cum)),
                 (151, str(0 if o.status in TERMINAL else o.qty - o.cum)), (6, f"{avg:.4f}"),
                 (60, utc_timestamp())]
        if text:
            body.append((58, text))
        self.session.send("8", body)
        return body

    def fills(self) -> list[dict]:
        return [e for e in self.execs if e["exec_type"] == "F"]
