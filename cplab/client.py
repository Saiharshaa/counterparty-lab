"""The trading-firm side: sends orders and cancels, and keeps its own view of every order.

The order book here is what a firm's order management system holds. At the end of a run it
must agree with the broker's books fill for fill; if it does not, the firm's positions are
wrong and nobody knows yet.
"""
from __future__ import annotations

import asyncio
import random
from collections import Counter
from dataclasses import dataclass

from .broker import REF_PX
from .fix import Msg, utc_timestamp
from .session import Session


@dataclass
class Order:
    cl_ord_id: str
    symbol: str
    side: str
    qty: int
    px: float
    status: str = "PendingNew"
    cum: int = 0
    notional: float = 0.0


class Client:
    def __init__(self, seed: int, *, dedupe_exec_id: bool = True, n_orders: int = 24,
                 gap: float = 0.025) -> None:
        self.seed = seed
        self.dedupe_exec_id = dedupe_exec_id  # apply each ExecID once, however often it arrives
        self.n_orders = n_orders
        self.gap = gap
        self.orders: dict[str, Order] = {}
        self.fills: list[dict] = []           # fills applied to positions, in the order applied
        self.seen_exec: set[str] = set()
        self.alerts: Counter[str] = Counter()
        self.done = False

    # --------------------------------------------------------------- inbound

    def on_app(self, m: Msg) -> None:
        if m.type == "8":
            self._exec_report(m)
        elif m.type == "9":
            self.alerts["cancel_rejected_unknown_order" if m.get(102) == "1" else "cancel_too_late"] += 1

    def _exec_report(self, m: Msg) -> None:
        o = self.orders.get(m.get(41) or m.get(11))
        if o is None:
            self.alerts["execution_for_unknown_order"] += 1
            return
        exec_id = m.get(17)
        if self.dedupe_exec_id:
            if exec_id in self.seen_exec:
                self.alerts["duplicate_execution_ignored"] += 1
                return
            self.seen_exec.add(exec_id)
        kind = m.get(150)
        if kind == "0":
            if o.status == "PendingNew":
                o.status = "New"
        elif kind == "8":
            o.status = "Rejected"
        elif kind == "4":
            o.status = "Canceled"
        elif kind == "F":
            qty, px = int(m.get(32)), float(m.get(31))
            o.cum += qty
            o.notional += qty * px
            o.status = "Filled" if o.cum >= o.qty else "PartiallyFilled"
            self.fills.append({"exec_id": exec_id, "cl_ord_id": o.cl_ord_id, "symbol": o.symbol,
                               "side": o.side, "qty": qty, "px": px})
            if o.cum != int(m.get(14)):  # the broker's running total disagrees with ours
                self.alerts["cum_qty_mismatch"] += 1

    # -------------------------------------------------------------- outbound

    def script(self) -> tuple[list[tuple[str, int]], list[int]]:
        """The whole workload, decided up front from the seed. Returns the main steps,
        ("order", i) and ("cancel", i), and the orders to cancel in a final sweep.
        Cancels are aimed at earlier orders whatever state they are in, so some arrive after
        the order has filled and are refused, as happens on a real desk."""
        rng = random.Random(self.seed)
        steps: list[tuple[str, int]] = []
        cancelled: set[int] = set()
        for i in range(self.n_orders):
            steps.append(("order", i))
            if i >= 2 and rng.random() < 0.3:
                j = rng.randrange(0, i)
                if j not in cancelled:
                    cancelled.add(j)
                    steps.append(("cancel", j))
        return steps, [i for i in range(self.n_orders) if i not in cancelled]

    def _order(self, i: int) -> Order:
        rng = random.Random(f"{self.seed}:order:{i}")
        symbol = rng.choice(sorted(REF_PX))
        side = rng.choice("12")
        qty = rng.choice([100, 200, 300, 500, 1000])
        passive = rng.random() < 0.2
        away = 0.99 if (side == "1") == passive else 1.01  # passive buys below, passive sells above
        return Order(f"C{self.seed}-{i:03d}", symbol, side, qty, round(REF_PX[symbol] * away, 2))

    async def run_workload(self, session: Session) -> None:
        await session.logon_event.wait()
        rng = random.Random(f"{self.seed}:pace")
        steps, sweep = self.script()
        for kind, i in steps:
            if kind == "order":
                o = self._order(i)
                self.orders[o.cl_ord_id] = o
                session.send("D", [(11, o.cl_ord_id), (55, o.symbol), (54, o.side), (38, str(o.qty)),
                                   (40, "2"), (44, f"{o.px:.2f}"), (59, "0"), (60, utc_timestamp())])
                await asyncio.sleep(self.gap * rng.uniform(0.5, 1.5))
            else:
                self._send_cancel(session, i)
        await asyncio.sleep(self.gap * 4)  # let fills land, then cancel whatever is still open
        for i in sweep:
            self._send_cancel(session, i)
        self.done = True

    def _send_cancel(self, session: Session, i: int) -> None:
        o = self.orders[f"C{self.seed}-{i:03d}"]
        session.send("F", [(11, f"X{self.seed}-{i:03d}"), (41, o.cl_ord_id), (55, o.symbol),
                           (54, o.side), (38, str(o.qty)), (60, utc_timestamp())])
