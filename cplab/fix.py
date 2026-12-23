"""FIX 4.4 wire format: build a message, split a byte stream into messages, read the fields.

A FIX message is a run of `tag=value` pairs, each ended by the byte 0x01 (SOH):

    8=FIX.4.4 | 9=<body length> | 35=<type> | ...fields... | 10=<checksum> |

Tag 9 says how many bytes follow it (up to the checksum field), and tag 10 is the sum of
every byte before it, modulo 256. Those two fields are how a receiver knows where one
message ends and whether it arrived intact.
"""
from __future__ import annotations

from datetime import datetime, timezone

SOH = b"\x01"
Fields = list[tuple[int, str]]

MSG_TYPES = {
    "0": "Heartbeat", "1": "TestRequest", "2": "ResendRequest", "3": "Reject",
    "4": "SequenceReset", "5": "Logout", "A": "Logon", "D": "NewOrderSingle",
    "F": "OrderCancelRequest", "8": "ExecutionReport", "9": "OrderCancelReject",
}
TAGS = {
    6: "AvgPx", 7: "BeginSeqNo", 8: "BeginString", 9: "BodyLength", 10: "CheckSum", 11: "ClOrdID",
    14: "CumQty", 16: "EndSeqNo", 17: "ExecID", 31: "LastPx", 32: "LastQty", 34: "MsgSeqNum",
    35: "MsgType", 36: "NewSeqNo", 37: "OrderID", 38: "OrderQty", 39: "OrdStatus", 40: "OrdType",
    41: "OrigClOrdID", 43: "PossDupFlag", 44: "Price", 49: "SenderCompID", 52: "SendingTime",
    54: "Side", 55: "Symbol", 56: "TargetCompID", 58: "Text", 59: "TimeInForce", 60: "TransactTime",
    98: "EncryptMethod", 102: "CxlRejReason", 108: "HeartBtInt", 112: "TestReqID",
    122: "OrigSendingTime", 123: "GapFillFlag", 150: "ExecType", 151: "LeavesQty",
    434: "CxlRejResponseTo",
}
ENUMS = {
    39: {"0": "New", "1": "PartiallyFilled", "2": "Filled", "4": "Canceled", "8": "Rejected"},
    150: {"0": "New", "4": "Canceled", "8": "Rejected", "F": "Trade"},
    54: {"1": "Buy", "2": "Sell"},
}


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d-%H:%M:%S.%f")[:-3]


class Msg:
    """A decoded message: the fields in wire order, with lookups by tag number."""

    __slots__ = ("fields",)

    def __init__(self, fields: Fields):
        self.fields = fields

    def get(self, tag: int, default: str | None = None) -> str | None:
        for t, v in self.fields:
            if t == tag:
                return v
        return default

    @property
    def type(self) -> str:
        return self.get(35, "")

    @property
    def seq(self) -> int:
        return int(self.get(34, "0"))

    @property
    def poss_dup(self) -> bool:
        return self.get(43) == "Y"

    def body(self) -> Fields:
        """The fields the application set, without the session header and trailer."""
        header = {8, 9, 35, 49, 56, 34, 43, 122, 52, 10}
        return [(t, v) for t, v in self.fields if t not in header]


def encode(msg_type: str, sender: str, target: str, seq: int, body: Fields, *, sending_time: str,
           poss_dup: bool = False, orig_sending_time: str | None = None,
           begin_string: str = "FIX.4.4") -> bytes:
    head: Fields = [(35, msg_type), (49, sender), (56, target), (34, str(seq))]
    if poss_dup:
        head += [(43, "Y"), (122, orig_sending_time or sending_time)]
    head.append((52, sending_time))
    payload = b"".join(f"{t}={v}\x01".encode() for t, v in head + list(body))
    prefix = f"8={begin_string}\x019={len(payload)}\x01".encode()
    checksum = sum(prefix + payload) % 256
    return prefix + payload + f"10={checksum:03d}\x01".encode()


def decode(raw: bytes) -> Msg:
    fields: Fields = []
    for part in raw.split(SOH):
        if part:
            tag, _, value = part.partition(b"=")
            fields.append((int(tag), value.decode("latin-1")))
    return Msg(fields)


class Framer:
    """Cuts a TCP byte stream into whole FIX messages.

    TCP delivers bytes, not messages: one read can hold half a message or five of them. The
    framer buffers what it is given and returns only complete messages whose length and
    checksum are right. A message that fails either check is thrown away, as the FIX spec
    says to do with a garbled message; the receiver then sees a gap in sequence numbers and
    asks for it again.
    """

    MAX_BODY = 65536
    START = b"8=FIX"

    def __init__(self) -> None:
        self.buf = bytearray()
        self.garbled = 0

    def feed(self, data: bytes) -> list[bytes]:
        self.buf += data
        out: list[bytes] = []
        while True:
            start = self.buf.find(self.START)
            if start < 0:
                # keep the tail: it could be the first bytes of "8=FIX" split across two reads
                del self.buf[: max(0, len(self.buf) - len(self.START) + 1)]
                break
            if start:
                del self.buf[:start]
            end_begin = self.buf.find(SOH)
            if end_begin < 0:
                if len(self.buf) > 32:
                    self._resync()
                    continue
                break
            if len(self.buf) < end_begin + 3:
                break
            if self.buf[end_begin + 1: end_begin + 3] != b"9=":
                self._resync()
                continue
            end_len = self.buf.find(SOH, end_begin + 1)
            if end_len < 0:
                if len(self.buf) - end_begin > 12:
                    self._resync()
                    continue
                break
            digits = bytes(self.buf[end_begin + 3: end_len])
            if not digits.isdigit() or int(digits) > self.MAX_BODY:
                self._resync()
                continue
            end = end_len + 1 + int(digits) + 7  # 7 bytes of trailer: "10=xxx" + SOH
            if len(self.buf) < end:
                break
            raw = bytes(self.buf[:end])
            trailer = raw[-7:]
            if (trailer[:3] == b"10=" and trailer[6:] == SOH and trailer[3:6].isdigit()
                    and int(trailer[3:6]) == sum(raw[:-7]) % 256):
                out.append(raw)
                del self.buf[:end]
            else:
                self._resync()
        return out

    def _resync(self) -> None:
        """Give up on the message at the front of the buffer and skip to the next one."""
        self.garbled += 1
        nxt = self.buf.find(self.START, 1)
        if nxt < 0:
            del self.buf[: max(1, len(self.buf) - len(self.START) + 1)]
        else:
            del self.buf[:nxt]


def pretty(raw: bytes) -> str:
    """One readable line for a message, with tag names and enum values spelled out."""
    m = decode(raw)
    parts = []
    for tag, value in m.fields:
        if tag in (8, 9, 10, 49, 56, 52, 35, 34, 122, 60):
            continue
        value = ENUMS.get(tag, {}).get(value, value)
        parts.append(f"{TAGS.get(tag, tag)}={value}")
    name = MSG_TYPES.get(m.type, m.type)
    return f"{name:<18} seq={m.seq:<4} " + " ".join(parts)
