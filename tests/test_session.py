"""Session rules tested without sockets: two sessions joined by an in-memory wire."""
from collections import deque
from types import SimpleNamespace

from cplab.fix import Framer, decode, encode
from cplab.session import Session, SessionConfig


class Wire:
    """Stands in for a TCP connection. `lose` decides which messages vanish in transit.
    Messages are queued and delivered one at a time, in order, as a socket would."""

    queue: deque = deque()
    pumping = False

    def __init__(self):
        self.peer = None
        self.lose = lambda m: False
        self.closed = False
        self.sent = []
        self.framer = Framer()
        self.transport = SimpleNamespace(abort=self.close)

    def write(self, raw):
        for one in self.framer.feed(raw):
            m = decode(one)
            self.sent.append(m)
            if not self.lose(m) and not self.closed:
                Wire.queue.append((self, one))
        if Wire.pumping:
            return
        Wire.pumping = True
        try:
            while Wire.queue:
                wire, one = Wire.queue.popleft()
                if wire.peer.writer is not None and wire.peer.writer.peer.writer is wire:
                    wire.peer._on_raw(one)
        finally:
            Wire.pumping = False

    def is_closing(self):
        return self.closed

    def close(self):
        self.closed = True


class Sink:
    def __init__(self):
        self.got = []

    def on_app(self, m):
        self.got.append(m.get(11))


def pair(**client_flags):
    ca, ba = Sink(), Sink()
    c = Session(SessionConfig("CLIENT", "BROKER", initiator=True, **client_flags), ca)
    b = Session(SessionConfig("BROKER", "CLIENT", initiator=False), ba)
    connect(c, b)
    return c, b, ca, ba


def connect(c, b):
    c.writer, b.writer = Wire(), Wire()
    c.writer.peer, b.writer.peer = b, c
    c.logged_on = b.logged_on = False
    c._emit("A", [(98, "0"), (108, "30")], force=True)


def types(wire):
    return [m.type for m in wire.sent]


def test_logon_handshake_puts_both_sides_in_step():
    c, b, *_ = pair()
    assert c.logged_on and b.logged_on and c.in_sync_with(b)
    assert (c.out_seq, c.in_seq) == (2, 2)


def test_lost_message_is_requested_and_replayed_in_order():
    c, b, ca, _ = pair()
    b.writer.lose = lambda m: m.get(11) == "E2" and not m.poss_dup
    for i in range(1, 5):
        b.send("8", [(11, f"E{i}")])
    assert ca.got == ["E1", "E2", "E3", "E4"]
    assert c.stats["resend_requests"] == 1 and c.in_sync_with(b)
    replayed = [m for m in b.writer.sent if m.poss_dup]
    assert [m.get(11) for m in replayed] == ["E2", "E3"] and all(m.get(122) for m in replayed)


def test_admin_messages_are_gap_filled_not_replayed():
    c, b, ca, _ = pair()
    b.writer.lose = lambda m: m.seq in (2, 3, 4) and not m.poss_dup
    b.send("8", [(11, "E1")])
    b._emit("0", [], force=True)
    b._emit("0", [], force=True)
    b.writer.lose = lambda m: False
    b.send("8", [(11, "E2")])
    assert ca.got == ["E1", "E2"] and c.in_sync_with(b)
    fills = [m for m in b.writer.sent if m.type == "4"]
    assert [(m.seq, m.get(36), m.get(123)) for m in fills] == [(3, "5", "Y")]


def test_messages_sent_while_disconnected_are_recovered_at_logon():
    c, b, ca, ba = pair()
    c.writer.close(), b.writer.close()
    c.writer = b.writer = None
    c.logged_on = b.logged_on = False
    b.send("8", [(11, "E1")])
    c.send("D", [(11, "O1")])
    connect(c, b)
    assert ca.got == ["E1"] and ba.got == ["O1"] and c.in_sync_with(b)


def test_sequence_number_too_low_is_refused():
    c, b, *_ = pair()
    c.out_seq = 1  # as if the client forgot its history
    c._emit("0", [], force=True)
    assert types(b.writer)[-1] == "5" and "too low" in b.writer.sent[-1].get(58)
    assert b.writer.closed


def test_possdup_already_processed_is_dropped():
    c, b, ca, _ = pair()
    b.send("8", [(11, "E1")])
    b.replay(2, 2)
    assert ca.got == ["E1"] and c.stats["possdup_dropped"] == 1


def test_without_the_filter_the_duplicate_reaches_the_application():
    c, b, ca, _ = pair(filter_possdup=False)
    b.send("8", [(11, "E1")])
    b.replay(2, 2)
    assert ca.got == ["E1", "E1"]


def test_without_gap_detection_the_loss_is_silent():
    c, b, ca, _ = pair(detect_gaps=False)
    b.writer.lose = lambda m: m.get(11) == "E2"
    for i in range(1, 4):
        b.send("8", [(11, f"E{i}")])
    assert ca.got == ["E1", "E3"] and c.stats["resend_requests"] == 0 and c.in_sync_with(b)


def test_test_request_is_answered_with_its_id():
    c, b, *_ = pair()
    b._emit("1", [(112, "PING")], force=True)
    assert c.writer.sent[-1].type == "0" and c.writer.sent[-1].get(112) == "PING"


def test_hole_in_the_replay_is_re_requested_once():
    c, b, ca, _ = pair()
    lost = []

    def lose(m):  # lose E2, and lose its first replay as well
        if m.get(11) == "E2" and len(lost) < 2:
            lost.append(m.poss_dup)
            return True
        return False

    b.writer.lose = lose
    for i in range(1, 6):
        b.send("8", [(11, f"E{i}")])
    assert lost == [False, True]
    assert ca.got == ["E1", "E2", "E3", "E4", "E5"] and c.in_sync_with(b)
    assert c.stats["resend_requests"] == 2 and c.stats["replay_holes"] == 1


def test_gap_fill_everything_loses_the_order():
    c, b, _, ba = pair(replay_on_resend=False)
    c.writer.lose = lambda m: m.type == "D"
    c.send("D", [(11, "O1")])
    c.writer.lose = lambda m: False
    c._emit("0", [], force=True)
    assert ba.got == [] and c.in_sync_with(b)  # in step again, and the order is gone
