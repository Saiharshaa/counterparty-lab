import random

from cplab.fix import Framer, decode, encode, pretty


def msg(seq, body=((58, "hello"),), t="8"):
    return encode(t, "A", "B", seq, list(body), sending_time="20270104-14:30:00.000")


def test_known_wire_bytes():
    raw = encode("0", "CLIENT", "BROKER", 7, [], sending_time="20270104-14:30:00.000")
    assert raw == b"8=FIX.4.4\x019=55\x0135=0\x0149=CLIENT\x0156=BROKER\x0134=7\x0152=20270104-14:30:00.000\x0110=072\x01"
    body = raw[raw.index(b"35="): raw.index(b"10=")]
    assert len(body) == 55  # BodyLength counts from after tag 9 up to the checksum field
    assert sum(raw[: raw.index(b"10=")]) % 256 == 72


def test_round_trip_and_possdup_header():
    raw = encode("8", "A", "B", 12, [(11, "C1"), (32, "100")], sending_time="t2", poss_dup=True, orig_sending_time="t1")
    m = decode(raw)
    assert (m.type, m.seq, m.poss_dup, m.get(122), m.get(11)) == ("8", 12, True, "t1", "C1")
    assert m.body() == [(11, "C1"), (32, "100")]
    assert "PossDupFlag=Y" in pretty(raw)


def test_framer_survives_any_chunking():
    msgs = [msg(i, [(58, "x" * (i % 40)), (11, f"C{i}")]) for i in range(1, 120)]
    stream = b"".join(msgs)
    for seed in range(200):
        rng, f, out, i = random.Random(seed), Framer(), [], 0
        while i < len(stream):
            n = rng.choice([1, 1, 2, 3, 7, 50, 400])
            out += f.feed(stream[i:i + n])
            i += n
        assert out == msgs and f.garbled == 0


def test_garbled_message_is_dropped_and_neighbours_survive():
    a, b, c = msg(1), msg(2), msg(3)
    bad = b.replace(b"hello", b"hellO")
    f = Framer()
    assert f.feed(a + bad + c) == [a, c]
    assert f.garbled == 1


def test_garbled_message_at_end_of_buffer_does_not_block_the_next():
    f = Framer()
    assert f.feed(msg(1).replace(b"hello", b"jello")) == []
    assert f.feed(msg(2)) == [msg(2)]


def test_corrupt_body_length_recovers_at_next_message():
    a, b, c = msg(1), msg(2), msg(3)
    bad = a.replace(b"9=" + str(len(a) - 7 - len(b"8=FIX.4.4\x019=NN\x01")).encode(), b"9=900", 1)
    assert bad != a
    f = Framer()
    out = f.feed(bad + b + c)
    out += f.feed(b"".join(msg(i) for i in range(4, 30)))  # enough bytes to satisfy the bogus length
    assert out[:2] == [b, c] and len(out) == 28


def test_junk_between_messages_is_skipped():
    f = Framer()
    assert f.feed(b"\x00garbage\r\n" + msg(1) + b"noise" + msg(2)) == [msg(1), msg(2)]
