from cplab.recon import positions, reconcile


def fill(i, qty=100, px=10.0, side="1"):
    return {"exec_id": f"E{i}", "cl_ord_id": f"C{i}", "symbol": "AAPL", "side": side, "qty": qty, "px": px}


def test_clean_books_have_no_breaks():
    assert reconcile([fill(1), fill(2)], [fill(2), fill(1)]) == []


def test_each_kind_of_break():
    ours = [fill(1), fill(2), fill(2), fill(4, qty=200), fill(9)]
    theirs = [fill(1), fill(2), fill(3), fill(4, qty=100)]
    kinds = sorted((b["kind"], b["exec_id"]) for b in reconcile(ours, theirs))
    assert kinds == [("booked_twice", "E2"), ("missing_at_client", "E3"), ("terms_differ", "E4"),
                     ("unknown_at_broker", "E9")]


def test_positions_net_buys_against_sells():
    assert positions([fill(1, 300), fill(2, 100, side="2")]) == {"AAPL": 200}
