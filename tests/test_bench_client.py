import pytest

from bench.client import Assembler


def ev(event, page, lw, window):
    return {"event": event, "page": page, "low_watermark": lw, "window": window}


def pages(out):
    return [e["page"] for e in out]


def test_assembler_orders_out_of_order_stream():
    a = Assembler(3)
    assert a.feed({"event": "job.accepted", "seq": 0, "total_pages": 3}) == []
    assert a.feed(ev("page.layout", 1, 0, [1, 1])) == []  # layout is not terminal
    assert pages(a.feed(ev("page.final", 3, 0, [1, 3]))) == []
    assert pages(a.feed(ev("page.final", 1, 1, [2, 3]))) == [1]
    assert pages(a.feed(ev("page.failed", 2, 3, [4, 3]))) == [2, 3]
    assert a.feed({"event": "job.completed", "low_watermark": 3, "window": [4, 3]}) == []
    assert a.max_buffered == 1 and a.done


def test_assembler_rejects_buffer_outside_window():
    a = Assembler(5)
    with pytest.raises(AssertionError):
        a.feed(ev("page.final", 4, 0, [1, 3]))  # page 4 cannot be buffered when the server says seen = 3


def test_assembler_rejects_watermark_past_missing_page():
    a = Assembler(3)
    with pytest.raises(AssertionError):
        a.feed(ev("page.final", 2, 2, [3, 2]))  # watermark claims page 1 final, but it never arrived
