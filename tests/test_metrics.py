import time
from pulsar_lab.metrics import SessionMetrics


def test_record_sent():
    m = SessionMetrics()
    m.record_sent(b"hello", 5.0)
    assert m.messages_sent == 1
    assert m.bytes_sent == 5
    assert m.latencies_ms == [5.0]


def test_record_rejected():
    m = SessionMetrics()
    m.record_rejected()
    assert m.messages_rejected == 1


def test_record_throttled():
    m = SessionMetrics()
    m.record_throttled()
    assert m.messages_throttled == 1


def test_to_dict():
    m = SessionMetrics()
    m.record_sent(b"x" * 100, 10.0)
    m.record_sent(b"x" * 200, 20.0)
    m.record_rejected()
    d = m.to_dict()
    assert d["messages_sent"] == 2
    assert d["bytes_sent"] == 300
    assert d["messages_rejected"] == 1
    assert "p99_latency_ms" in d
    assert "throughput_msgs_s" in d
    assert d["elapsed_s"] >= 0
