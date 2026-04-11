import json

import pytest

from pulsar_lab.capstone.events import KeyDecisionEvent
from pulsar_lab.capstone.flight_recorder import FlightRecorder, ReplayOptions, load_recording, replay_recording


def test_record_writes_jsonl(tmp_path):
    p = tmp_path / "flight.jsonl"
    r = FlightRecorder(p)
    r.record(event_type="test.event", stream="topic-a", payload={"key": "val"}, metadata={})
    r.close()
    lines = p.read_text().strip().split("\n")
    assert len(lines) == 1
    event = json.loads(lines[0])
    assert event["event_type"] == "test.event"


def test_load_recording(tmp_path):
    p = tmp_path / "flight.jsonl"
    r = FlightRecorder(p)
    r.record(event_type="e1", stream="s", payload={}, metadata={})
    r.record(event_type="e2", stream="s", payload={}, metadata={})
    r.close()
    events = load_recording(p)
    assert len(events) == 2
    assert events[0]["event_type"] == "e1"


def test_replay_zero_speed_raises(tmp_path):
    p = tmp_path / "flight.jsonl"
    r = FlightRecorder(p)
    r.record(event_type="x", stream="s", payload={}, metadata={})
    r.close()
    with pytest.raises(ValueError, match="speed"):
        replay_recording(p, options=ReplayOptions(speed=0))


def test_replay_max_events(tmp_path):
    p = tmp_path / "flight.jsonl"
    r = FlightRecorder(p)
    for i in range(10):
        r.record(event_type=f"e{i}", stream="s", payload={}, metadata={})
    r.close()
    events = replay_recording(p, options=ReplayOptions(speed=100.0, max_events=3))
    assert len(events) == 3


def test_context_manager(tmp_path):
    p = tmp_path / "flight.jsonl"
    with FlightRecorder(p) as recorder:
        recorder.record(event_type="cm.event", stream="s", payload={}, metadata={})
    events = load_recording(p)
    assert len(events) == 1


def test_typed_event_to_record_dict():
    evt = KeyDecisionEvent(
        timestamp="2024-01-01T00:00:00Z",
        event_type="key.decision",
        stream="topic-a",
        base_key="customer-1",
        chosen_key="customer-1#hot-0",
        is_hot=True,
        hot_ratio=0.35,
    )
    d = evt.to_record_dict()
    assert d["event_type"] == "key.decision"
    assert d["payload"]["base_key"] == "customer-1"
    assert d["metadata"]["is_hot"] is True
