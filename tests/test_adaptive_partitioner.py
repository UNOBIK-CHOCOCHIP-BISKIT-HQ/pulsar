from pulsar_lab.capstone.adaptive_partitioner import AdaptiveKeyPartitioner


def test_choose_key_before_adaptation():
    p = AdaptiveKeyPartitioner(min_messages_for_adaptation=10)
    for _ in range(5):
        d = p.choose_key(base_key="customer-1", event_id="abc")
    assert d.chosen_key == "customer-1"
    assert not d.is_hot


def test_hot_key_detection():
    p = AdaptiveKeyPartitioner(window_size=50, min_messages_for_adaptation=10, hot_key_threshold=0.20, max_shards=4)
    for i in range(40):
        p.choose_key(base_key="customer-1", event_id=f"id-{i}")
    d = p.choose_key(base_key="customer-1", event_id="final")
    assert d.is_hot
    assert "hot" in d.chosen_key


def test_shard_count_scaling():
    p = AdaptiveKeyPartitioner(max_shards=8)
    assert p._shard_count(0.0) == 1
    assert p._shard_count(0.5) >= 2
    assert p._shard_count(1.0) == 8


def test_hot_key_snapshot_sorted():
    p = AdaptiveKeyPartitioner(window_size=100, min_messages_for_adaptation=10, hot_key_threshold=0.10)
    for i in range(80):
        p.choose_key(base_key="hot-key", event_id=f"id-{i}")
    for i in range(20):
        p.choose_key(base_key="cold-key", event_id=f"cold-{i}")
    snap = p.hot_key_snapshot()
    assert len(snap) > 0
    ratios = [item["ratio"] for item in snap]
    assert ratios == sorted(ratios, reverse=True)


def test_window_eviction():
    p = AdaptiveKeyPartitioner(window_size=10, min_messages_for_adaptation=5)
    for i in range(20):
        p.choose_key(base_key=f"key-{i}", event_id=f"id-{i}")
    assert len(p._window) == 10
