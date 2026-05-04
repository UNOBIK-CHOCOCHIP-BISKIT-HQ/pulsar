from __future__ import annotations

import json
import logging
import subprocess
import threading
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pulsar

from .admin import PulsarAdmin
from .client import managed_client
from .producer import produce_json_messages

logger = logging.getLogger("pulsar_lab.verify")


def _message_id_order_tuple(msg: pulsar.Message) -> tuple[int, int, int]:
    """Lexicographic tuple for broker-assigned position within a partition (ledger, entry, batch)."""
    mid = msg.message_id()
    batch_index = -1
    try:
        batch_index = int(mid.batch_index())
    except Exception:
        pass
    return (int(mid.ledger_id()), int(mid.entry_id()), batch_index)


def _partition_id(msg: pulsar.Message) -> int:
    try:
        mid = msg.message_id()
        if hasattr(mid, "partition"):
            return int(mid.partition())
    except Exception:
        pass
    try:
        name = msg.topic_name()
        if "-partition-" in name:
            return int(name.rsplit("-partition-", 1)[-1])
    except Exception:
        pass
    return -1


def verify_ordering(
    service_url: str,
    topic: str,
    *,
    subscription: str,
    consumer_name: str,
    consumer_type: str,
    initial_position: str,
    max_messages: int,
    timeout_ms: int,
    sequence_field: str = "sequence",
    ordering_basis: str = "payload",
) -> dict[str, Any]:
    """Consume messages and verify per-partition ordering.

    ``ordering_basis``:
      - ``payload``: monotonic increase of ``sequence_field`` in JSON (producer-assigned).
      - ``message_id``: strict increase of broker-assigned ``MessageId`` (ledger, entry, batch)
        per partition (proposal: sequence assigned at broker, verified at consumer).
    """
    consumer_types: dict[str, pulsar._pulsar.ConsumerType] = {
        "exclusive": pulsar.ConsumerType.Exclusive,
        "shared": pulsar.ConsumerType.Shared,
        "failover": pulsar.ConsumerType.Failover,
        "key_shared": pulsar.ConsumerType.KeyShared,
    }
    initial_positions: dict[str, pulsar._pulsar.InitialPosition] = {
        "latest": pulsar.InitialPosition.Latest,
        "earliest": pulsar.InitialPosition.Earliest,
    }

    if ordering_basis not in ("payload", "message_id"):
        raise ValueError("ordering_basis must be 'payload' or 'message_id'")

    per_partition_last_seq: dict[int, int] = {}
    per_partition_last_mid: dict[int, tuple[int, int, int]] = {}
    violations: list[dict[str, Any]] = []
    consumed = 0

    with managed_client(service_url) as client:
        consumer = client.subscribe(
            topic=topic,
            subscription_name=subscription,
            consumer_name=consumer_name,
            consumer_type=consumer_types[consumer_type],
            initial_position=initial_positions[initial_position],
        )

        while consumed < max_messages:
            try:
                msg = consumer.receive(timeout_millis=timeout_ms)
            except pulsar.Timeout:
                break

            consumed += 1
            pid = _partition_id(msg)
            payload_raw = msg.data().decode("utf-8")
            try:
                payload = json.loads(payload_raw)
            except json.JSONDecodeError:
                payload = {"raw": payload_raw}

            if ordering_basis == "message_id":
                mid_t = _message_id_order_tuple(msg)
                last_mid = per_partition_last_mid.get(pid)
                if last_mid is not None and mid_t <= last_mid:
                    violations.append(
                        {
                            "partition": pid,
                            "message_id": str(msg.message_id()),
                            "broker_position": list(mid_t),
                            "previous_broker_position": list(last_mid),
                        }
                    )
                per_partition_last_mid[pid] = mid_t
            else:
                seq_val: int | None = None
                if isinstance(payload, dict) and sequence_field in payload:
                    try:
                        seq_val = int(payload[sequence_field])
                    except Exception:
                        seq_val = None

                if seq_val is not None:
                    last = per_partition_last_seq.get(pid)
                    if last is not None and seq_val <= last:
                        violations.append(
                            {
                                "partition": pid,
                                "message_id": str(msg.message_id()),
                                "sequence": seq_val,
                                "previous_sequence": last,
                            }
                        )
                    per_partition_last_seq[pid] = seq_val

            consumer.acknowledge(msg)

    partitions_seen = sorted(
        set(per_partition_last_seq.keys()) | set(per_partition_last_mid.keys())
    )
    return {
        "consumed": consumed,
        "partitions_seen": partitions_seen,
        "sequence_field": sequence_field,
        "ordering_basis": ordering_basis,
        "violations": violations,
        "ok": len(violations) == 0,
    }


@dataclass(frozen=True)
class FanOutResult:
    subscription: str
    consumed: int


def fan_out_demo(
    service_url: str,
    topic: str,
    *,
    consumer_count: int,
    message_count: int,
    timeout_ms: int,
    base_subscription: str = "fan-out-sub",
) -> dict[str, Any]:
    """Demonstrate fan-out by using distinct subscriptions per consumer."""
    run_id = uuid4().hex[:8]
    subscriptions = [f"{base_subscription}-{run_id}-{i+1}" for i in range(consumer_count)]

    results: list[FanOutResult] = []
    errors: list[str] = []

    ready = threading.Barrier(consumer_count + 1)

    def _consume(sub: str) -> None:
        try:
            msgs = _consume_n(
                service_url=service_url,
                topic=topic,
                subscription=sub,
                consumer_name=f"fanout-{sub}",
                max_messages=message_count,
                timeout_ms=timeout_ms,
                initial_position="latest",
                ready_barrier=ready,
            )
            results.append(FanOutResult(subscription=sub, consumed=len(msgs)))
        except Exception as exc:
            errors.append(f"{sub}: {exc}")

    threads = [threading.Thread(target=_consume, args=(sub,), daemon=True) for sub in subscriptions]
    for t in threads:
        t.start()

    # Wait until all consumers have subscribed before producing (avoid dropping messages on late subscribers).
    try:
        ready.wait(timeout=10.0)
    except threading.BrokenBarrierError:
        # Some consumers failed before subscribing; proceed to produce anyway so we can report errors.
        logger.warning("Fan-out barrier broken before produce; continuing to collect errors")

    produced = produce_json_messages(
        service_url=service_url,
        topic=topic,
        count=message_count,
        interval_ms=0,
        key_space=8,
        compression="lz4",
        batching_enabled=True,
    )

    for t in threads:
        t.join()

    results_sorted = sorted(results, key=lambda r: r.subscription)
    ok = not errors and all(r.consumed == message_count for r in results_sorted)
    return {
        "run_id": run_id,
        "topic": topic,
        "produced": len(produced),
        "expected_per_consumer": message_count,
        "results": [{"subscription": r.subscription, "consumed": r.consumed} for r in results_sorted],
        "errors": errors,
        "ok": ok,
    }


def _consume_n(
    service_url: str,
    topic: str,
    *,
    subscription: str,
    consumer_name: str,
    max_messages: int,
    timeout_ms: int,
    initial_position: str = "latest",
    ready_barrier: threading.Barrier | None = None,
) -> list[dict[str, Any]]:
    consumed: list[dict[str, Any]] = []
    with managed_client(service_url) as client:
        positions: dict[str, pulsar._pulsar.InitialPosition] = {
            "latest": pulsar.InitialPosition.Latest,
            "earliest": pulsar.InitialPosition.Earliest,
        }
        consumer = client.subscribe(
            topic=topic,
            subscription_name=subscription,
            consumer_name=consumer_name,
            consumer_type=pulsar.ConsumerType.Shared,
            initial_position=positions[initial_position],
        )
        if ready_barrier is not None:
            try:
                ready_barrier.wait(timeout=10.0)
            except threading.BrokenBarrierError:
                pass
        while len(consumed) < max_messages:
            try:
                msg = consumer.receive(timeout_millis=timeout_ms)
            except pulsar.Timeout:
                break
            payload_raw = msg.data().decode("utf-8")
            try:
                payload = json.loads(payload_raw)
            except json.JSONDecodeError:
                payload = {"raw": payload_raw}
            consumed.append({"message_id": str(msg.message_id()), "payload": payload})
            consumer.acknowledge(msg)
    return consumed


def durable_subscription_demo(
    service_url: str,
    topic: str,
    *,
    subscription: str,
    first_batch: int,
    first_consume: int,
    second_batch: int,
    timeout_ms: int,
) -> dict[str, Any]:
    """Show that subscription cursor is durable across consumer restarts."""
    if first_consume > first_batch:
        raise ValueError("first_consume cannot exceed first_batch")

    produced_1 = produce_json_messages(
        service_url=service_url,
        topic=topic,
        count=first_batch,
        interval_ms=0,
        key_space=8,
        compression="lz4",
        batching_enabled=True,
    )

    consumed_1 = _consume_n(
        service_url=service_url,
        topic=topic,
        subscription=subscription,
        consumer_name=f"durable-1-{subscription}",
        max_messages=first_consume,
        timeout_ms=timeout_ms,
        initial_position="earliest",
    )

    produced_2 = produce_json_messages(
        service_url=service_url,
        topic=topic,
        count=second_batch,
        interval_ms=0,
        key_space=8,
        compression="lz4",
        batching_enabled=True,
    )

    expected_remaining = (first_batch - len(consumed_1)) + second_batch
    consumed_2 = _consume_n(
        service_url=service_url,
        topic=topic,
        subscription=subscription,
        consumer_name=f"durable-2-{subscription}",
        max_messages=expected_remaining,
        timeout_ms=timeout_ms,
        initial_position="earliest",
    )

    ok = len(consumed_2) == expected_remaining
    return {
        "topic": topic,
        "subscription": subscription,
        "produced_first": len(produced_1),
        "consumed_first": len(consumed_1),
        "produced_second": len(produced_2),
        "expected_remaining": expected_remaining,
        "consumed_after_restart": len(consumed_2),
        "ok": ok,
    }


def load_balance_demo(
    service_url: str,
    topic: str,
    *,
    consumer_count: int,
    message_count: int,
    timeout_ms: int,
    overall_timeout_ms: int = 20000,
    base_subscription: str = "load-balance-sub",
) -> dict[str, Any]:
    """Demonstrate load distribution by running competing consumers on a shared subscription."""
    if consumer_count <= 0:
        raise ValueError("consumer_count must be >= 1")
    if message_count <= 0:
        raise ValueError("message_count must be >= 1")

    run_id = uuid4().hex[:8]
    subscription = f"{base_subscription}-{run_id}"
    consumer_names = [f"loadbal-{run_id}-{i+1}" for i in range(consumer_count)]

    ready = threading.Barrier(consumer_count + 1)
    done = threading.Event()
    deadline = time.monotonic() + (overall_timeout_ms / 1000.0)

    lock = threading.Lock()
    unique_message_ids: set[str] = set()
    duplicate_message_ids: list[str] = []
    partitions_by_consumer: dict[str, set[int]] = defaultdict(set)
    consumed_by_consumer: dict[str, int] = defaultdict(int)
    errors: list[str] = []

    def _worker(consumer_name: str) -> None:
        try:
            with managed_client(service_url) as client:
                consumer = client.subscribe(
                    topic=topic,
                    subscription_name=subscription,
                    consumer_name=consumer_name,
                    consumer_type=pulsar.ConsumerType.Shared,
                    initial_position=pulsar.InitialPosition.Latest,
                )
                try:
                    ready.wait(timeout=10.0)
                except threading.BrokenBarrierError:
                    errors.append(f"{consumer_name}: subscribe barrier broken")
                    return

                while not done.is_set() and time.monotonic() < deadline:
                    try:
                        msg = consumer.receive(timeout_millis=timeout_ms)
                    except pulsar.Timeout:
                        continue
                    except Exception as exc:
                        errors.append(f"{consumer_name}: receive failed: {exc}")
                        break

                    mid = str(msg.message_id())
                    pid = _partition_id(msg)

                    with lock:
                        if mid in unique_message_ids:
                            duplicate_message_ids.append(mid)
                        else:
                            unique_message_ids.add(mid)
                            consumed_by_consumer[consumer_name] += 1
                            partitions_by_consumer[consumer_name].add(pid)
                            if len(unique_message_ids) >= message_count:
                                done.set()

                    consumer.acknowledge(msg)
        except Exception as exc:
            errors.append(f"{consumer_name}: {exc}")

    threads = [threading.Thread(target=_worker, args=(name,), daemon=True) for name in consumer_names]
    for t in threads:
        t.start()

    try:
        ready.wait(timeout=10.0)
    except threading.BrokenBarrierError:
        logger.warning("Load-balance barrier broken before produce; continuing to collect errors")

    produced = produce_json_messages(
        service_url=service_url,
        topic=topic,
        count=message_count,
        interval_ms=0,
        key_space=32,
        compression="lz4",
        batching_enabled=True,
    )

    for t in threads:
        t.join(timeout=max(0.0, deadline - time.monotonic()))

    results = [
        {
            "consumer": name,
            "consumed": int(consumed_by_consumer.get(name, 0)),
            "partitions_seen": sorted(partitions_by_consumer.get(name, set())),
        }
        for name in consumer_names
    ]

    ok = (
        not errors
        and len(duplicate_message_ids) == 0
        and len(unique_message_ids) == message_count
        and all(r["consumed"] >= 0 for r in results)
    )

    return {
        "run_id": run_id,
        "topic": topic,
        "subscription": subscription,
        "consumer_count": consumer_count,
        "produced": len(produced),
        "expected_total": message_count,
        "unique_consumed_total": len(unique_message_ids),
        "duplicates": duplicate_message_ids,
        "results": results,
        "errors": errors,
        "ok": ok,
    }


def _docker_restart(container_name: str) -> str | None:
    try:
        subprocess.run(
            ["docker", "restart", container_name],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        return None
    except FileNotFoundError:
        return "docker executable not found on PATH"
    except subprocess.CalledProcessError as exc:
        msg = (exc.stderr or "").strip()
        return msg or f"docker restart failed (exit={exc.returncode})"


def _wait_for_admin_health(admin: PulsarAdmin, *, timeout_seconds: float) -> bool:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            if admin.healthcheck():
                return True
        except Exception:
            pass
        time.sleep(1.0)
    return False


def persistence_demo(
    service_url: str,
    *,
    admin_url: str,
    cluster: str,
    tenant: str,
    namespace: str,
    count: int,
    timeout_ms: int,
    container_name: str = "pulsar-standalone",
    topic_prefix: str = "persistence-demo",
    health_timeout_seconds: float = 45.0,
    restart_sleep_seconds: float = 3.0,
) -> dict[str, Any]:
    """Produce → restart broker → consume; verifies messages persist across restart."""
    run_id = uuid4().hex[:8]
    topic_short = f"{topic_prefix}-{run_id}"
    topic = f"persistent://{tenant}/{namespace}/{topic_short}"
    subscription = f"persistence-sub-{run_id}"

    errors: list[str] = []

    admin = PulsarAdmin(admin_url=admin_url, cluster=cluster)
    try:
        admin.bootstrap(tenant=tenant, namespace=namespace, topic=topic_short, partitions=1)
    except Exception as exc:
        errors.append(f"bootstrap failed: {exc}")
        return {"run_id": run_id, "topic": topic, "subscription": subscription, "errors": errors, "ok": False}

    produced = produce_json_messages(
        service_url=service_url,
        topic=topic,
        count=count,
        interval_ms=0,
        key_space=8,
        compression="lz4",
        batching_enabled=True,
    )

    restart_err = _docker_restart(container_name)
    if restart_err:
        errors.append(restart_err)
        return {
            "run_id": run_id,
            "topic": topic,
            "subscription": subscription,
            "produced": len(produced),
            "consumed": 0,
            "errors": errors,
            "ok": False,
        }

    time.sleep(max(0.0, restart_sleep_seconds))

    if not _wait_for_admin_health(admin, timeout_seconds=health_timeout_seconds):
        errors.append("broker did not become healthy after restart")
        return {
            "run_id": run_id,
            "topic": topic,
            "subscription": subscription,
            "produced": len(produced),
            "consumed": 0,
            "errors": errors,
            "ok": False,
        }

    consumed = _consume_n(
        service_url=service_url,
        topic=topic,
        subscription=subscription,
        consumer_name=f"persistence-{run_id}",
        max_messages=count,
        timeout_ms=timeout_ms,
        initial_position="earliest",
    )

    ok = not errors and len(consumed) == count
    return {
        "run_id": run_id,
        "topic": topic,
        "subscription": subscription,
        "produced": len(produced),
        "expected": count,
        "consumed": len(consumed),
        "errors": errors,
        "ok": ok,
    }


def fault_tolerance_demo(
    service_url: str,
    *,
    admin_url: str,
    cluster: str,
    tenant: str,
    namespace: str,
    first_batch: int,
    first_consume: int,
    second_batch: int,
    timeout_ms: int,
    container_name: str = "pulsar-standalone",
    topic_prefix: str = "fault-tolerance-demo",
    health_timeout_seconds: float = 45.0,
    restart_sleep_seconds: float = 3.0,
) -> dict[str, Any]:
    """Verify resume after broker restart using a durable subscription cursor."""
    if first_consume > first_batch:
        raise ValueError("first_consume cannot exceed first_batch")

    run_id = uuid4().hex[:8]
    topic_short = f"{topic_prefix}-{run_id}"
    topic = f"persistent://{tenant}/{namespace}/{topic_short}"
    subscription = f"fault-sub-{run_id}"

    errors: list[str] = []

    admin = PulsarAdmin(admin_url=admin_url, cluster=cluster)
    try:
        admin.bootstrap(tenant=tenant, namespace=namespace, topic=topic_short, partitions=1)
    except Exception as exc:
        errors.append(f"bootstrap failed: {exc}")
        return {"run_id": run_id, "topic": topic, "subscription": subscription, "errors": errors, "ok": False}

    produced_1 = produce_json_messages(
        service_url=service_url,
        topic=topic,
        count=first_batch,
        interval_ms=0,
        key_space=8,
        compression="lz4",
        batching_enabled=True,
    )

    consumed_1 = _consume_n(
        service_url=service_url,
        topic=topic,
        subscription=subscription,
        consumer_name=f"fault-1-{run_id}",
        max_messages=first_consume,
        timeout_ms=timeout_ms,
        initial_position="earliest",
    )

    restart_err = _docker_restart(container_name)
    if restart_err:
        errors.append(restart_err)
        return {
            "run_id": run_id,
            "topic": topic,
            "subscription": subscription,
            "produced_total": len(produced_1),
            "errors": errors,
            "ok": False,
        }

    time.sleep(max(0.0, restart_sleep_seconds))

    if not _wait_for_admin_health(admin, timeout_seconds=health_timeout_seconds):
        errors.append("broker did not become healthy after restart")
        return {
            "run_id": run_id,
            "topic": topic,
            "subscription": subscription,
            "produced_total": len(produced_1),
            "errors": errors,
            "ok": False,
        }

    produced_2 = produce_json_messages(
        service_url=service_url,
        topic=topic,
        count=second_batch,
        interval_ms=0,
        key_space=8,
        compression="lz4",
        batching_enabled=True,
    )

    expected_remaining = (first_batch - len(consumed_1)) + second_batch
    consumed_2 = _consume_n(
        service_url=service_url,
        topic=topic,
        subscription=subscription,
        consumer_name=f"fault-2-{run_id}",
        max_messages=expected_remaining,
        timeout_ms=timeout_ms,
        initial_position="earliest",
    )

    ids_1 = {m["message_id"] for m in consumed_1}
    ids_2 = {m["message_id"] for m in consumed_2}
    overlap = sorted(ids_1.intersection(ids_2))
    unique_total = len(ids_1.union(ids_2))
    expected_unique_total = first_batch + second_batch

    ok = (
        not errors
        and len(consumed_2) == expected_remaining
        and unique_total == expected_unique_total
        and len(overlap) == 0
    )

    return {
        "run_id": run_id,
        "topic": topic,
        "subscription": subscription,
        "produced_first": len(produced_1),
        "consumed_first": len(consumed_1),
        "produced_second": len(produced_2),
        "expected_remaining": expected_remaining,
        "consumed_after_restart": len(consumed_2),
        "expected_unique_total": expected_unique_total,
        "unique_total": unique_total,
        "overlap_message_ids": overlap[:10],
        "errors": errors,
        "ok": ok,
    }


def retention_policy_demo(
    *,
    admin_url: str,
    cluster: str,
    tenant: str,
    namespace: str,
    time_minutes: int,
    size_mb: int,
) -> dict[str, Any]:
    """Configure time- and size-based retention on a namespace and confirm via GET.

    Storage-tier enforcement and segment expiry are handled by Apache Pulsar; this
    validates the admin round-trip for the proposal retention deliverable.
    """
    errors: list[str] = []
    admin = PulsarAdmin(admin_url=admin_url, cluster=cluster)
    try:
        admin.ensure_tenant(tenant)
        admin.ensure_namespace(tenant, namespace)
    except Exception as exc:
        errors.append(f"ensure tenant/namespace: {exc}")
        return {
            "tenant": tenant,
            "namespace": namespace,
            "requested": {"retentionTimeInMinutes": time_minutes, "retentionSizeInMB": size_mb},
            "errors": errors,
            "ok": False,
        }

    try:
        admin.set_namespace_retention(
            tenant, namespace, time_minutes=time_minutes, size_mb=size_mb
        )
    except Exception as exc:
        errors.append(f"set retention: {exc}")
        return {
            "tenant": tenant,
            "namespace": namespace,
            "requested": {"retentionTimeInMinutes": time_minutes, "retentionSizeInMB": size_mb},
            "errors": errors,
            "ok": False,
        }

    try:
        got = admin.get_namespace_retention(tenant, namespace)
    except Exception as exc:
        errors.append(f"get retention: {exc}")
        return {
            "tenant": tenant,
            "namespace": namespace,
            "requested": {"retentionTimeInMinutes": time_minutes, "retentionSizeInMB": size_mb},
            "errors": errors,
            "ok": False,
        }

    if got is None:
        errors.append("get retention returned no policy payload")
        ok = False
    else:
        ok = (
            int(got.get("retentionTimeInMinutes", -999)) == int(time_minutes)
            and int(got.get("retentionSizeInMB", -999)) == int(size_mb)
        )
        if not ok:
            errors.append(f"read-back mismatch: expected {time_minutes}/{size_mb} got {got}")

    return {
        "tenant": tenant,
        "namespace": namespace,
        "requested": {"retentionTimeInMinutes": time_minutes, "retentionSizeInMB": size_mb},
        "retention": got,
        "errors": errors,
        "ok": ok and not errors,
    }
