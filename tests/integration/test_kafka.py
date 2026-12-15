import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime
from time import monotonic
from uuid import UUID, uuid4

import pytest
from confluent_kafka import Consumer, TopicPartition

from sentinel.ingestion.cli import main
from sentinel.ingestion.producer import TELEMETRY_TOPIC, publish_telemetry
from sentinel.simulation.generator import TelemetryEvent, generate_telemetry

pytestmark = pytest.mark.integration
PARTITIONS = (0, 1, 2)
START = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def bootstrap_servers() -> str:
    servers = os.environ.get("SENTINEL_KAFKA_BOOTSTRAP_SERVERS")
    if servers is None:
        pytest.skip("Set SENTINEL_KAFKA_BOOTSTRAP_SERVERS for live Kafka tests")
    assert servers.strip(), "Kafka bootstrap servers must not be blank"
    return servers


@pytest.fixture
def consumer(bootstrap_servers: str) -> Iterator[Consumer]:
    client = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"sentinel-integration-{uuid4()}",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "error",
            "allow.auto.create.topics": False,
        }
    )
    try:
        metadata = client.list_topics(timeout=10)
        topic = metadata.topics.get(TELEMETRY_TOPIC)
        assert topic is not None, "Provision the telemetry topic before testing"
        assert topic.error is None, str(topic.error)
        assert set(topic.partitions) == set(PARTITIONS)
        yield client
    finally:
        client.close()


def _events(run_id: UUID, host: str, count: int) -> list[TelemetryEvent]:
    return list(
        generate_telemetry(
            run_id=run_id,
            host_id=host,
            service="api",
            start=START,
            intervals=count,
            seed=42,
        )
    )


def _watermarks(client: Consumer) -> dict[int, tuple[int, int]]:
    return {
        partition: client.get_watermark_offsets(
            TopicPartition(TELEMETRY_TOPIC, partition), timeout=10, cached=False
        )
        for partition in PARTITIONS
    }


def _verify_records(
    client: Consumer,
    before: dict[int, tuple[int, int]],
    expected: dict[int, list[TelemetryEvent]],
) -> None:
    after = _watermarks(client)
    for partition in PARTITIONS:
        start = before[partition][1]
        low, high = after[partition]
        assert low <= start, f"Retention removed records in partition {partition}"
        assert high - start == len(expected[partition]), (
            f"Unexpected offset increase in partition {partition}: {high - start}"
        )

    client.assign(
        [
            TopicPartition(TELEMETRY_TOPIC, partition, before[partition][1])
            for partition in PARTITIONS
            if expected[partition]
        ]
    )
    received = dict.fromkeys(PARTITIONS, 0)
    seen: set[str] = set()
    deadline = monotonic() + 30.0
    total = sum(len(events) for events in expected.values())

    while len(seen) < total:
        remaining = deadline - monotonic()
        assert remaining > 0, f"Received {len(seen)} of {total} expected events"
        message = client.poll(min(1.0, remaining))
        if message is None:
            continue
        assert message.error() is None, str(message.error())
        assert message.topic() == TELEMETRY_TOPIC
        partition = message.partition()
        assert partition in received
        index = received[partition]
        assert index < len(expected[partition]), "Unexpected extra record"
        assert message.offset() == before[partition][1] + index
        event = expected[partition][index]
        key = json.dumps(
            [event["host_id"], event["service"]], separators=(",", ":")
        ).encode("utf-8")
        payload = json.dumps(event, allow_nan=False, separators=(",", ":")).encode(
            "utf-8"
        )
        assert message.key() == key
        assert message.value() == payload
        assert event["event_id"] not in seen, "Duplicate event identifier"
        seen.add(event["event_id"])
        received[partition] += 1

    assert received == {p: len(expected[p]) for p in PARTITIONS}
    assert _watermarks(client) == after, "Topic changed during verification"


def test_publish_across_partitions(consumer: Consumer, bootstrap_servers: str) -> None:
    run_id = uuid4()
    expected = {
        0: _events(run_id, "host-005", 128),
        1: _events(run_id, "host-003", 128),
        2: _events(run_id, "host-001", 128),
    }
    before = _watermarks(consumer)
    events = (
        event for batch in zip(*expected.values(), strict=True) for event in batch
    )
    report = publish_telemetry(events, bootstrap_servers=bootstrap_servers)
    assert report.enqueued == report.acknowledged == 384
    assert report.failed == report.unconfirmed == 0
    assert report.elapsed_seconds > 0
    assert report.events_per_second == pytest.approx(384 / report.elapsed_seconds)
    _verify_records(consumer, before, expected)


def test_cli_publication(
    consumer: Consumer,
    bootstrap_servers: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    run_id = uuid4()
    count = 1000
    before = _watermarks(consumer)
    exit_code = main(
        [
            "--run-id",
            str(run_id),
            "--start",
            START.isoformat(),
            "--intervals",
            str(count),
            "--host-id",
            "host-003",
            "--bootstrap-servers",
            bootstrap_servers,
        ]
    )
    assert exit_code == 0
    captured = capsys.readouterr()
    assert captured.err == ""
    assert len(captured.out.splitlines()) == 1
    report = json.loads(captured.out)
    assert report["elapsed_seconds"] > 0
    assert report["events_per_second"] == pytest.approx(
        count / report["elapsed_seconds"]
    )
    assert report == {
        "run_id": str(run_id),
        "topic": TELEMETRY_TOPIC,
        "requested": count,
        "enqueued": count,
        "acknowledged": count,
        "failed": 0,
        "unconfirmed": 0,
        "not_enqueued": 0,
        "elapsed_seconds": report["elapsed_seconds"],
        "events_per_second": report["events_per_second"],
        "status": "ok",
    }
    expected = {0: [], 1: _events(run_id, "host-003", count), 2: []}
    _verify_records(consumer, before, expected)
