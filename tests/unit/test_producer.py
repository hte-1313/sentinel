import json
from collections.abc import Iterator
from datetime import UTC, datetime
from unittest.mock import Mock, call
from uuid import UUID

import pytest

from sentinel.ingestion import producer
from sentinel.ingestion.producer import DeliveryError, DeliveryReport, publish_telemetry
from sentinel.simulation.generator import TelemetryEvent, generate_telemetry


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Mock:
    instance = Mock()
    instance.flush.return_value = 0
    monkeypatch.setattr(producer, "Producer", Mock(return_value=instance))
    return instance


def _events(count: int = 1) -> Iterator[TelemetryEvent]:
    return generate_telemetry(
        run_id=UUID(int=1),
        host_id="host-001",
        service="api",
        start=datetime(2026, 1, 1, tzinfo=UTC),
        intervals=count,
        seed=42,
    )


def _ack_all(client: Mock) -> None:
    def flush(timeout: float) -> int:
        for record in client.produce.call_args_list:
            record.kwargs["on_delivery"](None, Mock())
        return 0

    client.flush.side_effect = flush


@pytest.mark.parametrize("count", [0, 1, 10, 1000, 10000])
def test_publish_success(client: Mock, count: int) -> None:
    _ack_all(client)
    events = list(_events(count))
    report = publish_telemetry(iter(events))
    assert report.enqueued == report.acknowledged == count
    assert report.failed == report.unconfirmed == 0
    assert report.elapsed_seconds >= 0
    assert client.produce.call_count == count
    assert client.poll.call_args_list == [call(0)] * count
    client.flush.assert_called_once_with(35.0)
    for record, event in zip(client.produce.call_args_list, events, strict=True):
        assert record.args == ("sentinel.telemetry.v1",)
        assert record.kwargs["key"] == b'["host-001","api"]'
        assert isinstance(record.kwargs["value"], bytes)
        assert json.loads(record.kwargs["value"]) == event


def test_configuration(client: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    factory = Mock(return_value=client)
    monkeypatch.setattr(producer, "Producer", factory)
    publish_telemetry([], bootstrap_servers="broker:19092")
    factory.assert_called_once_with(
        {
            "bootstrap.servers": "broker:19092",
            "client.id": "sentinel-producer",
            "enable.idempotence": True,
            "acks": "all",
            "allow.auto.create.topics": False,
            "partitioner": "murmur2_random",
            "compression.type": "lz4",
            "linger.ms": 5,
            "message.timeout.ms": 30000,
            "queue.buffering.max.messages": 10000,
            "queue.buffering.max.kbytes": 16384,
        }
    )


@pytest.mark.parametrize("address", ["", " \t\n"])
def test_blank_address(monkeypatch: pytest.MonkeyPatch, address: str) -> None:
    factory = Mock()
    monkeypatch.setattr(producer, "Producer", factory)
    with pytest.raises(ValueError, match="bootstrap_servers"):
        publish_telemetry([], bootstrap_servers=address)
    factory.assert_not_called()


def test_partition_keys(client: Mock) -> None:
    _ack_all(client)
    events = list(_events(4))
    pairs = [("a:b", "c"), ("a", "b:c"), ("höst", "服务"), ("a:b", "c")]
    for event, (host, service) in zip(events, pairs, strict=True):
        event["host_id"] = host
        event["service"] = service
    publish_telemetry(events)
    keys = [record.kwargs["key"] for record in client.produce.call_args_list]
    assert len(set(keys)) == 3
    assert keys[0] == keys[3]
    assert [json.loads(key) for key in keys] == [list(pair) for pair in pairs]


def test_backpressure_recovery(client: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(producer, "monotonic", Mock(return_value=0.0))
    client.produce.side_effect = [BufferError(), None]

    def flush(timeout: float) -> int:
        client.produce.call_args_list[-1].kwargs["on_delivery"](None, Mock())
        return 0

    client.flush.side_effect = flush
    report = publish_telemetry(_events())
    assert report.enqueued == report.acknowledged == 1
    assert client.produce.call_count == 2
    assert client.produce.call_args_list[0] == client.produce.call_args_list[1]
    assert client.poll.call_args_list == [call(0.1), call(0)]


def test_backpressure_timeout(client: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(producer, "monotonic", Mock(side_effect=[0.0, 0.0, 30.0, 30.0]))
    client.produce.side_effect = BufferError()
    with pytest.raises(DeliveryError, match="queue remained full") as caught:
        publish_telemetry(_events())
    assert caught.value.report == DeliveryReport(0, 0, 0, 30.0)
    client.produce.assert_called_once()
    client.flush.assert_called_once_with(35.0)


@pytest.mark.parametrize("during_flush", [False, True])
def test_delivery_failure(client: Mock, during_flush: bool) -> None:
    def fail(timeout: float) -> int:
        client.produce.call_args_list[-1].kwargs["on_delivery"](
            RuntimeError("delivery rejected"), Mock()
        )
        return 0

    if during_flush:
        client.flush.side_effect = fail
    else:
        client.poll.side_effect = fail
    with pytest.raises(DeliveryError, match="delivery rejected") as caught:
        publish_telemetry(_events(1 if during_flush else 10))
    report = caught.value.report
    assert report.enqueued == report.failed == 1
    assert report.acknowledged == report.unconfirmed == 0
    client.flush.assert_called_once_with(35.0)
    assert client.produce.call_count == 1


@pytest.mark.parametrize("remaining", [0, 1])
def test_missing_acknowledgement(client: Mock, remaining: int) -> None:
    client.flush.return_value = remaining
    with pytest.raises(DeliveryError, match="Incomplete delivery") as caught:
        publish_telemetry(_events())
    assert caught.value.report.enqueued == 1
    assert caught.value.report.unconfirmed == 1


def test_nonempty_queue_after_acknowledgement(client: Mock) -> None:
    def flush(timeout: float) -> int:
        client.produce.call_args_list[-1].kwargs["on_delivery"](None, Mock())
        return 1

    client.flush.side_effect = flush
    with pytest.raises(DeliveryError, match="Incomplete delivery") as caught:
        publish_telemetry(_events())
    assert caught.value.report.unconfirmed == 0
    assert caught.value.report.acknowledged == 1


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
def test_nonfinite_payload(client: Mock, value: float) -> None:
    event = next(_events())
    event["cpu_usage"] = value
    with pytest.raises(ValueError, match="JSON compliant"):
        publish_telemetry([event])
    client.produce.assert_not_called()
    client.flush.assert_called_once_with(35.0)


@pytest.mark.parametrize("error", [RuntimeError("source failed"), KeyboardInterrupt()])
def test_interrupted_source(client: Mock, error: BaseException) -> None:
    _ack_all(client)

    def stream() -> Iterator[TelemetryEvent]:
        yield next(_events())
        raise error

    with pytest.raises(type(error)) as caught:
        publish_telemetry(stream())
    assert caught.value is error
    assert any("acknowledged=1" in note for note in caught.value.__notes__)
    client.flush.assert_called_once_with(35.0)


def test_flush_error_preserves_original_exception(client: Mock) -> None:
    original = RuntimeError("produce failed")
    client.produce.side_effect = original
    client.flush.side_effect = RuntimeError("flush failed")
    with pytest.raises(RuntimeError, match="produce failed") as caught:
        publish_telemetry(_events())
    assert caught.value is original
    assert "Kafka flush failed: flush failed" in caught.value.__notes__


def test_delivery_report() -> None:
    report = DeliveryReport(10, 6, 2, 2.0)
    assert report.unconfirmed == 2
    assert report.events_per_second == 3.0
    assert DeliveryReport(0, 0, 0, 0.0).events_per_second == 0.0


def test_failure_during_backpressure(
    client: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(producer, "monotonic", Mock(return_value=0.0))
    client.produce.side_effect = [None, BufferError()]

    def poll(timeout: float) -> int:
        if timeout > 0:
            client.produce.call_args_list[0].kwargs["on_delivery"](
                RuntimeError("delivery rejected"), Mock()
            )
        return 0

    client.poll.side_effect = poll
    with pytest.raises(DeliveryError, match="delivery rejected") as caught:
        publish_telemetry(_events(3))
    assert caught.value.report == DeliveryReport(1, 0, 1, 0.0)
    assert client.produce.call_count == 2
    assert client.poll.call_args_list == [call(0), call(0.1)]


def test_partial_delivery(client: Mock) -> None:
    def flush(timeout: float) -> int:
        records = client.produce.call_args_list
        records[0].kwargs["on_delivery"](None, Mock())
        records[1].kwargs["on_delivery"](RuntimeError("first failure"), Mock())
        records[2].kwargs["on_delivery"](RuntimeError("second failure"), Mock())
        return 1

    client.flush.side_effect = flush
    with pytest.raises(DeliveryError, match="first failure") as caught:
        publish_telemetry(_events(4))
    report = caught.value.report
    assert (report.enqueued, report.acknowledged, report.failed) == (4, 1, 2)
    assert report.unconfirmed == 1
    assert "second failure" not in str(caught.value)


def test_duplicate_acknowledgement(client: Mock) -> None:
    def flush(timeout: float) -> int:
        callback = client.produce.call_args_list[-1].kwargs["on_delivery"]
        callback(None, Mock())
        callback(None, Mock())
        return 0

    client.flush.side_effect = flush
    with pytest.raises(DeliveryError, match="Incomplete delivery") as caught:
        publish_telemetry(_events())
    assert caught.value.report.unconfirmed == -1
