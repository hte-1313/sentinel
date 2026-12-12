import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone
from inspect import isgenerator
from itertools import islice
from math import isfinite
from uuid import UUID

import pytest

from sentinel.simulation.generator import TelemetryEvent, generate_telemetry

RUN_ID = UUID("00000000-0000-4000-8000-000000000001")
START = datetime(2026, 1, 1, tzinfo=UTC)


def _stream(
    *,
    run_id: UUID = RUN_ID,
    host_id: str = "host-001",
    service: str = "api",
    start: datetime = START,
    intervals: int = 10,
    seed: int = 42,
    interval_seconds: int = 10,
) -> Iterator[TelemetryEvent]:
    return generate_telemetry(
        run_id=run_id,
        host_id=host_id,
        service=service,
        start=start,
        intervals=intervals,
        seed=seed,
        interval_seconds=interval_seconds,
    )


@pytest.mark.parametrize("intervals", [0, 1, 10, 100])
def test_event_count(intervals: int) -> None:
    assert len(list(_stream(intervals=intervals))) == intervals


def test_reproducibility() -> None:
    events = list(_stream(intervals=100))
    assert events == list(_stream(intervals=100))
    assert events[:10] == list(_stream(intervals=10))
    other = list(_stream(intervals=100, seed=43))
    assert [event["cpu_usage"] for event in events] != [
        event["cpu_usage"] for event in other
    ]


def test_event_identity() -> None:
    events = list(_stream(intervals=100))
    ids = {event["event_id"] for event in events}
    assert len(ids) == len(events)
    assert all(UUID(event_id).version == 5 for event_id in ids)
    assert next(_stream(run_id=UUID(int=2)))["event_id"] not in ids
    assert next(_stream(host_id="host-002"))["event_id"] not in ids
    assert next(_stream(service="worker"))["event_id"] not in ids
    assert next(_stream(interval_seconds=20))["event_id"] not in ids


@pytest.mark.parametrize("interval_seconds", [1, 10, 60, 2147483647])
def test_timestamps(interval_seconds: int) -> None:
    start = START.astimezone(timezone(timedelta(hours=5, minutes=30)))
    events = list(_stream(start=start, intervals=3, interval_seconds=interval_seconds))
    assert events == list(_stream(intervals=3, interval_seconds=interval_seconds))
    for index, event in enumerate(events, start=1):
        expected = START + timedelta(seconds=index * interval_seconds)
        assert event["timestamp"].endswith("Z")
        assert datetime.fromisoformat(event["timestamp"]) == expected
        assert event["interval_seconds"] == interval_seconds


@pytest.mark.parametrize("seed", [0, 42, 123])
def test_event_contract(seed: int) -> None:
    idle = 0
    active = 0

    for event in _stream(intervals=1000, seed=seed):
        assert set(event) == {
            "event_id",
            "schema_version",
            "timestamp",
            "host_id",
            "service",
            "interval_seconds",
            "cpu_usage",
            "memory_usage",
            "network_in_mbps",
            "network_out_mbps",
            "request_count",
            "response_time_ms",
            "error_rate",
        }
        assert event["schema_version"] == 1
        assert event["host_id"] == "host-001"
        assert event["service"] == "api"
        assert 0 <= event["cpu_usage"] <= 100
        assert 0 <= event["memory_usage"] <= 100
        assert isfinite(event["network_in_mbps"])
        assert isfinite(event["network_out_mbps"])
        assert event["network_in_mbps"] >= 0
        assert event["network_out_mbps"] >= 0
        assert json.loads(json.dumps(event, allow_nan=False)) == event

        count = event["request_count"]
        response_time = event["response_time_ms"]
        error_rate = event["error_rate"]
        assert type(count) is int
        assert 0 <= count <= 9007199254740991

        if count == 0:
            idle += 1
            assert response_time is None
            assert error_rate is None
            assert event["network_in_mbps"] == 0
            assert event["network_out_mbps"] == 0
        else:
            active += 1
            assert response_time is not None
            assert isfinite(response_time)
            assert response_time >= 0
            assert error_rate is not None
            assert 0 <= error_rate <= 1
            failures = count * error_rate
            assert failures == pytest.approx(round(failures), abs=1e-9, rel=0)

    assert idle > 0
    assert active > 0


@pytest.mark.parametrize("host_id", ["", " \t\n", "x" * 129])
def test_invalid_host_id(host_id: str) -> None:
    with pytest.raises(ValueError, match="host_id"):
        list(_stream(host_id=host_id))


@pytest.mark.parametrize("service", ["", " \t\n", "x" * 129])
def test_invalid_service(service: str) -> None:
    with pytest.raises(ValueError, match="service"):
        list(_stream(service=service))


def test_identifier_length_boundaries() -> None:
    event = next(_stream(host_id="x", service="y" * 128))
    assert event["host_id"] == "x"
    assert event["service"] == "y" * 128
    event = next(_stream(host_id="x" * 128, service="y"))
    assert event["host_id"] == "x" * 128
    assert event["service"] == "y"


@pytest.mark.parametrize("intervals", [-1, True, False])
def test_invalid_intervals(intervals: int) -> None:
    with pytest.raises(ValueError, match="intervals"):
        list(_stream(intervals=intervals))


@pytest.mark.parametrize("interval_seconds", [0, -1, 2147483648, True, False])
def test_invalid_interval_seconds(interval_seconds: int) -> None:
    with pytest.raises(ValueError, match="interval_seconds"):
        list(_stream(interval_seconds=interval_seconds))


def test_naive_start_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        list(_stream(start=START.replace(tzinfo=None)))


def test_datetime_boundary() -> None:
    end = datetime.max.replace(tzinfo=UTC)
    start = end - timedelta(seconds=10)
    event = next(_stream(start=start, intervals=1))
    assert datetime.fromisoformat(event["timestamp"]) == end
    with pytest.raises(ValueError, match="datetime range"):
        next(_stream(start=start, intervals=2))


def test_lazy_iteration() -> None:
    stream = _stream(intervals=10000)
    assert isgenerator(stream)
    assert list(islice(stream, 3)) == list(_stream(intervals=3))
    assert next(stream) == list(_stream(intervals=4))[-1]
