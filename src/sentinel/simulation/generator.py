import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from math import sin, tau
from random import Random
from typing import TypedDict
from uuid import UUID, uuid5


class TelemetryEvent(TypedDict):
    event_id: str
    schema_version: int
    timestamp: str
    host_id: str
    service: str
    interval_seconds: int
    cpu_usage: float
    memory_usage: float
    network_in_mbps: float
    network_out_mbps: float
    request_count: int
    response_time_ms: float | None
    error_rate: float | None


def _clamp(value: float, lower: float, upper: float) -> float:
    return max(lower, min(value, upper))


def generate_telemetry(
    *,
    run_id: UUID,
    host_id: str,
    service: str,
    start: datetime,
    intervals: int,
    seed: int,
    interval_seconds: int = 10,
) -> Iterator[TelemetryEvent]:
    if not 1 <= len(host_id) <= 128 or not host_id.strip():
        raise ValueError("host_id must contain 1 to 128 non-blank characters")
    if not 1 <= len(service) <= 128 or not service.strip():
        raise ValueError("service must contain 1 to 128 non-blank characters")
    if type(intervals) is not int or intervals < 0:
        raise ValueError("intervals must be a non-negative integer")
    if type(interval_seconds) is not int or not 1 <= interval_seconds <= 2147483647:
        raise ValueError("interval_seconds must be between 1 and 2147483647")
    if start.utcoffset() is None:
        raise ValueError("start must be timezone-aware")

    timestamp = start.astimezone(UTC)
    step = timedelta(seconds=interval_seconds)
    if intervals > (datetime.max.replace(tzinfo=UTC) - timestamp) // step:
        raise ValueError("simulation exceeds the supported datetime range")

    rng = Random(seed)
    residual = 0.0

    for _ in range(intervals):
        timestamp += step
        time_of_day = timestamp.hour * 3600 + timestamp.minute * 60 + timestamp.second
        seasonal = 0.5 + 0.3 * sin(tau * (time_of_day / 86400 - 0.25))
        residual = 0.85 * residual + rng.gauss(0, 0.06)
        load = _clamp(seasonal + residual, 0.0, 1.0)
        if rng.random() < 0.03:
            load = 0.0

        request_count = round(120 * load * interval_seconds)
        request_rate = request_count / interval_seconds
        cpu = _clamp(8 + 85 * load + rng.gauss(0, 2), 0.0, 100.0)
        memory = _clamp(25 + 60 * load + rng.gauss(0, 2), 0.0, 100.0)
        response_time: float | None = None
        error_rate: float | None = None

        if request_count:
            response_time = round(max(0.0, 20 + 180 * load**3 + rng.gauss(0, 4)), 3)
            error_fraction = _clamp(0.002 + 0.08 * load**4, 0.0, 1.0)
            error_rate = round(request_count * error_fraction) / request_count

        timestamp_text = timestamp.isoformat().replace("+00:00", "Z")
        event_key = json.dumps([host_id, service, interval_seconds, timestamp_text])

        yield {
            "event_id": str(uuid5(run_id, event_key)),
            "schema_version": 1,
            "timestamp": timestamp_text,
            "host_id": host_id,
            "service": service,
            "interval_seconds": interval_seconds,
            "cpu_usage": round(cpu, 3),
            "memory_usage": round(memory, 3),
            "network_in_mbps": round(0.016 * request_rate, 3),
            "network_out_mbps": round(0.064 * request_rate, 3),
            "request_count": request_count,
            "response_time_ms": response_time,
            "error_rate": error_rate,
        }
