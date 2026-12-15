import json
import os
import subprocess
import sys
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from unittest.mock import Mock
from uuid import UUID

import pytest
from confluent_kafka import KafkaException

from sentinel.ingestion import cli
from sentinel.ingestion.producer import DeliveryError, DeliveryReport
from sentinel.simulation.generator import TelemetryEvent, generate_telemetry

RUN_ID = UUID("00000000-0000-4000-8000-000000000001")
START = "2026-01-01T00:00:00Z"
ARGS = ("--run-id", str(RUN_ID), "--start", START, "--intervals", "10")
MODULE_SCRIPT = (
    "import runpy; "
    "from unittest.mock import patch; "
    "from sentinel.ingestion.producer import DeliveryReport; "
    "patch('sentinel.ingestion.producer.publish_telemetry', "
    "return_value=DeliveryReport(10, 10, 0, 2.0)).start(); "
    "runpy.run_module('sentinel.ingestion.cli', run_name='__main__')"
)


@pytest.fixture
def publisher(monkeypatch: pytest.MonkeyPatch) -> Mock:
    mock = Mock()
    monkeypatch.setattr(cli, "publish_telemetry", mock)
    return mock


def _events(count: int) -> Iterator[TelemetryEvent]:
    return generate_telemetry(
        run_id=RUN_ID,
        host_id="host-001",
        service="api",
        start=datetime(2026, 1, 1, tzinfo=UTC),
        intervals=count,
        seed=42,
    )


@pytest.mark.parametrize("count", [0, 1, 10, 1000, 10000])
def test_success(
    publisher: Mock, capsys: pytest.CaptureFixture[str], count: int
) -> None:
    def publish(
        events: Iterable[TelemetryEvent], *, bootstrap_servers: str
    ) -> DeliveryReport:
        assert bootstrap_servers == "127.0.0.1:9092"
        for actual, expected in zip(events, _events(count), strict=True):
            assert actual == expected
        return DeliveryReport(count, count, 0, 2.0)

    publisher.side_effect = publish
    assert cli.main([*ARGS, "--intervals", str(count)]) == 0
    publisher.assert_called_once()
    captured = capsys.readouterr()
    assert captured.err == ""
    assert len(captured.out.splitlines()) == 1
    assert json.loads(captured.out) == {
        "run_id": str(RUN_ID),
        "topic": "sentinel.telemetry.v1",
        "requested": count,
        "enqueued": count,
        "acknowledged": count,
        "failed": 0,
        "unconfirmed": 0,
        "not_enqueued": 0,
        "elapsed_seconds": 2.0,
        "events_per_second": count / 2.0,
        "status": "ok",
    }


def test_custom_arguments(publisher: Mock, capsys: pytest.CaptureFixture[str]) -> None:
    def publish(
        events: Iterable[TelemetryEvent], *, bootstrap_servers: str
    ) -> DeliveryReport:
        assert bootstrap_servers == "broker-a:9092,broker-b:9092"
        expected = list(
            generate_telemetry(
                run_id=RUN_ID,
                host_id="höst-002",
                service="服务",
                start=datetime(2026, 1, 1, tzinfo=UTC),
                intervals=10,
                seed=123,
                interval_seconds=60,
            )
        )
        actual = list(events)
        assert actual == expected
        assert actual[0]["timestamp"] == "2026-01-01T00:01:00Z"
        return DeliveryReport(10, 10, 0, 0.0)

    publisher.side_effect = publish
    exit_code = cli.main(
        [
            *ARGS,
            "--start",
            "2026-01-01T05:30:00+05:30",
            "--host-id",
            "höst-002",
            "--service",
            "服务",
            "--seed",
            "123",
            "--interval-seconds",
            "60",
            "--bootstrap-servers",
            "broker-a:9092,broker-b:9092",
        ]
    )
    assert exit_code == 0
    captured = capsys.readouterr()
    assert captured.err == ""
    assert json.loads(captured.out)["events_per_second"] == 0.0


def test_lazy_generation(publisher: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    generated = 0

    def stream() -> Iterator[TelemetryEvent]:
        nonlocal generated
        for event in _events(10):
            generated += 1
            yield event

    monkeypatch.setattr(cli, "generate_telemetry", Mock(return_value=stream()))

    def publish(
        events: Iterable[TelemetryEvent], *, bootstrap_servers: str
    ) -> DeliveryReport:
        assert generated == 1
        for index, event in enumerate(events, start=1):
            assert generated == index
            assert event["schema_version"] == 1
        assert generated == 10
        return DeliveryReport(10, 10, 0, 1.0)

    publisher.side_effect = publish
    assert cli.main(ARGS) == 0


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("--run-id", "invalid"),
        ("--start", "invalid"),
        ("--start", "2026-02-30T00:00:00Z"),
        ("--start", "2026-01-01T00:00:00"),
        ("--start", "9999-12-31T23:59:59Z"),
        ("--start", "0001-01-01T00:00:00+01:00"),
        ("--intervals", "-1"),
        ("--intervals", "1.5"),
        ("--interval-seconds", "0"),
        ("--interval-seconds", "-1"),
        ("--interval-seconds", "2147483648"),
        ("--seed", "invalid"),
        ("--host-id", ""),
        ("--host-id", "x" * 129),
        ("--service", " "),
        ("--service", "x" * 129),
        ("--bootstrap-servers", ""),
        ("--bootstrap-servers", " \t\n"),
        ("--unknown", "1"),
        ("--interv", "1"),
        ("--boot", "broker:9092"),
    ],
)
def test_invalid_arguments(
    publisher: Mock, capsys: pytest.CaptureFixture[str], option: str, value: str
) -> None:
    with pytest.raises(SystemExit) as caught:
        cli.main([*ARGS, option, value])
    assert caught.value.code == 2
    publisher.assert_not_called()
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "error:" in captured.err
    assert "Traceback" not in captured.err


@pytest.mark.parametrize("offset", [0, 2, 4])
def test_missing_required_argument(
    publisher: Mock, capsys: pytest.CaptureFixture[str], offset: int
) -> None:
    with pytest.raises(SystemExit) as caught:
        cli.main([*ARGS[:offset], *ARGS[offset + 2 :]])
    assert caught.value.code == 2
    publisher.assert_not_called()
    captured = capsys.readouterr()
    assert captured.out == ""
    assert ARGS[offset] in captured.err
    assert "required" in captured.err


def test_invalid_empty_workload(
    publisher: Mock, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as caught:
        cli.main([*ARGS, "--intervals", "0", "--host-id", ""])
    assert caught.value.code == 2
    publisher.assert_not_called()
    assert "host_id" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("report", "unconfirmed", "not_enqueued", "rate"),
    [
        (DeliveryReport(7, 4, 1, 2.0), 2, 3, 2.0),
        (DeliveryReport(0, 0, 0, 0.0), 0, 10, 0.0),
    ],
)
def test_delivery_error(
    publisher: Mock,
    capsys: pytest.CaptureFixture[str],
    report: DeliveryReport,
    unconfirmed: int,
    not_enqueued: int,
    rate: float,
) -> None:
    error = DeliveryError("delivery rejected", report)
    publisher.side_effect = error
    assert cli.main(ARGS) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert len(captured.err.splitlines()) == 1
    assert json.loads(captured.err) == {
        "run_id": str(RUN_ID),
        "topic": "sentinel.telemetry.v1",
        "requested": 10,
        "enqueued": report.enqueued,
        "acknowledged": report.acknowledged,
        "failed": report.failed,
        "unconfirmed": unconfirmed,
        "not_enqueued": not_enqueued,
        "elapsed_seconds": report.elapsed_seconds,
        "events_per_second": rate,
        "status": "error",
        "error": str(error),
    }


@pytest.mark.parametrize(
    "error_type", [KafkaException, ValueError, OverflowError, OSError]
)
@pytest.mark.parametrize("with_note", [False, True])
def test_operational_failure(
    publisher: Mock,
    capsys: pytest.CaptureFixture[str],
    error_type: type[Exception],
    with_note: bool,
) -> None:
    error = error_type("publication failed")
    if with_note:
        error.add_note("Kafka delivery state: enqueued=1")
    publisher.side_effect = error
    assert cli.main(ARGS) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    expected = "Ingestion failed: publication failed\n"
    if with_note:
        expected += "Kafka delivery state: enqueued=1\n"
    assert captured.err == expected


@pytest.mark.parametrize("with_note", [False, True])
def test_interruption(
    publisher: Mock, capsys: pytest.CaptureFixture[str], with_note: bool
) -> None:
    error = KeyboardInterrupt()
    if with_note:
        error.add_note("Kafka delivery state: enqueued=1")
    publisher.side_effect = error
    assert cli.main(ARGS) == 130
    captured = capsys.readouterr()
    assert captured.out == ""
    expected = "Ingestion interrupted.\n"
    if with_note:
        expected += "Kafka delivery state: enqueued=1\n"
    assert captured.err == expected


def test_module_help() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "sentinel.ingestion.cli", "--help"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0
    assert "--bootstrap-servers" in result.stdout
    assert "--run-id" in result.stdout
    assert result.stderr == ""


def test_module_success() -> None:
    result = subprocess.run(
        [sys.executable, "-c", MODULE_SCRIPT, *ARGS],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""
    assert json.loads(result.stdout)["acknowledged"] == 10


def test_broken_output_pipe() -> None:
    read_fd, write_fd = os.pipe()
    os.close(read_fd)
    try:
        result = subprocess.run(
            [sys.executable, "-c", MODULE_SCRIPT, *ARGS],
            stdout=write_fd,
            stderr=subprocess.PIPE,
            text=True,
            timeout=30,
            check=False,
        )
    finally:
        os.close(write_fd)
    assert result.returncode == 1
    assert result.stderr == ""
