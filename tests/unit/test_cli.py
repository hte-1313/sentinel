import json
import subprocess
import sys
from datetime import UTC, datetime
from uuid import UUID

import pytest

from sentinel.simulation.cli import main
from sentinel.simulation.generator import generate_telemetry

RUN_ID = UUID("00000000-0000-4000-8000-000000000001")
START = "2026-01-01T00:00:00Z"
ARGS = ("--run-id", str(RUN_ID), "--start", START, "--intervals", "10")


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "sentinel.simulation.cli", *args],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def test_help() -> None:
    result = _run("--help")
    assert result.returncode == 0
    assert "--run-id" in result.stdout
    assert "--intervals" in result.stdout
    assert result.stderr == ""


@pytest.mark.parametrize("count", [0, 1, 10, 1000])
def test_event_output(count: int) -> None:
    result = _run(*ARGS, "--intervals", str(count))
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""
    events = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(events) == count
    expected = list(
        generate_telemetry(
            run_id=RUN_ID,
            host_id="host-001",
            service="api",
            start=datetime(2026, 1, 1, tzinfo=UTC),
            intervals=count,
            seed=42,
        )
    )
    assert events == expected
    assert len({event["event_id"] for event in events}) == count


def test_reproducible_output() -> None:
    first = _run(*ARGS)
    second = _run(*ARGS)
    assert first.returncode == second.returncode == 0
    assert first.stdout == second.stdout
    assert first.stderr == second.stderr == ""


def test_custom_arguments() -> None:
    result = _run(
        *ARGS,
        "--start",
        "2026-01-01T05:30:00+05:30",
        "--host-id",
        "host-002",
        "--service",
        "worker",
        "--seed",
        "123",
        "--interval-seconds",
        "60",
    )
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""
    events = [json.loads(line) for line in result.stdout.splitlines()]
    assert events == list(
        generate_telemetry(
            run_id=RUN_ID,
            host_id="host-002",
            service="worker",
            start=datetime(2026, 1, 1, tzinfo=UTC),
            intervals=10,
            seed=123,
            interval_seconds=60,
        )
    )
    assert events[0]["timestamp"] == "2026-01-01T00:01:00Z"


def test_main(capsys: pytest.CaptureFixture[str]) -> None:
    main([*ARGS, "--intervals", "1"])
    captured = capsys.readouterr()
    assert captured.err == ""
    lines = captured.out.splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0])["schema_version"] == 1


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("--run-id", "invalid"),
        ("--start", "invalid"),
        ("--start", "2026-02-30T00:00:00Z"),
        ("--start", "2026-01-01T00:00:00"),
        ("--start", "9999-12-31T23:59:59Z"),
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
        ("--unknown", "1"),
        ("--interv", "1"),
    ],
)
def test_invalid_arguments(option: str, value: str) -> None:
    result = _run(*ARGS, option, value)
    assert result.returncode == 2
    assert result.stdout == ""
    assert "error:" in result.stderr
    assert "Traceback" not in result.stderr


@pytest.mark.parametrize("offset", [0, 2, 4])
def test_missing_required_argument(offset: int) -> None:
    result = _run(*ARGS[:offset], *ARGS[offset + 2 :])
    assert result.returncode == 2
    assert result.stdout == ""
    assert ARGS[offset] in result.stderr
    assert "required" in result.stderr
