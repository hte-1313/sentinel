import argparse
import json
import os
import sys
from collections.abc import Sequence
from datetime import datetime
from itertools import chain
from uuid import UUID

from confluent_kafka import KafkaException

from sentinel.ingestion.producer import (
    TELEMETRY_TOPIC,
    DeliveryError,
    DeliveryReport,
    publish_telemetry,
)
from sentinel.simulation.generator import generate_telemetry


def _report(
    report: DeliveryReport, run_id: UUID, requested: int
) -> dict[str, str | int | float]:
    return {
        "run_id": str(run_id),
        "topic": TELEMETRY_TOPIC,
        "requested": requested,
        "enqueued": report.enqueued,
        "acknowledged": report.acknowledged,
        "failed": report.failed,
        "unconfirmed": report.unconfirmed,
        "not_enqueued": requested - report.enqueued,
        "elapsed_seconds": report.elapsed_seconds,
        "events_per_second": report.events_per_second,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m sentinel.ingestion.cli",
        description="Generate and publish synthetic telemetry to Apache Kafka.",
        allow_abbrev=False,
    )
    parser.add_argument("--run-id", type=UUID, required=True, help="Simulation UUID")
    parser.add_argument(
        "--start",
        type=datetime.fromisoformat,
        required=True,
        help="ISO 8601 start time with timezone offset",
    )
    parser.add_argument("--intervals", type=int, required=True, help="Number of events")
    parser.add_argument("--host-id", default="host-001", help="Host identifier")
    parser.add_argument("--service", default="api", help="Service identifier")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument(
        "--interval-seconds", type=int, default=10, help="Seconds per interval"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="127.0.0.1:9092",
        help="Comma-separated Kafka bootstrap broker addresses",
    )
    args = parser.parse_args(argv)

    if not args.bootstrap_servers.strip():
        parser.error("bootstrap_servers must not be blank")

    events = generate_telemetry(
        run_id=args.run_id,
        host_id=args.host_id,
        service=args.service,
        start=args.start,
        intervals=args.intervals,
        seed=args.seed,
        interval_seconds=args.interval_seconds,
    )
    try:
        first = next(events, None)
    except (ValueError, OverflowError) as exc:
        parser.error(str(exc))

    if first is not None:
        events = chain((first,), events)

    try:
        report = publish_telemetry(events, bootstrap_servers=args.bootstrap_servers)
    except DeliveryError as exc:
        result = _report(exc.report, args.run_id, args.intervals)
        result["status"] = "error"
        result["error"] = str(exc)
        print(
            json.dumps(result, allow_nan=False, separators=(",", ":")), file=sys.stderr
        )
        return 1
    except (KafkaException, ValueError, OverflowError, OSError) as exc:
        print(f"Ingestion failed: {exc}", file=sys.stderr)
        for note in getattr(exc, "__notes__", []):
            print(note, file=sys.stderr)
        return 1
    except KeyboardInterrupt as exc:
        print("Ingestion interrupted.", file=sys.stderr)
        for note in getattr(exc, "__notes__", []):
            print(note, file=sys.stderr)
        return 130

    result = _report(report, args.run_id, args.intervals)
    result["status"] = "ok"
    print(json.dumps(result, allow_nan=False, separators=(",", ":")))
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except BrokenPipeError:
        with open(os.devnull, "w") as sink:
            os.dup2(sink.fileno(), sys.stdout.fileno())
        raise SystemExit(1) from None
