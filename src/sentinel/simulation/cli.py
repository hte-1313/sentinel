import argparse
import json
import os
import sys
from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sentinel.simulation.generator import generate_telemetry


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="python -m sentinel.simulation.cli",
        description="Generate synthetic infrastructure telemetry as JSON Lines.",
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
    args = parser.parse_args(argv)

    try:
        events = generate_telemetry(
            run_id=args.run_id,
            host_id=args.host_id,
            service=args.service,
            start=args.start,
            intervals=args.intervals,
            seed=args.seed,
            interval_seconds=args.interval_seconds,
        )
        for event in events:
            print(json.dumps(event, allow_nan=False, separators=(",", ":")))
    except (ValueError, OverflowError) as exc:
        parser.error(str(exc))

    sys.stdout.flush()


if __name__ == "__main__":
    try:
        main()
    except BrokenPipeError:
        with open(os.devnull, "w") as sink:
            os.dup2(sink.fileno(), sys.stdout.fileno())
        raise SystemExit(1) from None
