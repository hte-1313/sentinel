import json
from collections.abc import Iterable
from dataclasses import dataclass
from time import monotonic

from confluent_kafka import KafkaError, Message, Producer

from sentinel.simulation.generator import TelemetryEvent

TELEMETRY_TOPIC = "sentinel.telemetry.v1"


@dataclass(frozen=True)
class DeliveryReport:
    enqueued: int
    acknowledged: int
    failed: int
    elapsed_seconds: float

    @property
    def unconfirmed(self) -> int:
        return self.enqueued - self.acknowledged - self.failed

    @property
    def events_per_second(self) -> float:
        if self.elapsed_seconds == 0:
            return 0.0
        return self.acknowledged / self.elapsed_seconds


class DeliveryError(RuntimeError):
    def __init__(self, reason: str, report: DeliveryReport) -> None:
        self.report = report
        super().__init__(
            f"{reason}; enqueued={report.enqueued}, "
            f"acknowledged={report.acknowledged}, failed={report.failed}, "
            f"unconfirmed={report.unconfirmed}"
        )


def publish_telemetry(
    events: Iterable[TelemetryEvent],
    *,
    bootstrap_servers: str = "127.0.0.1:9092",
) -> DeliveryReport:
    if not bootstrap_servers.strip():
        raise ValueError("bootstrap_servers must not be blank")

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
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
    enqueued = acknowledged = failed = 0
    first_error: str | None = None
    stop_reason: str | None = None
    began = monotonic()

    def on_delivery(error: KafkaError | None, message: Message) -> None:
        nonlocal acknowledged, failed, first_error
        if error is None:
            acknowledged += 1
        else:
            failed += 1
            if first_error is None:
                first_error = str(error)

    try:
        for event in events:
            key = json.dumps(
                [event["host_id"], event["service"]], separators=(",", ":")
            ).encode("utf-8")
            value = json.dumps(event, allow_nan=False, separators=(",", ":"))
            payload = value.encode("utf-8")
            deadline = monotonic() + 30.0

            while not failed:
                try:
                    producer.produce(
                        TELEMETRY_TOPIC, key=key, value=payload, on_delivery=on_delivery
                    )
                except BufferError:
                    wait = deadline - monotonic()
                    if wait <= 0:
                        stop_reason = "Producer queue remained full for 30 seconds"
                        break
                    producer.poll(min(0.1, wait))
                else:
                    enqueued += 1
                    producer.poll(0)
                    break

            if failed or stop_reason is not None:
                break
    except BaseException as exc:
        try:
            producer.flush(35.0)
        except Exception as flush_error:
            exc.add_note(f"Kafka flush failed: {flush_error}")
        exc.add_note(
            f"Kafka delivery state: enqueued={enqueued}, "
            f"acknowledged={acknowledged}, failed={failed}, "
            f"unconfirmed={enqueued - acknowledged - failed}"
        )
        raise

    remaining = producer.flush(35.0)

    report = DeliveryReport(enqueued, acknowledged, failed, monotonic() - began)
    if stop_reason is not None or failed or report.unconfirmed != 0 or remaining:
        raise DeliveryError(
            stop_reason or first_error or "Incomplete delivery confirmation", report
        )
    return report
