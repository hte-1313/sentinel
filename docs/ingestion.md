# Telemetry ingestion

## Scope

Sentinel's ingestion layer generates deterministic synthetic infrastructure
telemetry and publishes it to Apache Kafka. The current implementation is a
single-broker development baseline, not a highly available production cluster.

## Architecture

```mermaid
flowchart LR
    A[Statistical generator] --> B[Python producer]
    B --> C[Kafka telemetry topic]
    C --> D[Independent verification consumer]
```

| Component | Implementation |
|---|---|
| Event generation | [Statistical generator](../src/sentinel/simulation/generator.py) |
| Event contract | [Telemetry schema v1](../schemas/telemetry.schema.json) |
| Broker infrastructure | [Docker Compose](../docker-compose.yml) |
| Topic provisioning | [Provisioning script](../scripts/provision_topics.sh) |
| Publication | [Kafka producer](../src/sentinel/ingestion/producer.py) |
| Command-line interface | [Ingestion CLI](../src/sentinel/ingestion/cli.py) |
| Live verification | [Integration tests](../tests/integration/test_kafka.py) |

Events use UTF-8 JSON and deterministic UUIDs. The partition key is a JSON
array containing the host and service identifiers. With an unchanged partition
configuration, records for the same host/service pair use the same partition.
Kafka ordering is partition-local, not global.

## Broker and producer configuration

| Setting | Value |
|---|---|
| Kafka image | `apache/kafka:4.2.2` |
| Python client | `confluent-kafka==2.16.2` |
| Host broker address | `127.0.0.1:9092` |
| Container broker address | `kafka:19092` |
| Topic | `sentinel.telemetry.v1` |
| Partitions | 3 |
| Replication factor | 1 |
| Retention period | 7 days |
| Retention size | 256 MiB per partition |
| Producer acknowledgements | `all` |
| Producer idempotence | Enabled |
| Compression | LZ4 |
| Message delivery timeout | 30 seconds |
| Final flush timeout | 35 seconds |

Topic provisioning is repeatable and rejects unexpected required settings.
Retention is asynchronous and is not a hard disk quota. The local broker uses
plaintext connections and is not intended for exposure to untrusted networks.

## Run without a local terminal

Open [GitHub Actions](https://github.com/hte-1313/sentinel/actions).

- **Continuous Integration** runs Python quality checks and unit tests.
- **Kafka Integration** starts a temporary broker, provisions the topic, tests
  configuration drift and persistence, and runs live Python integration tests.
- **Telemetry Simulation** generates reproducible datasets and validates every
  event against the JSON Schema.
- **Ingestion Benchmark** measures publication performance and verifies the
  resulting Kafka records independently.

The last two workflows are manual. Select the relevant workflow, click
**Run workflow**, select `main` and choose the requested workload. No local
Python, Git or Docker installation is needed for these hosted workflows.

## Optional local execution

These examples assume a Bash-compatible shell, Python 3.11, Docker with
Compose v2 and a working copy of the repository. Run them from its root.
Windows users can use a suitably configured WSL environment.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install ".[dev]"
docker compose up --detach --wait --wait-timeout 180
bash scripts/provision_topics.sh
```

Publish 1,000 events to the provisioned topic:

```bash
python -m sentinel.ingestion.cli \
  --run-id 00000000-0000-4000-8000-000000000001 \
  --start 2026-01-01T00:00:00Z \
  --intervals 1000
```

Use a new run UUID for a distinct simulation workload. Replaying an identical
configuration with the same UUID reproduces event identities but does not
prevent duplicate records from being appended to Kafka.

Run the unit and live integration tests on an isolated development broker:

```bash
python -m pytest tests/unit
SENTINEL_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 \
  python -m pytest tests/integration/test_kafka.py -v
```

Integration tests append synthetic records and require no concurrent publishers.
Stop the local infrastructure with `docker compose down`. Do not add `--volumes`
unless you intend to delete its persisted Kafka data.

## Delivery reporting

The ingestion CLI writes a JSON report to standard output on success. Delivery
errors produce a JSON report on standard error; other operational errors may
produce text diagnostics.

| Field | Meaning |
|---|---|
| `requested` | Number of requested events |
| `enqueued` | Number accepted into the producer queue |
| `acknowledged` | Number with successful delivery callbacks |
| `failed` | Number with failed delivery callbacks |
| `unconfirmed` | Enqueued minus acknowledged and failed |
| `not_enqueued` | Requested minus enqueued |
| `elapsed_seconds` | Producer processing and final flush duration |
| `events_per_second` | Acknowledged events divided by elapsed time |
| `status` | `ok` or `error` |

Exit codes are 0 for success, 1 for handled operational failure, 2 for invalid
arguments and 130 for handled keyboard interruption. A nonzero exit does not
imply that no events were delivered. An empty workload does not verify broker
connectivity.

## Benchmark methodology

The [benchmark workflow](../.github/workflows/ingestion-benchmark.yml) requires
an empty telemetry topic on an isolated broker. It performs one 300-event
warm-up followed by three measured trials at each selected workload size.

| Maximum selected size | Measured trials | Measured events |
|---:|---:|---:|
| 1,000 | 3 | 3,000 |
| 10,000 | 6 | 33,000 |
| 100,000 | 9 | 333,000 |

Each trial balances traffic across all three partitions, measures acknowledged
publication throughput, and independently verifies payloads, keys, offsets,
ordering and event identities. Warm-up results are excluded from the aggregate.
The report contains median, minimum and maximum throughput, individual trial
results, environment metadata and record verification counts.

Publication timing includes synthetic event generation. Verification timing
includes consumption and regeneration of expected records. Payload byte counts
represent uncompressed JSON values, not network or disk traffic.

Download `report.json` from the completed workflow's artifact section within
one day. The workflow summary also displays the aggregate throughput results.
Keep the report alongside its commit SHA and workflow run identifier when
comparing experiments.

## Verified baseline

| Evidence | Result |
|---|---|
| [Continuous Integration #23](https://github.com/hte-1313/sentinel/actions/runs/49668000803) | 136 unit tests passed; 93.73% overall coverage |
| [Kafka Integration #3](https://github.com/hte-1313/sentinel/actions/runs/49666540001) | 2 live tests passed; 1,384 telemetry records verified |

These are historical verification results, not continuously updated status
indicators. A measured throughput baseline requires a successful live benchmark
run; no throughput figures are asserted here.

## Limitations and next steps

Producer idempotence mitigates duplicates caused by retries within a producer
session. It does not provide exactly-once processing across application restarts.
A single broker with replication factor one cannot tolerate broker loss, and
container recreation tests do not establish multi-broker fault tolerance.

The generator models synthetic workloads rather than calibrated production
traffic. The benchmark is an initial single-broker experiment; three repetitions
and shared hosted runner variability limit statistical conclusions. Individual
message latency, multi-broker scaling and distributed processing speedup remain
to be measured.

The next architectural stage is Apache Flink integration, including event-time
processing, stateful aggregation and recovery testing. Those capabilities are
planned, not part of the currently verified ingestion implementation.
