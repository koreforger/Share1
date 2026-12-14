# PulseBridge 3NF

Rust Kafka-to-SQL Server ingestion service with an embedded, API-backed operator console. The supplied `pulsebridge_3nf_rust_ingestion_mapping_console.html` is retained as the design reference. The running interface uses real telemetry and server-side operations; it has no simulated backend or CDN dependencies.

## Run on Windows

Complete guides: [install, configure and run](docs/INSTALLATION.md), [developer guide: fixed/dynamic types and SQL mappings](docs/DEVELOPMENT.md), and [Kafka certificate authentication](docs/KAFKA-TLS.md). Standard builds include Kafka TLS.

Requires Docker Desktop (Linux containers), Rust, Visual Studio C++ tools, CMake, Perl and NASM (for vendored OpenSSL). Python 3 is needed for the live proof. CMake can be on PATH or in the locally extracted `.tools/cmake-official/cmake-4.2.0-windows-x86_64/bin` directory.

```powershell
.\scripts\run.ps1
```

Open [the console](http://127.0.0.1:8080). This starts SQL Server 2025 Developer and Kafka in Docker and runs the single Rust executable on Windows. On the first run, it creates `config/service.json` from validated defaults. Ctrl+C drains the pipeline before exiting.

The application may already be running from the implementation verification. Its PID is recorded in `artifacts/service.pid`, and its structured output is in `artifacts/service.log`.

## Run everything in Docker

```powershell
docker compose up -d --build
docker compose logs -f consumer
```

Stop a native service on port 8080 before using the container on the same port. Open the console and enter the API token when prompted. Compose uses `local-demo-api-token-change-before-sharing` by default; set `API_TOKEN` in `.env` to replace it. Both externally exposed ports bind to loopback.

| Service | Host address | Container address |
| --- | --- | --- |
| Console / API | `127.0.0.1:8080` | `consumer:8080` |
| Kafka | `127.0.0.1:19092` | `kafka:9092` |
| SQL Server 2025 | `localhost,14335` | `sql,1433` |

Database: `DcsDemo`. Topic: `demo.transactions`. SQL login: `sa`; local demo password: `DemoOnly_Strong_Pass123!`. Set `SQL_PASSWORD` before initializing a new SQL volume to change it. The unrelated SQL container on port 11433 is not touched.

```powershell
docker compose down
```

This preserves the named SQL, Kafka, and service-data volumes.

## Operator workflows

- **Overview:** actual throughput, size/timer flush counts, queue depths, SQL batch latency, global key blocks, and structured events. Rates are averages since process start. Pause refresh affects only the browser.
- **Mappings:** create, edit, delete, validate and save mappings; switch fixed/dynamic mode; preview nested rows with synthetic keys. Preview never writes SQL, reserves real keys, or commits offsets.
- **Runtime:** stage consumers, workers, bounded channel capacities, Kafka connections, SQL connection settings, batching, key mode, and shutdown limits. Passwords are supplied through the environment.
- **Reload mappings:** atomically activates saved mapping changes when runtime settings are unchanged. In-flight messages retain their original compiled mapping snapshot.
- **Drain & restart:** stops fetching, drains transformations and SQL batches, commits safe offsets, then starts the pipeline with saved runtime settings. The HTTP API remains available.
- **Dead letters & health:** inspect malformed/rejected records, dependencies, lag and errors; republish a retained JSON dead letter through Kafka. Originals remain in the durable file.
- **Publish demo:** sends twelve nested card messages through the API, four marked `DoNotStore`.

All reads and operational changes are available under `/api/v1`. See [API documentation](docs/API.md), [OpenAPI](http://127.0.0.1:8080/openapi.json), and [configuration JSON Schema](http://127.0.0.1:8080/api/schema).

## Ingestion behavior

Dedicated Kafka poll threads feed a bounded transformation pool and one SQL writer. Consumers pause and resume assignments under pressure while continuing to poll. The writer flushes when the buffered row or message count reaches `minBatchSize` or the oldest buffered message reaches `maxBatchWaitMs`, with an additional `maxBatchRows` ceiling.

The compiled handlers are `demo.transaction.v1` and `CardTransaction.v2`. They deserialize directly into Rust structures and produce normalized rows without constructing a generic JSON tree. Dynamic mappings use selectors compiled on load. They support nested objects/arrays, exact decimal strings, nullable fields, booleans, integer ranges, SQL-compatible dates/timestamps, metadata columns, and correct parent ancestry.

All domain keys come from one persisted SQL sequence. Rust caches reserved ranges and assigns primary/foreign keys before writing. Primary mode takes a database session lock to prevent a second primary allocator; emergency mode permits multiple instances to reserve disjoint ranges. Unused ranges become gaps. Per-generator issuance increases strictly; concurrent cached ranges do not imply global wall-clock ordering across instances.

The SQL writer sends native TDS table-valued parameters for domain rows, Kafka receipts and row ownership. Row values are encoded as typed binary scalars, never batch JSON. TVP column ordinals and wire metadata are resolved once per SQL connection and cached. Stored procedures and Kafka-coordinate receipts share one transaction; replayed coordinates are filtered before invoking domain procedures. Identifiers and SQL types are validated. Run the updated `sql/init.sql` when upgrading an existing database to add the two internal TVP types.

Only contiguous completed offsets are committed. SQL must commit first, or a malformed record must be synced to the dead-letter file first. Commit callbacks and broker-confirmed committed-offset statistics confirm Kafka acknowledgement while polling stays responsive. Rebalance generations invalidate stale acknowledgements. Deterministic SQL data errors are isolated to individual messages; transient SQL errors retain and retry the batch under backpressure.

## Verify

```powershell
cargo test
cargo clippy --all-targets -- -D warnings
.\scripts\prove.ps1 -Native
```

The live proof creates unique test events and temporarily changes configuration, starts a second instance, and stops/restarts the test SQL and Kafka containers. It restores the original configuration. It verifies TVP fan-out, foreign keys, filtering, both flush triggers, dynamic overrides, new mapping creation, malformed records, SQL row-error isolation, drain/restart, fresh-group replay, cross-table key uniqueness, authentication, emergency allocation, and outage recovery.

Evidence: `artifacts/full-proof.json`. The container proof (`python scripts/prove-container.py` after building the image) verifies readiness, buffered TVP writes on SIGTERM, SQL row counts, and exit code zero; its evidence is `artifacts/container-proof.json`. The earlier minimal proof is retained in `artifacts/proof.txt`. Live tests intentionally retain their SQL rows and dead letters for inspection.

CSS is bundled into the binary. Node is needed only when changing the interface:

```powershell
npm ci
npm run build:css
cargo build --release --locked
```

See [operations and deployment](docs/OPERATIONS.md) for environment settings, supported Kafka security build features, storage, SQL contracts, and shutdown behavior.

Dead letters rotate at `runtime.deadLetterMaxFileBytes` (default 100 MiB). External jobs may move or delete only `DATA_DIR/deadletters.closed.*.jsonl`; the service writes `deadletters.active.jsonl`. See [operations](docs/OPERATIONS.md#dead-letter-file-rotation) for exact limits and recovery behavior.
