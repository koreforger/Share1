# Install, configure and run

## Choose a deployment

The simplest supported setup runs the application, Kafka and SQL Server in Docker. A native Windows executable can instead use the same Docker test dependencies. SQL Server Developer and the example credentials are for development; provision your own database, broker, credentials and certificates for deployment.

Start in the repository root. Required ports for the examples are 8080 (HTTP), 19092 (Kafka) and 14335 (SQL). Docker Desktop must use Linux containers and have enough memory for SQL Server (the example allows 3 GB for SQL alone). Keep persistent volumes when upgrading.

## Docker installation

Install Docker Desktop and enable its Linux engine. Verify `docker version` and `docker compose version` before continuing. The Dockerfile builds Rust, librdkafka and OpenSSL, then embeds the web assets in the executable. No host Rust, OpenSSL, Python or Node installation is required to run Compose.

Create a `.env` file in the repository root, excluded from source control:

```dotenv
SQL_PASSWORD=ReplaceWithYourStrongSqlPassword123!
API_TOKEN=ReplaceWithARandomTokenAtLeast24Characters
```

The SQL password initializes a new SQL volume; changing the variable later does not change an existing SQL login password. Keep the application environment and database password synchronized.

```powershell
docker compose up -d --build
docker compose ps
docker compose logs -f consumer
```

Compose waits for SQL and Kafka, provisions `DcsDemo`, TVPs and procedures with `sql/init.sql`, and creates `demo.transactions`. Open <http://127.0.0.1:8080> and enter your API token. The initialized application configuration and dead letters persist in the `service-data` volume. SQL and Kafka have separate named volumes.

```powershell
Invoke-RestMethod http://127.0.0.1:8080/health/live
Invoke-RestMethod http://127.0.0.1:8080/health/ready
docker compose stop consumer
docker compose up -d consumer
docker compose down
```

`stop` requests a graceful drain. `down` removes containers and the network but preserves volumes. Do not use `down -v` unless intentionally deleting the test data.

## Native Windows installation

Install Rust with the MSVC toolchain, Visual Studio Build Tools with Desktop development with C++, CMake, Perl, and NASM on PATH. TLS is included by default; vendored OpenSSL needs Perl and native build tools, with NASM used by the Windows OpenSSL build. Use a Developer PowerShell so the compiler/linker are available. Docker Desktop still hosts the example database and broker. Python 3 is only required for proof scripts; Node is only needed to rebuild CSS.

```powershell
rustc --version
cargo --version
cmake --version
perl --version
nasm -v
$env:SQL_PASSWORD = 'YourDatabasePassword'
.\scripts\run.ps1
```

This builds the executable, initializes Docker dependencies and serves on `127.0.0.1:8080`. Alternatively:

```powershell
cargo build --release --locked
docker compose up -d sql-init kafka-init
$env:CONFIG_DIR = 'C:\PulseBridge\config'
$env:DATA_DIR = 'C:\PulseBridge\data'
$env:SQL_PASSWORD = 'YourDatabasePassword'
.\target\release\dcs-log-writer.exe validate
.\target\release\dcs-log-writer.exe serve
```

`validate` creates defaults if no configuration exists and validates the document without testing network access. Ctrl+C drains and exits. For unattended deployment use a Windows service wrapper with the same working directory/environment and a stop timeout longer than the application drain timeout. The executable does not implement the Windows Service Control Manager protocol itself.

On Linux, either use the Docker image or build with Rust, a C/C++ toolchain, CMake, Perl and pkg-config. A systemd example is in [deploy/pulsebridge.service](../deploy/pulsebridge.service). Copy the compiled executable plus writable config/data directories; web files are embedded.

## Configuration workflow

The first start creates `CONFIG_DIR/service.json`. Its top-level fields are `revision`, `runtime`, and `mappings`. See [the schema](http://127.0.0.1:8080/api/schema) for the complete contract and [operations](OPERATIONS.md) for every environment variable. Do not put SQL passwords into the document: use `SQL_PASSWORD` (and optionally `SQL_USER`).

For an existing instance, use the console or API. Read `GET /api/v1/config`, edit its runtime or mappings, and send the current revision as a quoted `If-Match` value, for example `If-Match: "12"`. A stale client gets 412; read and reconcile before saving again. Saves are staged on disk. Mapping-only changes activate through `POST /api/v1/actions/reload`. Runtime changes need `POST /api/v1/actions/restart`, which drains the old pipeline while HTTP stays available. Poll `/api/v1/state` until `ready` is true and `activeRevision == revision`. See [API client examples](API.md).

You can edit `service.json` while the process is stopped, then run `validate` before starting it. Direct file edits require a process restart; the API's restart action uses its saved in-memory document. Environment broker/topic/group values only seed a new document, so changing those variables does not replace existing saved configuration.

| Runtime field | Purpose / default |
| --- | --- |
| `brokers`, `topic`, `consumerGroup` | Bootstrap addresses, comma-separated topics, durable consumer group |
| `consumers`, `workers` | Kafka polling threads (1) and bounded transformation concurrency (4) |
| `rawChannelCap`, `batchChannelCap` | Bounded queue capacities (1024 / 512) |
| `minBatchSize` | Flush when rows or messages reach 100 |
| `maxBatchWaitMs`, `maxBatchRows` | Timer (120 ms) and row ceiling (10000) |
| `maxMessageBytes` | Input ceiling (1048576 bytes) |
| `deadLetterMaxFileBytes` | Dead-letter segment rotation threshold (104857600 bytes); see operations for oversized-record policy |
| `keyMode`, `keyBlockSize` | `in_memory_block` or `sql_emergency_block`; reserve 100000 keys |
| `shutdownTimeoutMs` | Drain deadline (30000 ms); allow extra service-manager time for broker teardown |
| `sqlConnString` | SQL ADO connection string without password |
| `kafkaSettings` | String-to-string librdkafka options, including certificate authentication |

Container addresses are `kafka:9092` and `sql,1433`; native addresses are `127.0.0.1:19092` and `localhost,14335`. A deployed Kafka cluster's advertised addresses must all be reachable from the application. Bootstrap reachability alone is insufficient.

## Publish and verify

Use **Publish 12 demo messages** in the console. Eight nested messages should persist as 48 normalized rows and four should increment the ignored count. A successful publish means Kafka accepted the message; follow the state/events or query SQL to confirm persistence.

For the small message type, the native CLI is:

```powershell
.\target\release\dcs-log-writer.exe publish install-check-001 12 demo.transaction.v1
```

Use a new run ID each time to avoid the examples' business uniqueness constraints. `/health/live` reports HTTP liveness; `/health/ready` reports dependency and pipeline readiness (503 during outages/draining). Both are unauthenticated and expose no credentials. Versioned endpoints, including Prometheus `/api/v1/metrics`, require the configured bearer token.

## Certificate authentication and deployment

Follow [Kafka mutual TLS](KAFKA-TLS.md) to mount the CA, client certificate and private key and configure the consumer. Deploy SQL objects before adding mappings. Restrict private-key/config/data access to the service account; protect dead letters because they contain original payloads. Back up SQL, configuration and durable dead-letter segments. Keep receipts for the full replay horizon.

For remote management, use an HTTPS reverse proxy and a strong `API_TOKEN`. Non-loopback `HTTP_BIND` requires at least 24 characters. The bundled Compose host ports remain loopback-only.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Port 8080 already in use | Stop the other native/container instance or choose another `HTTP_BIND` and published port |
| SQL login failed after `.env` edit | Existing SQL volumes retain the original login password |
| Saved changes have no effect | Compare saved and active revisions; reload mappings or drain/restart |
| Kafka connects then cannot consume | Advertised broker DNS/ports, certificate SANs, group/topic ACLs and group assignment |
| Rows continually retry | SQL table/type/procedure provisioning and procedure contract; inspect structured logs |
| Invalid message disappears from queue | Inspect `/api/v1/deadletters`; durable rejection precedes offset acknowledgement |
| TLS build fails on Windows | Check MSVC, CMake, Perl and NASM; use the Docker build to avoid host build dependencies |

The live proof deliberately interrupts test dependencies. Run it only against the supplied test environment: `scripts/prove.ps1`. Certificate proof instructions are in [KAFKA-TLS.md](KAFKA-TLS.md).

When upgrading an existing database, rerun `sql/init.sql` before deploying the native-TVP version. It adds the two internal TVP types without resetting receipts or keys. Never change a TVP definition underneath an active connection; restart the pipeline after planned SQL type migrations.
