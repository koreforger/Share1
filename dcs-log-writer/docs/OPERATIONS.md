# Operations

## Environment

| Setting | Default / purpose |
| --- | --- |
| `HTTP_BIND` | `127.0.0.1:8080`; non-loopback requires a token of at least 24 characters |
| `API_TOKEN` | Optional on loopback; bearer authentication for every `/api/v1` endpoint |
| `CONFIG_DIR` | `config`; contains `service.json`, last backup and transient save file |
| `DATA_DIR` | `data`; active and closed durable dead-letter segments |
| `SQL_PASSWORD` | Local demo password; database credential is never written by the config API |
| `SQL_USER` | Overrides User Id in the SQL connection string when set |
| `SQL_HOST`, `SQL_PORT` | Optional deployment overrides; Compose uses `sql:1433` |
| `KAFKA_BROKERS`, `KAFKA_TOPIC`, `KAFKA_GROUP` | Seed the configuration only when it is first created |
| `RUST_LOG` | `dcs_log_writer=info`; structured JSON tracing filter |

Saved configuration is validated at startup. API writes validate, sync a temporary file, retain a backup, and atomically rename the file. In-process edits are staged until mapping reload or pipeline restart. Direct external edits to `service.json` take effect on process restart; the control API operates on the API's saved document.

Each running instance must have its own configuration and data directories. All instances targeting the same database must use `dbo.DomainKeys` for the shared domain key space. Other applications writing domain keys must participate in the same allocator.

## SQL contract

Run `sql/init.sql` before starting ingestion. It creates the database, sequence, receipt table, normalized example tables, TVP types and example procedures. The initializer is repeatable and does not drop data or reset the sequence. The earlier `StoreTransaction` procedure is retained for the original smoke proof.

Mapped procedures accept the configured read-only TVP parameters and participate in the caller's transaction. They must use `SET NOCOUNT ON`, return no result sets, and must not perform autonomous external side effects or independently commit/roll back the caller's transaction. Parent-before-child writes belong inside the mapped procedure. The examples demonstrate that contract.

`dbo.IngestionReceipts` records `(Topic, PartitionId, OffsetId)` in the same SQL transaction as domain rows. Topic coordinates use binary collation so Kafka topics that differ only by case stay distinct. This schema accepts topic names up to 200 ASCII characters; longer names are rejected before startup/save. Keep receipts for as long as offsets may be replayed. Domain rows are not deduplicated by message content: the same business event intentionally published at a different Kafka coordinate is a different ingestion attempt and can be rejected by domain uniqueness constraints.

Both key modes reserve persisted SQL sequence ranges and cache them in Rust. Primary mode also obtains a session application lock, preventing two primary processes. Emergency mode omits that lock and supports concurrent disjoint reservations. Keys increase within an allocator's issuance stream; independently cached blocks cannot guarantee global wall-clock ordering. Gaps across tables and restarts are intentional.

The writer performs all SQL requests, including health probes and key reservations, on its single connection. Domain rows, coordinates and row ownership use native TDS TVPs, with no JSON row payload on the SQL connection. Native scalar types preserve integers, exact decimals, dates, offsets and nulls. TVP metadata and column order are cached per connection; reconnect after SQL type DDL. Existing installations must rerun `sql/init.sql` to add `dbo.IngestionBatchReceiptTvp` and `dbo.IngestionBatchRowTvp` before deploying this version.

## Reliability

Raw and transformed channels are bounded. Kafka assignments pause under backpressure while dedicated poll threads keep servicing broker callbacks. Processing concurrency is bounded by the worker count; each message retains the compiled mapping snapshot chosen when processing started.

Acknowledgements are tracked in delivery order per partition. Later completions cannot skip an earlier incomplete record. SQL commits or durable dead-letter writes precede offset eligibility. Offset commit callbacks and broker-confirmed committed-offset statistics confirm acknowledgement and retry failed commits without blocking the poll loop. Rebalances discard stale ownership generations; SQL receipts make replay safe.

Malformed JSON, missing required fields, invalid conversions, and deterministic SQL row errors are isolated. SQL row failures split a failing batch to find bad records while retaining good ones. Broker/connection/SQL availability failures are retried under backpressure. A mapping targeting unprovisioned SQL objects will keep retrying, report errors/not-ready, and requires correcting the mapping then restarting the pipeline to replay with the corrected snapshot.

Dead letters contain the original bytes and source coordinates. A file sync precedes acknowledgement. Files rotate by configured size; see the rotation policy below. Protect the directory because payloads may contain sensitive data.

SIGINT/SIGTERM stop fetching, drain transformations and timed batches, and commit completed offsets. A configured shutdown timeout forces cancellation of unfinished work and closes the SQL writer; uncommitted records replay. Broker teardown is additionally subject to librdkafka's network/session timeout. Use a service-manager stop timeout longer than the configured drain timeout.

`POST /actions/restart` performs that lifecycle inside the process while leaving HTTP up. Changes to HTTP binding, authentication, environment credentials or the executable require a process restart. A non-ready status is separate from liveness.

## Kafka security builds

The validated local test broker uses PLAINTEXT. Standard Kafka options are supplied in `runtime.kafkaSettings`, with offset-safety/group/assignment settings protected. Unknown options fail validation. `/api/v1/capabilities` reports the library's actual compiled feature list.

Standard builds include the `kafka-tls` feature for OpenSSL TLS and the SASL mechanisms supplied by librdkafka. Vendored OpenSSL builds require Perl and the platform's native build tools (including NASM on Windows). Build `--features kafka-gssapi` where Cyrus SASL/GSSAPI libraries and tools are installed. Mutual TLS is tested separately by `scripts/prove-mtls.py`; SASL/GSSAPI mechanisms are not covered by that proof. A deliberately minimal `--no-default-features` executable rejects TLS configuration early. See [the certificate guide](KAFKA-TLS.md) for exact settings, mounts, broker requirements and rotation.

For a TLS-enabled container:

```powershell
docker compose build --build-arg CARGO_FEATURES=kafka-tls consumer
```

Configure broker certificates/authentication through Kafka settings and mount required certificate files. For HTTPS on the management interface, place the service behind your authenticated TLS reverse proxy and keep bearer authentication enabled. CORS is intentionally not opened globally.

## Deploy and monitor

The executable embeds HTML, JavaScript and compiled CSS, so Node is not needed at runtime. Deploy the binary, a writable configuration directory, a writable data directory, credentials in the environment, and the SQL objects. A sample systemd unit is in `deploy/pulsebridge.service`; Windows can host the console executable through a service wrapper.

Scrape `/api/v1/metrics` with bearer authentication where enabled. It includes received/ignored/error/persisted/replayed counts, stored rows, SQL batch/errors/latency, size/timer flushes, key reservations/exhaustion, queue depths, dynamic mappings and partition lag. The console's per-second rates are averages since process start, not a throughput guarantee. No production throughput target has been benchmarked against an external database.

Validation artifacts are in `artifacts/full-proof.json`; the live proof is reproducible with `scripts/prove.ps1`. Run it only against the supplied test infrastructure: it deliberately exercises malformed records and dependency outages.

## Dead-letter file rotation

Set `runtime.deadLetterMaxFileBytes` through the Runtime screen or runtime API. The default is 104857600 bytes (100 MiB); accepted values are 1024 bytes through 1 TiB. Save, then drain/restart to activate the runtime setting. A lower threshold takes effect on the next rejected record after activation.

- `DATA_DIR/deadletters.active.jsonl` is the only writable segment. Never move, delete, truncate or rotate it externally.
- Before a new record would exceed the threshold, the service syncs and closes the active file, renames it to `deadletters.closed.<timestamp>.<counter>.jsonl`, and opens a fresh active file. A file that reaches the threshold is closed immediately.
- Records are indivisible JSON lines. A single record larger than the threshold is written intact into its own segment and immediately closed; that segment exceeds the configured size. Configure a limit comfortably above the maximum serialized rejection record. Payloads are byte arrays, so their JSON representation can be several times the original message size.
- Only `deadletters.closed.*.jsonl` files are safe for an external archive/delete job. The application never reopens or modifies those files. There is no automatic age retention or archive deletion, so arrange the external job and disk-space monitoring.
- Each rejected record is synced before Kafka completion. Write/sync/rotation failures leave it unacknowledged. A partial write poisons the active writer until process restart, avoiding further appends to an uncertain tail. A replay after a crash or failed sync can produce duplicate dead-letter entries.
- Startup streams only the active file, retaining at most 200 records in memory. A partial trailing line is separated before later appends; malformed lines are ignored during recovery. Closed archives are not scanned. The legacy `deadletters.jsonl` is streamed once and renamed to a closed segment on first upgraded startup; its data is preserved.
- During a process lifetime the API exposes the latest 200 rejected records, including records whose closed files have since been archived. After a process restart it recovers only the active segment (plus a legacy file during migration). Older archives are handled by external tooling. The retry endpoint only operates on this retained window, requires valid JSON, republishes to the first configured input topic, and does not delete the original record.

Allow only one process per DATA_DIR. The mutex serializes writes within that process; directories must not be shared between service instances. Docker keeps these files in its persistent service-data volume. To archive from the host, bind-mount DATA_DIR or mount that volume in the external job. On Linux file contents and directory renames are synced; Windows closes the handle before publishing the closed filename.

For example, after creating the archive directory, an external Windows job can move completed segments with:

```powershell
Get-ChildItem -LiteralPath 'C:\PulseBridge\data' -Filter 'deadletters.closed.*.jsonl' -File |
    Move-Item -Destination 'D:\PulseBridgeArchive'
```

Substitute the actual deployment paths and monitor the job for failures. No job is installed by the application. To reproduce the native scalar/rotation proof, build the native debug executable, initialize the supplied test dependencies, then run `python scripts/prove-tvp-rotation.py`. Evidence is written to `artifacts/tvp-rotation-proof.json`.
