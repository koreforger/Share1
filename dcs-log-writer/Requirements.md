# Software Requirements Specification (SRS): High-Throughput Kafka-to-SQL-Server 3NF Ingestion Service

**Document Status:** Draft v1.0

**Target Implementation Language:** Rust (single self-contained binary)

**Target Downstream Database:** Microsoft SQL Server (3NF relational schema, Stored Procedures, Table-Valued Parameters)

**Message Broker:** Apache Kafka

---

## 1. System Overview & Purpose

The service consumes high-volume, high-frequency JSON messages from Apache Kafka, filters out ignored messages via a `DoNotStore` flag, transforms flat or nested/array structures into normalized 3rd Normal Form (3NF) row sets, assigns database-wide strictly increasing `bigint` (`i64`) primary keys in code, and writes microbatched records sequentially to Microsoft SQL Server via a single writer using stored procedures and Table-Valued Parameters (TVPs).

It supports two execution paths per message type—a **fixed/compiled fast path** for stable schemas and a **config-driven dynamic mapping path** for new message types or rapid production overrides—alongside a **Web API and Web UI** for inspecting and editing configuration files.

---

## 2. Architecture & Concurrency Model

### 2.1 Pipeline Stages & Threading Model

The system uses explicit bounded channels between pipeline stages so backpressure propagates cleanly and Kafka consumer polling is never blocked by downstream parsing or SQL Server writes:

1. **Kafka Consumer Pool (`N_consumers` configurable threads/tasks):**
* Runs `N` configurable consumer workers subscribing to the target Kafka topic(s) using `rdkafka` (`StreamConsumer` or dedicated `BaseConsumer` polling threads with `tokio` async tasks).
* Keeps polling/fetching responsive so `max.poll.interval.ms` is not exceeded when downstream stages experience backpressure.


2. **Pre-Filter Gate (`DoNotStore` & Type Check):**
* Extracts the message `type` identifier and checks the `DoNotStore` boolean flag immediately.
* If `DoNotStore == true`: increments a dropped/ignored metric counter, skips schema transformation, key allocation, and SQL writes, and marks the message complete for offset tracking.


3. **Processing / Transformation Worker Pool (`M_workers` configurable threads/tasks per consumer or global pool):**
* Receives non-ignored raw messages via a bounded channel (`tokio::sync::mpsc` or `crossbeam` / `flume`).
* Routes each message by `type` and active mode (`fixed` vs. `dynamic` override).
* Parses JSON, extracts scalar fields and nested arrays (e.g., 1 transaction -> 3 payments -> multiple beneficiaries), and produces normalized 3NF row sets for one or more target tables.
* Assigns `i64` (`bigint`) primary and foreign keys before enqueueing to the writer.


4. **Single SQL Writer (`1` dedicated writer task/connection for the entire process):**
* **Strict sequential SQL write rule:** Only one writer task/thread executes SQL writes across the entire process; multiple threads **must not** concurrently write to SQL Server over multiple write connections.
* Receives transformed 3NF record sets via a bounded channel from the worker pool.
* Accumulates records into microbatches and flushes to SQL Server by invoking one or more stored procedures (using TVPs and/or ordered/transactional calls) when either:
* Buffered item/row count reaches `min_batch_size`, **or**
* Elapsed time since the batch started/last flushed reaches `max_batch_wait_ms`.




5. **Management Web API & Embedded UI (`axum` on `tokio`):**
* Exposes HTTP endpoints and a lightweight browser UI to read, validate, and edit mapping configurations on disk, manage `fixed`/`dynamic` overrides, inspect status/metrics, and trigger or coordinate restarts.



### 2.2 Offset Commits, Error Handling & Lifecycle

* **Offset safety:** Consumer offsets must not be committed ahead of durable SQL batch persistence. Track per-partition processed/acked offsets and commit safely on flush/shutdown/rebalance callbacks so crash restarts replay uncommitted data rather than silently losing records.
* **Malformed records:** Invalid JSON, missing required fields, or type-cast failures on a message must be caught per-message (logged with context, counted in error metrics, and optionally routed to a dead-letter topic/file) rather than crashing a worker thread or poisoning an entire microbatch.
* **Graceful shutdown & restart:** Handle `SIGTERM` and `SIGINT` (`tokio::signal`): stop polling new Kafka records, drain in-flight worker transformations, flush pending microbatches within a configured shutdown timeout, commit offsets, and exit cleanly.
* **Restart behavior:** Configuration edits made via the API/UI may require a process restart (or explicit reload where supported); the UI and API must clearly indicate whether an edit is staged/saved for restart or active in memory.

---

## 3. Functional Requirements

### 3.1 Kafka Consumption & Concurrency Configuration

* **FR-1.1:** Configure the number of Kafka consumer instances/threads and the number of processing worker threads (either per consumer or across the worker pool) in startup configuration.
* **FR-1.2:** Support standard Kafka broker settings (bootstrap servers, consumer group ID, topic(s), offset reset policy, security/auth settings as required).

### 3.2 `DoNotStore` Filtering & Message Type Routing

* **FR-2.1:** Every incoming message must expose or resolve a `type` attribute identifying its schema/mapping and a `DoNotStore` boolean flag.
* **FR-2.2:** Evaluate `DoNotStore` immediately upon type resolution. When `true`, ignore the message and proceed to the next record.
* **FR-2.3:** Route messages where `DoNotStore == false` using the `type` attribute.

### 3.3 Fixed Fast-Path vs. Dynamic Override per Message Type

* **FR-3.1:** Support defining **fixed/compiled structures** in Rust for stable, high-frequency message types so parsing and 3NF mapping execute with minimal runtime overhead and strong compile-time type checking.
* **FR-3.2:** Support a **dynamic override** mechanism (e.g., per-type `mode: "fixed" | "dynamic"` or `override_to_dynamic: true` in configuration).
* **FR-3.3:** When a message type has a fixed definition but its dynamic override is enabled in configuration, bypass the fixed struct path and execute the **dynamic configuration-driven mapping** for that type so production schema changes can be handled immediately without recompiling.
* **FR-3.4:** Once the fixed Rust structure is updated and redeployed, allow switching the message type back to `fixed` mode.

### 3.4 Configuration-Driven Nested JSON to 3NF Transformation

* **FR-4.1:** Store mapping definitions (extraction rules, nested/array paths, type conversions, target 3NF entities, and TVP/stored-proc mappings) in configuration files on disk (e.g., TOML or JSON).
* **FR-4.2:** Support flat JSON objects, nested objects, and nested arrays. A single source message may fan out into multiple normalized 3NF outputs (for example, one parent transaction record, multiple payment child records, and beneficiary records per payment).
* **FR-4.3:** Support path-based extraction rules (such as JSONPath-style expressions or pre-compiled path selectors) and explicit type coercion (strings, integers, `bigint`, decimals/numerics, booleans, timestamps/dates, and nullable fields).
* **FR-4.4:** Validate configuration files strictly against schema rules before persisting changes or starting/reloading the pipeline.

### 3.5 Database-Wide Monotonic `bigint` (`i64`) Key Generation

* **FR-5.1:** Generate all `bigint` (`i64`) primary and foreign keys in Rust code—**do not** rely on SQL Server auto-incrementing/identity columns to assign keys for ingested domain rows.
* **FR-5.2:** Keys must be **unique across the entire database** (not merely unique per table). Because keys are shared across all tables in the database, individual tables will have gaps in their key sequences while every issued key strictly increases (`next_key > previous_key` within the generator's stream).
* **FR-5.3:** Assign parent and child keys in Rust prior to SQL execution so foreign-key relationships across normalized 3NF tables (e.g., transaction ID -> payment ID -> beneficiary ID) are deterministic and consistent.
* **FR-5.4 (Primary / Low-Latency Mode):** Allocate keys from an in-memory monotonic counter (`AtomicI64`) backed by persisted/reserved block ranges so normal single-process operation incurs zero per-record SQL round-trips.
* **FR-5.5 (SQL-Backed / Multi-Instance Emergency Mode):** Provide a key dispenser backed by a SQL Server identity/sequence block mechanism (e.g., a dedicated SQL table with an `IDENTITY` column or `SEQUENCE` / block-allocation stored proc) that dispenses **blocks/ranges of `bigint` keys** so multiple running instances of the service can obtain non-overlapping, strictly increasing keys concurrently during emergencies without collisions. Any unused tail of a reserved block on shutdown/restart naturally becomes a key gap.

### 3.6 Microbatching & Single-Writer SQL Execution

* **FR-6.1:** Buffer transformed 3NF records in the single-writer pipeline and flush a microbatch to SQL Server when either:
* `batch_size >= min_batch_size`, **or**
* `elapsed_since_batch_start >= max_batch_wait_ms`.


* **FR-6.2:** Map each message type's output to one or more SQL Server stored procedures, passing batched rows via **Table-Valued Parameters (TVPs)** (or ordered/transactional stored-proc calls where parent-before-child ordering or multi-table writes are required).
* **FR-6.3:** Ensure all SQL write calls execute sequentially through the single writer.

### 3.7 Web API & Web UI for Configuration Management

* **FR-7.1:** Expose an HTTP API and a lightweight embedded Web UI allowing operators/developers to:
* View existing message type configurations, fixed vs. dynamic override states, and mapping rules.
* Create new message types, structures, extraction rules, and TVP/stored-proc mappings.
* Edit existing dynamic mappings and toggle `fixed` / `dynamic` overrides.


* **FR-7.2:** Validate edits before writing configuration files to disk; reject malformed configs with clear validation errors without corrupting active files.
* **FR-7.3:** Surface clear feedback on whether changes require a service restart to take effect (and optionally support a controlled restart/reload trigger).

---

## 4. Non-Functional Requirements

### 4.1 Performance & Throughput

* **NFR-1.1:** Handle high-volume, high-frequency Kafka streams using zero-copy/low-allocation parsing where practical, bounded channels for backpressure, and set-based TVP microbatches rather than row-by-row SQL inserts.
* **NFR-1.2:** Pre-compile or cache dynamic path/mapping rules on load rather than re-parsing rule expressions on every message.

### 4.2 Reliability & Operational Control

* **NFR-2.1:** Easy to deploy, run, monitor, and restart as a standalone binary (e.g., via `systemd`, Windows Service, or container runtime).
* **NFR-2.2:** Provide structured logging (`tracing`) and metrics covering consumer throughput/lag, `DoNotStore` drop counts, parse/mapping errors by message type, active dynamic overrides, key-block reservations/exhaustion, microbatch sizes, flush triggers (count vs. timer), and SQL stored-proc latency/errors.
* **NFR-2.3:** Secure the configuration Web API/UI appropriately (network binding/auth) since configuration edits alter data ingestion and stored-proc execution.

---

## 5. Recommended Rust Crates & Storage Details

### 5.1 Recommended Rust Libraries

| Area | Recommended Crate(s) | Role in System |
| --- | --- | --- |
| **Async Runtime & Channels** | `tokio`, `crossbeam` / `flume` | Async tasks, timers (`sleep`/`Interval`), bounded channels, and backpressure |
| **Kafka Client** | `rdkafka` | High-throughput Kafka consumer wrapping `librdkafka` |
| **JSON Parsing & Serialization** | `serde`, `serde_json` (optional `sonic-rs` / `simd-json` for heavy parsing) | Typed structs for fixed fast-path; dynamic `Value` trees & config serialization |
| **Dynamic JSON Querying / Paths** | `serde_json_path` or custom compiled path/rule evaluator | Evaluating configurable extraction rules over nested JSON & arrays |
| **Config Files & Validation** | `toml` or `serde_json`, `validator` / custom schema checks | Persisting and validating mapping rules and `fixed`/`dynamic` overrides |
| **Atomic Key Counter** | `std::sync::atomic::AtomicI64` | Lock-free monotonic `i64` key allocation within a reserved block |
| **SQL Server Driver** | `tiberius` (with `tokio-util` compat / `rustls` or `native-tls`) | Pure-Rust async TDS client for SQL Server stored procs, parameters, and TVPs |
| **Decimal & Date/Time Types** | `rust_decimal`, `chrono` or `time` | Exact financial/numeric types and timestamps mapped to SQL Server types |
| **Web API & Embedded UI** | `axum`, `tower-http`, `rust-embed` (or `include_str!`) | HTTP config API + single-binary embedded HTML/JS/CSS configuration UI |
| **Observability & Shutdown** | `tracing`, `tracing-subscriber`, `metrics` / `prometheus` | Structured logs, counters/histograms, and signal/graceful-shutdown handling |

### 5.2 Storage & Persistence Details

* **Configuration Storage (Filesystem):**
* Store mapping files, type definitions, and override flags in a dedicated configuration directory on disk (version-controlled in Git/deployment pipelines and editable via the Web API/UI).
* Write changes atomically (validate -> write temp file -> `fsync`/rename) and retain backups or validation history so bad edits cannot leave partial files.


* **Key Generation Storage (In-Memory + Optional SQL Block Dispenser):**
* **Normal / In-memory block mode:** Maintain an `AtomicI64` current key and a ceiling/end-of-block `i64` in memory. When exhausted (or on startup), reserve the next contiguous `i64` range (e.g., `100,000` IDs) so all tables draw from a single global key space with monotonic progression and gaps across restarts/tables.
* **Emergency multi-instance SQL mode:** Use a dedicated SQL Server key-block table (with an `IDENTITY` column or `SEQUENCE` / stored procedure) that atomically allocates a `bigint` range `[BlockStart, BlockEnd]` per request. Each service instance caches its current assigned block in memory and requests a new block from SQL only when its local range is exhausted—keeping SQL round-trips rare while guaranteeing zero key collisions across multiple running instances.


* **Target Relational Storage (SQL Server 3NF):**
* Normalized parent/child tables (e.g., Transactions, Payments, Beneficiaries) populated via stored procedures accepting TVPs, with parent IDs generated and linked to child rows in Rust before batch execution.



---

## 6. Local Docker Test Environment Requirements

To run and test the full pipeline locally without external dependencies, provide a Docker Compose setup containing:

1. **Apache Kafka (single-node KRaft broker):** Configured with internal and host-advertised listeners so the Rust binary running locally (or in a container) can produce/consume topics reliably.
2. **Microsoft SQL Server (`[mcr.microsoft.com/mssql/server](https://mcr.microsoft.com/mssql/server)`):** Configured with `ACCEPT_EULA=Y`, `MSSQL_SA_PASSWORD`, and sufficient memory/CPU limits.
3. **Database Initialization Step:** An automated setup script/container that runs after SQL Server is healthy to create the test database, 3NF tables, TVP types, stored procedures, and the SQL key-block table/sequence.
4. **Optional Kafka Tooling & Test Harness:** A lightweight Kafka UI/CLI and a test producer/assertion suite to verify `DoNotStore` skipping, fixed vs. dynamic overrides, nested array fan-out into 3NF TVPs, batch flushing by size vs. elapsed time, monotonic cross-table `bigint` keys (including multi-instance emergency SQL block allocation), and config API/UI edits.