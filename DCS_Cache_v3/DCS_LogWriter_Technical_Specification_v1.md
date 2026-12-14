# DCS Log Writer — Technical Specification

Version: 1.0  
Date: 4 December 2026  
Status: implementation specification; operational integration decisions are listed in section 23.

## 1. Purpose and agreed scope

Build a C# service that consumes JSON messages from Kafka, filters messages explicitly marked DoNotLog, maps selected fields into typed rows, and executes configured SQL Server 2025 stored procedures using table-valued parameters (TVPs). Procedures insert directly into final, date-partitioned tables. Memory OLTP, staging tables, and scheduled drain procedures are excluded.

The existing monthly database rotation remains owned by the existing rotation process. This application selects between normal and switchover connections and integrates with that process; it does not rename, truncate, or recreate monthly databases.

### 1.1 Binding requirements

- Messages with Boolean `$.DCS.Admin.DoNotLog = true` are intentionally discarded. Missing or false means process.
- `$.DCS.Admin.Classification.MessageType` selects a configured procedure and mapping.
- A message normally produces 2–3 rows, with approximately 15 as the expected worst case. This is a workload assumption, not permission to truncate larger messages.
- Rows can have up to 200 columns. Mapping and TVP metadata must support this.
- Ordinary extraction and array expansion require configuration only; complex transformation can use a registered C# mapper.
- Exactly one application ingestion procedure call may execute at a time in the deployed active writer.
- SQL slowdown or failure must cause bounded buffering and Kafka backpressure.
- At-least-once processing is required. Occasional duplicates are acceptable. Silent loss is unacceptable.
- Store KafkaKey for investigation; do not impose uniqueness on it or perform ingestion deduplication.
- Monitor sustained Kafka lag growth and issue incident and recovery notifications.
- During the configured monthly switchover period, normally day 1 from 00:00 until 00:30, use the alternate connection.

### 1.2 Reliability boundary

The application prevents acknowledging messages before durable SQL success or durable quarantine. This guarantee depends on Kafka retention, reliable SQL storage/backups, fully durable SQL transactions, and quarantine storage surviving the specified failure domain. It cannot recover records removed by Kafka retention before processing or committed data subsequently destroyed by infrastructure or database rotation.

DoNotLog is the explicit intentional exclusion. All other unprocessable messages remain uncommitted or are preserved in durable quarantine for replay.

## 2. Technology and solution layout

Target .NET 10, C#, Windows x64 initially. Use the Generic Host with Windows Service integration and an ASP.NET Core host for private health/status/metrics endpoints. Business logic must also run as a console process for development and qualification.

Dependencies:

| Technology | Role |
| --- | --- |
| Confluent.Kafka | Kafka consumer and metadata |
| Microsoft.Data.SqlClient | SQL connections, commands, TVPs |
| System.Text.Json | JSON parsing and mapping |
| System.Threading.Channels | Bounded inter-component queues |
| Microsoft.Extensions.Options | Bound, validated immutable startup options |
| TimeProvider | Testable time, timers, schedules |
| System.Diagnostics.Metrics / OpenTelemetry | Counters, histograms, export |
| ASP.NET Core health checks | Liveness/readiness |
| xUnit or established team test framework | Unit and integration tests |

Pin exact supported package versions and the .NET SDK in the implementation repository; commit a dependency lock file. Select versions verified compatible with .NET 10 during implementation, rather than using floating versions in production. No Orleans or distributed cache is required.

Suggested projects:

- `Dcs.LogWriter.Contracts`: immutable envelopes, mapping models, interfaces, error categories.
- `Dcs.LogWriter.Core`: mapping compilation, batching, completion tracking, routing policy, incident evaluation.
- `Dcs.LogWriter.Kafka`: consumer ownership, pause/resume, offset commits, lag sampling.
- `Dcs.LogWriter.Sql`: schema validation, TVP serialization, stored procedure execution, destination verification.
- `Dcs.LogWriter.Quarantine`: durable file store and replay reader.
- `Dcs.LogWriter.Host`: composition root, worker lifecycle, health/status endpoints, configuration.
- `Dcs.LogWriter.Tests`: domain tests and adapters tested through contracts.
- `Dcs.LogWriter.IntegrationTests`: real Kafka and SQL Server qualification.
- `sql`: illustrative contracts, versioned deployment scripts, validation queries.
- `docs`: deployment guide, mappings guide, runbooks, benchmark results.

Dependency direction: adapters depend on Core/Contracts; Core does not depend on Kafka or SqlClient. Constructor injection is mandatory. Avoid a generic repository abstraction around stored procedures, static service locators, mutable global state, or reflection in the per-field hot path.

## 3. Runtime topology and ownership

The host runs these logical loops:

1. Kafka owner loop: all Consume, Pause, Resume, Commit and assignment-related operations.
2. Processing coordinator: serial parsing/mapping, open batches, scheduling, source-message lifecycle.
3. SQL writer: one frozen batch at a time, including retries and fault isolation.
4. Monitoring loop: observes snapshots and evaluates incidents independently of SQL execution.

Bounded input and acknowledgement channels connect the loops. Ownership transfers are explicit; payloads and row buffers cannot be mutated after transfer. Kafka callbacks must not wait for SQL work. No unbounded Task.Run per message.

Start with one mapping worker. Permit later bounded parallel mapping only if measurements identify mapping as the bottleneck and completion/ownership tests remain valid. Serial SQL execution is invariant even if mapping becomes parallel.

The processing coordinator must continue receiving SQL acknowledgements when input is paused. The Kafka owner must continue draining completion/control messages and polling while SQL is unavailable. Channel use must not create circular waits: never block the Kafka owner indefinitely on a full work queue.

## 4. Core data contracts

### 4.1 ConsumedEnvelope

Contains consumer topic, partition, offset, assignment epoch, received UTC time, broker timestamp when available, Kafka key/headers as raw bytes, and owned UTF-8 payload bytes. Include an internal monotonically increasing receive sequence per assignment. Track actual buffer allocation bytes for capacity accounting.

Consumer metadata is authoritative for offset acknowledgement. Embedded `DCS.Admin` metadata may describe an upstream Kafka hop and must never control consumer commits.

### 4.2 MessageWork

Contains consumed identity, business KafkaKey, mapping version, pending output-group count, failure state, and batch memberships. A work item is complete only after every required output group succeeds or the original message is durably quarantined under the specified policy. The configured discard path also completes work.

### 4.3 PreparedMessage

Contains one or more named row collections, all originating from one source message. Each row carries business KafkaKey and output collection/ordinal where those columns exist in the configured TVP. Retain the raw payload until completion because fault isolation and quarantine may need it.

### 4.4 FrozenBatch

Contains batch ID, mapping/version, procedure identity, TVP metadata and immutable rows, ordered source memberships, creation/oldest-message times, byte estimate, and destination state. States: Ready, Attempting, Retrying, Isolating, Succeeded, Quarantined, AbandonedForReplay. Only SQL writer changes execution states.

Prefer one procedure with multiple TVPs when a message generates multiple related tables. Version 1 configures one procedure per message type, making all outputs for a message part of the same SQL transaction. Separate procedures per message are an optional later extension requiring an explicit multi-write completion model.

## 5. JSON filtering and mapping semantics

Parse once into a short-lived JsonDocument. Read filter and classification from that parsed document, then map all collections before disposal. Do not retain JsonElement references after the document is disposed. Skip mapping completely for valid DoNotLog=true messages.

Boolean rules: missing/false processes; true discards; null, string `"true"`, numeric values and other unexpected types are validation errors by default. Do not silently coerce them. Malformed JSON cannot be reliably inspected for DoNotLog and must be quarantined.

MessageType must be a non-empty bounded string. Matching is ordinal and case-sensitive by default. Unknown types are preserved and alerted, not silently skipped. Kafka tombstones are quarantined unless a topic-specific intentional-discard policy is explicitly configured.

### 5.1 Supported path grammar

Version 1 supports root object paths, array collection paths, and current-element relative paths. Examples: `$.DCS.Admin.KafkaKey`, `$.Transaction.Timestamp`, `$.Payments`, `@.Amount`. Array element iteration belongs to the collection definition. Do not implement arbitrary JSONPath filters, recursive descent, expressions or script evaluation.

Compile paths into property access segments at startup. Reject unsupported syntax. Support an escaped/bracket property notation if real field names contain dots; otherwise reject those paths clearly rather than misinterpreting them.

### 5.2 Collection semantics

- A root collection emits one row.
- An array collection emits one row per element; root fields can be repeated into each row.
- Separate arrays produce separate named collections and TVPs, never an implicit Cartesian product.
- Missing optional array means zero rows. Missing required array fails mapping. A non-array value fails validation.
- Output ordinal is zero-based within each collection and stable across retries.
- Validate all collections before adding any rows from a source message to a batch.
- If all collections emit zero rows, quarantine by default unless the mapping explicitly permits this intentional zero-output outcome.
- Configure an expansion validation ceiling above the expected 15 rows if needed. Exceeding it preserves the entire message; never truncate.

### 5.3 Type rules

Each column declares SQL type, nullability, length and decimal precision/scale where applicable. JSON numbers must convert without silent overflow or precision loss. Numeric/date strings require an explicit conversion option. Use invariant culture. Distinguish missing from explicit null before applying defaults. Reject overlength strings instead of truncating. Check Unicode lengths according to SQL storage semantics, including supplementary characters. Validate binary sizes and Guid formats.

Datetime mappings must declare whether incoming values contain offsets and how offsetless values are interpreted. Normalize to the agreed partition timezone before writing datetime2 where required; preserve the original instant in another column if the business schema requires it. Do not infer timezone from the service machine.

### 5.4 Custom mapper contract

`IMessageMapper` accepts a read-only JSON document/context and a CancellationToken and returns a fully validated PreparedMessage. The default implementation is configuration driven. Custom mappers are registered by stable name through dependency injection and must declare their output schema version.

Custom mappers must be deterministic for a given input/configuration, CPU-bound, bounded in allocation and output size, and free of network/database calls and external side effects. Complex external enrichment is outside this writer. No runtime download or execution of arbitrary plugin assemblies in version 1.

## 6. KafkaKey and traceability

Use non-empty embedded `$.DCS.Admin.KafkaKey` when provided. Otherwise construct a stable consumed identity from topic, partition and offset using an unambiguous format; include a configured cluster identifier if records from multiple clusters can reach the same tables. A structured representation or length-prefixed encoding avoids delimiter collisions.

The destination Kafka offset cannot be known before publishing; embedded offset fields may identify the source hop. Preserve business KafkaKey separately from actual consumed coordinates. A producer-generated UUID is also a valid business key when retained through retries.

Recommended destination columns, subject to the real table contract:

| Column | Meaning |
| --- | --- |
| KafkaKey | Business/source identity; non-unique |
| ConsumerTopic, ConsumerPartition, ConsumerOffset | Exact consumed origin |
| OutputCollection, OutputOrdinal | Distinguish legitimate multiple rows |
| WriterBatchId | Correlate a SQL attempt's batch |
| IngestedAtUtc | Operational receipt/insert time |

Do not use KafkaKey as a unique TVP key, primary key or unique index. If target tables need a primary key, use their existing independent row identifier. Avoid indexing KafkaKey by default unless investigation queries justify the write cost.

## 7. Batch construction and scheduling

Open batches are keyed by mapping ID/version and procedure/TVP schema. Destination is selected at dispatch, not JSON receipt; after a batch has started an attempt, destination handling follows section 12.

Configurable initial tuning values, not throughput guarantees:

| Setting | Initial candidate |
| --- | --- |
| Maximum source messages per batch | 500 |
| Maximum total output rows per batch | 2,000 |
| Maximum estimated batch bytes | 8 MiB |
| Maximum batch wait | 250 ms |
| SQL command timeout | 30 seconds |
| Kafka offset commit interval | 1 second |

Count rows across all TVPs. Add a complete source message atomically. If adding it exceeds a target, seal the existing batch first. A single valid message larger than a soft target can form its own batch within global safety limits. Hard payload/output limits cause quarantine, never partial acceptance.

Timers are based on oldest source receipt time using monotonic elapsed time. Maximum wait is a flush eligibility target, not an end-to-end SLA during SQL outages or overload.

Use oldest-due-first scheduling with a rotating tie-breaker. Flush partially filled old batches when global buffer pressure rises. Cap total open/ready batches. Include the retrying batch and completion bookkeeping in capacity limits.

Frozen batches retain exact source-message membership so they can be split only at message boundaries. A timer may seal a batch, but only the single writer dispatches it. No concurrent retry and new write.

## 8. Backpressure and memory budget

Set explicit limits for source messages, raw payload bytes, estimated mapped bytes, frozen/active batches and outstanding completion entries. Release reservations only when work completes or is abandoned for Kafka replay. Measure managed memory separately; estimates require headroom for JSON DOMs, strings, row objects and native Kafka allocations.

Example initial total in-flight application budget: 128 MiB with pause at 80% and resume below 50%, subject to qualification. This is not a process working-set limit. Set Kafka native queue and fetch limits explicitly and reserve extra headroom for already-fetched records, a maximum-size message and control events.

Pause when any high watermark is reached, SQL is in an outage state, quarantine cannot persist a failed message, operator pause is active, or routing is unsafe. Resume only after all pause reasons clear and low-watermark conditions hold. Track reasons independently so recovery of SQL does not override an operator pause.

The Kafka owner must reserve capacity before accepting another application record. Keep a bounded overflow slot for a record returned during a pause transition. If necessary pause all assignments, finish queue handoff while servicing callbacks/control traffic, then continue timed Consume calls. Do not drop a record because TryWrite fails.

Set MaxPollIntervalMs above the measured maximum normal owner-loop delay; never use it to justify blocking on an unbounded SQL operation. SQL worker delays do not block owner-loop Consume calls. Commit calls have finite client timeouts below the polling liveness budget.

## 9. Offset tracking and commits

Configure EnableAutoCommit=false and EnableAutoOffsetStore=false. Use explicit batched offset commits from the Kafka owner loop. AutoOffsetReset defaults to Error: first deployment requires explicit earliest/latest/timestamp initialization; an expired checkpoint must not silently jump to latest.

Maintain, per topic-partition and assignment epoch, an ordered deque of delivered records and completion flags. Register a message before dispatching it to processing. Completion events identify exact coordinates plus epoch.

When completion arrives, mark its entry complete. Remove completed entries only from the head. The next safe commit offset is the offset of the last removed entry plus one. Kafka offsets need not be numerically consecutive because of compaction or transaction/control records; track order of delivered records, not an invented integer sequence of every offset.

Example: delivered offsets 100, 101 and 105. If 101 and 105 finish but 100 has not, no progress passes 100. When 100 finishes, committing 106 is safe, provided all previously delivered entries have completed.

Commit each advanced partition watermark periodically and on bounded graceful shutdown/revocation. Retry failed commits while ownership is valid; never convert a failed commit into data failure or discard already-written records. A crash can replay since the last successful commit. Snapshot metrics must distinguish consumed position, SQL-completed watermark and broker-committed watermark.

DoNotLog completion still obeys the head rule. Use explicit offset lists; do not use an API overload that commits current consumed positions.

## 10. Rebalance, restart and lifecycle

Each assignment increments a local epoch. New assignment tracking starts at the broker-selected start position. On revocation, stop scheduling work for revoked partitions, commit only their already-completed watermarks while allowed, and invalidate outstanding epoch entries. Do not block the callback waiting for SQL.

Queued revoked work is removed and its capacity released. A batch containing revoked and still-owned messages is rebuilt before execution, dropping revoked work for replay. An already executing SQL attempt may finish; ignore completion for revoked epochs. Its persisted rows can be replayed as duplicates by the next owner.

On partitions lost, do not attempt ownership-dependent commits. Ignore stale completions. Account for their buffers until the writer releases them.

Version 1 permits one active deployed writer. A local named mutex prevents accidental duplicate service instances on one host. Kafka group membership alone does not enforce global single-writer behaviour across machines: a deployment guard must prevent a second host running the same writer. Automatic multi-host failover is out of scope until leader fencing is specified.

Graceful shutdown: stop new intake, pause assignments, flush prepared work within a configurable deadline (initial candidate 60 seconds), process success events, commit safe offsets, close consumer, dispose buffers. If SQL remains unavailable at deadline, leave unfinished work uncommitted and exit. Cancellation/timeout is not evidence that SQL rolled back; replay may duplicate.

## 11. SQL contract

Each configured procedure accepts one or more READONLY TVPs with exact user-defined table types. Set CommandType.StoredProcedure, SqlDbType.Structured and explicit TypeName. Serialize with SqlDataRecord enumeration or DbDataReader; benchmark DataTable only if simpler and allocation costs are acceptable. Cache immutable SqlMetaData arrays per mapping version. Avoid per-row reflection and AddWithValue-based scalar inference.

Procedure behaviour:

1. SET NOCOUNT ON and SET XACT_ABORT ON.
2. Start an explicit transaction.
3. Validate destination identity/month and contract version if configured.
4. Execute set-based INSERT ... SELECT with explicit source/destination columns for every TVP.
5. Commit fully durably.
6. Return a single documented success acknowledgement, including accepted row counts per collection and destination identity.
7. On error, roll back if necessary and THROW. Never swallow an error or return success after partial work.

The procedure owns the transaction; do not wrap it in an ambient TransactionScope. Runtime DDL is prohibited. Reject or fail startup when DELAYED_DURABILITY is FORCED; production should use DISABLED. SQL success means command completion after commit and valid acknowledgement. A return value/row count produced before a later failure does not complete the batch.

SQL timeouts and broken connections are ambiguous: retry the same input. A rollback-confirmed failure is distinct from an unknown outcome. Procedures must tolerate duplicate rows and repeated calls. Triggers or external side effects must also tolerate replay or be excluded from this path.

### 11.1 Partition responsibility

The database owns partition functions/schemes and indexes. The procedure inserts into the table normally; SQL routes by the full mapped date/datetime value. The application does not select a partition number or issue partition DDL.

DBA deployment must create the month's daily boundaries before traffic and verify actual routing on day boundaries, month end and leap day. Define whether extra technical catch-all partitions are allowed; SQL partition functions can include edge partitions beyond occupied daily ranges. A month-membership CHECK constraint or procedure validation must prevent out-of-month records landing silently in an edge partition if that would violate the database contract.

Avoid unnecessary indexes on high-write tables. Transaction log throughput, log growth, index maintenance, compression, storage latency and reader contention remain database qualification concerns even though direct writes are assumed fast enough for this design.

### 11.2 Startup validation

For both configured destinations validate connectivity where currently expected online, procedure existence, schema version, parameter names/directions, TVP types, column ordinals/types/length/nullability/precision/scale, required permissions, database durability, and destination identity. An inactive monthly destination may be temporarily unavailable; expose it as unvalidated and require successful validation before its first dispatch. Never treat a connectivity failure as successful schema validation.

Validate dependencies at deployment as well as startup. The writer account needs EXECUTE and appropriate REFERENCES permission on TVP types, metadata visibility for its contracts and read permission on destination status. It does not need db_owner or permission to rotate databases.

## 12. Monthly switchover and destination identity

Configuration specifies timezone ID, day-of-month 1, local start 00:00, duration 30 minutes, and normal/alternate connection references. Start is inclusive and end exclusive. Resolve schedules using TimeProvider UTC and the configured timezone; reject ambiguous/invalid schedules where relevant. Africa/Johannesburg is the expected deployment choice but remains configuration.

At dispatch choose the scheduled destination for a never-attempted batch. Let an executing command finish across a clock boundary; do not cancel merely because the period ended. All later dispatches use the new schedule unless blocked by routing safety.

### 12.1 Required rotation integration contract

Database names are moving aliases in the existing rotation. A connection-string name alone cannot identify the physical/logical month across retries. Provide a read-only destination status contract through a stable control database/view/procedure or equivalent existing operational mechanism. It must resolve a logical calendar month/generation to its current endpoint and indicate readiness plus schema contract version. The writer does not own the rotation.

Before a batch's first attempt, verify the selected database's logical month/generation. Bind it to that identity. The ingestion procedure should verify an expected identity parameter in the same transaction before inserting. Rotation must coordinate with active ingestion transactions so a rename/recycle cannot redirect a transaction into a different generation. A separate preflight check alone is insufficient because it races with rotation.

On retry after an ambiguous outcome, resolve the same bound logical destination to its current database name, revalidate and retry there. Do not blindly reuse a connection string whose database name may now identify another month. On process crash the in-memory destination binding is lost; replay follows the explicit late-message policy below. Occasional duplicate placement does not justify acknowledging an incorrectly routed insert.

If this integration is unavailable, stop/hold unsafe writes during rotation and require an operator to establish a safe route. Do not invent readiness from elapsed time. At the configured end, an unready normal destination causes pause and alert. Extending alternate writes is allowed only through an explicit configured/operator routing decision and matching database readiness.

### 12.2 Late events and switchover contents

Schedule routing determines the connection used for current intake. It does not define where old event timestamps belong. Configure an explicit event-month policy. Safe initial policy: quarantine out-of-month events with their original payload until the existing historical-month routing procedure is integrated. Never overwrite event timestamps to make them fit the current month.

If the alternate database intentionally accepts current-month data during maintenance, its procedure/status contract must declare that accepted month. The existing owner must specify who later moves/unifies these rows and how queries include them. This specification does not silently add a cross-database merge job.

Database pools must not preserve a stale route after alias changes. Close affected connections and clear the relevant pool when the rotation generation changes; reopen and validate identity. Avoid clearing all pools on every normal batch.

## 13. SQL failure classification and retry

Use a central classifier based on SqlException numbers, connection state and phase. Maintain a tested allowlist of retryable errors; do not classify by message text alone.

| Category | Action |
| --- | --- |
| Connection/server unavailable, transient transport | Pause intake; retry |
| Deadlock or documented retryable transaction conflict | Retry frozen batch |
| Timeout / lost success response | Treat as unknown outcome; retry with duplicates allowed |
| Invalid object/type/procedure, permission, incompatible schema | Configuration incident; pause, do not quarantine all traffic |
| Data conversion, truncation, row CHECK failure attributable to payload | Isolate source messages |
| Wrong destination generation/month caused by routing | Refresh route or pause; do not label entire backlog malformed |
| Unexpected unclassified failure | Pause and alert; preserve batch |

Backoff initial candidate: 1 second exponential growth to 30 seconds, with jitter. Retry indefinitely for transient outages while the process runs; alert on duration and retention risk. Respect graceful-shutdown deadlines. Never run automatic SqlClient retry plus application batch retry without an explicit combined policy.

Only split a batch after a rollback-confirmed, payload-attributable failure. Split by source message, preserving every collection from each message. Retry halves serially. When one message still fails, persist that original message to quarantine, mark it complete after persistence, and proceed. If most/all messages fail with the same cause, open a configuration incident instead of recursively quarantining the stream. Cap isolation attempts per batch and stop safely when diagnosis is inconclusive.

## 14. Durable quarantine and replay

Version 1 provides a separate persistent local directory outside the installation directory and SQL rotation paths. Store one JSON envelope per failed message with base64 raw Kafka value/key/headers, source coordinates, business key if readable, mapping/version, UTC timestamps, error category/details, and attempt correlation. Never put raw payloads in ordinary logs.

Persist by writing a temporary file on the same volume, flushing file contents to durable storage, closing it, and atomically publishing a final filename. Use a documented, tested Windows filesystem durability protocol; after an unexpected crash scan complete temporary files and verify checksums before recovering them. Report corrupt/incomplete files; never count them as durable acknowledgements. A persistent manifest or archive acknowledgement may strengthen recovery where required.

Local quarantine survives service restart but not loss of its disk/host. If no-loss requirements include that failure, use replicated storage or a durable quarantine Kafka topic with acknowledged publication before completing input. Do not enable local-only acknowledgement until its failure boundary is accepted operationally. If quarantine persistence fails or disk thresholds are exceeded, pause and alert without committing the failed record.

Use collision-safe names containing topic hash/partition/offset/unique receipt ID. Do not overwrite an existing receipt on replay. Limit access to service/operators, encrypt the volume as required and apply retention only after verified disposition. No automatic deletion of unresolved quarantine.

Provide an offline replay command in the same solution. It reads selected receipts, validates payload/checksum and current mapping, then republishes original values with preserved business KafkaKey to a dedicated replay topic consumed by the writer. Use producer delivery acknowledgement before recording replay submission. Replay failure leaves the receipt unresolved. Final resolution requires evidence of successful processing, not merely publication. Do not run an independent direct-SQL replay writer alongside the active service.

## 15. Example configuration contract

The following is illustrative and must be represented by strongly typed options with startup validation. Secrets are references supplied through deployment configuration, not literal passwords in this document.

```json
{
  "LogWriter": {
    "InstanceId": "logwriter-01",
    "Kafka": {
      "BootstrapServers": "kafka.internal:9093",
      "GroupId": "dcs-logwriter-v1",
      "Topics": ["dcs-log-output", "dcs-log-replay"],
      "EnableAutoCommit": false,
      "EnableAutoOffsetStore": false,
      "AutoOffsetReset": "Error",
      "PollTimeoutMs": 100,
      "MaxPollIntervalMs": 300000,
      "CommitIntervalMs": 1000
    },
    "Batching": {
      "MaxMessages": 500,
      "MaxRows": 2000,
      "MaxEstimatedBytes": 8388608,
      "MaxWaitMs": 250
    },
    "Buffering": {
      "MaxMessages": 10000,
      "MaxAccountedBytes": 134217728,
      "PauseRatio": 0.8,
      "ResumeRatio": 0.5
    },
    "Sql": {
      "NormalConnectionName": "Normal",
      "SwitchoverConnectionName": "Switchover",
      "CommandTimeoutSeconds": 30,
      "RetryInitialSeconds": 1,
      "RetryMaxSeconds": 30
    },
    "Switchover": {
      "TimeZoneId": "Africa/Johannesburg",
      "DayOfMonth": 1,
      "StartLocalTime": "00:00:00",
      "DurationMinutes": 30,
      "RequireReadyDestination": true
    },
    "Quarantine": {
      "Directory": "D:\\DcsLogWriterData\\Quarantine",
      "AcknowledgementMode": "RequireDurableReceipt"
    },
    "Mappings": [
      {
        "MessageType": "Payment",
        "Version": "1",
        "Procedure": "ingest.InsertPayments_v1",
        "Mapper": "Configured",
        "AllowZeroOutput": false,
        "Collections": [
          {
            "Name": "Payments",
            "SourceArray": "$.Payments",
            "Required": true,
            "Parameter": "@Payments",
            "TableType": "ingest.PaymentRows_v1",
            "Columns": [
              { "Name": "KafkaKey", "Source": "$.DCS.Admin.KafkaKey", "SqlType": "nvarchar", "Length": 256, "Required": true },
              { "Name": "EventTime", "Source": "$.EventTime", "SqlType": "datetime2", "Scale": 7, "OffsetlessTimeZone": "Africa/Johannesburg", "Required": true },
              { "Name": "Amount", "Source": "@.Amount", "SqlType": "decimal", "Precision": 19, "Scale": 4, "Required": true },
              { "Name": "OutputOrdinal", "Metadata": "OutputOrdinal", "SqlType": "int", "Required": true }
            ]
          }
        ]
      }
    ]
  }
}
```

Provide metadata binding `KafkaKey` in the mapping engine to use the embedded-or-fallback key policy, rather than requiring every mapping to repeat its fallback logic. The example uses a required source field to illustrate a stricter upstream contract. All columns must follow TVP ordinal order verified at startup.

Additional required deployment options: authentication/TLS, connection secrets, max raw message size, native Kafka queue limits, maximum open batches, quarantine capacity thresholds, notification transport, endpoint binding, routing status provider, event-month policy and shutdown deadline. Ship a complete configuration schema and validation error catalogue; do not leave these implicit in code.

## 16. Component interfaces and invariants

| Interface | Contract |
| --- | --- |
| IMessageMapper | Produce validated row collections from one parsed source |
| IMappingRegistry | Resolve immutable mapping by MessageType |
| IBatchCoordinator | Accept message outputs, seal/schedule bounded batches |
| ISqlBatchExecutor | Execute one attempt and return typed success/failure |
| IDestinationResolver | Resolve schedule and logical destination identity |
| IPartitionProgressTracker | Register deliveries, accept epoch-aware completion, produce safe watermarks |
| IQuarantineStore | Persist original envelope and return durable receipt |
| IIncidentEvaluator | Convert observations into incident/recovery events |
| IAlertSink | Deliver notification events with idempotency identifiers |

Host owns lifecycle and DI scopes. Executor does not call Kafka. Mapper does not choose SQL connections. Progress tracker never inspects payload business fields. Monitoring never modifies offsets or starts recovery consumption.

Use typed error results for expected mapping/SQL failures and exceptions for unexpected infrastructure/programming errors. Respect cancellation without interpreting it as success. Make state machines testable with fake TimeProvider and deterministic jitter.

## 17. Monitoring and incident policy

Metrics must include messages consumed/discarded/SQL-completed/quarantined; rows per mapping; batch rows/bytes; mapping and SQL duration histograms; retry count; in-flight messages/bytes; pause state/reasons; time since successful write; commit failures; per-partition completion and commit positions; Kafka lag; unknown types; quarantine disk usage; current logical destination and schedule state.

Bound metric label cardinality: mapping IDs and known partition labels are acceptable within configured limits; never label by KafkaKey, offset, payload, arbitrary exception text or batch ID. Use structured logs for those operational IDs, without payload contents or secrets.

Use cached committed offsets and sampled broker watermarks to calculate committed lag. Report processing lag separately. Lag is an offset-distance measure, not always an exact message count for compacted/transactional topics. Use record timestamps only as age estimates with a documented producer timestamp assumption. Monitoring failure means unknown/stale data, not zero lag.

Initial incident candidates, configurable and validated in qualification:

| Incident | Open condition | Recovery |
| --- | --- | --- |
| Growing lag | Positive sustained trend over 5 minutes and lag above threshold | Lag below recovery threshold or stable non-growing trend for 5 minutes |
| SQL outage | No successful attempted write due to SQL failure for 60 seconds | Successful writes and no SQL errors for 2 minutes |
| Processing stall | Backlog present and no message completion for 60 seconds | Completions resume for 2 minutes |
| Quarantine failure | Persistence error or disk critical threshold | Durable probe succeeds and capacity healthy |
| Rotation unsafe | Required destination not ready or identity mismatch | Validated ready route |
| Retention risk | Estimated oldest backlog approaches configured retention budget | Age returns below recovery threshold |

Do not alert on an idle topic merely because no SQL write occurred. Detect sawtooth lag from batching using windowed trends rather than a single positive delta. Include per-partition hotspots as well as totals.

Persist incident state and notification IDs in the service data directory to avoid repeated open notifications on restart. A notification contains incident ID, service/host, start or recovery time, duration, lag/trend, SQL error category and an internal runbook link. Do not send raw banking payloads. Notification failures must be retried through a bounded durable outbox; alert delivery must not block ingestion. Implement the configured email/webhook adapter, without hardcoding recipients.

## 18. Health and operational endpoints

Expose on a private interface, initially localhost unless deployment secures remote access:

- `GET /health/live`: host/control loops responsive; SQL outage alone does not fail liveness.
- `GET /health/ready`: validated active destination, Kafka assignment/connection healthy as appropriate, no blocking route/quarantine/configuration incident, initialization complete. Include idle but healthy state.
- `GET /status`: sanitized snapshot, pause reasons, mappings/version, route identity, lag freshness, in-flight counts, latest outcomes.
- `GET /metrics`: exporter endpoint if that transport is selected.

Version 1 does not require a separate Vue UI. Monitoring tools can consume these endpoints. If pause/resume or routing override endpoints are added, require authenticated authorized operators, audit every change, make commands idempotent, and never expose connection secrets or an arbitrary SQL/procedure execution endpoint.

## 19. Security and deployment

Use a dedicated Windows service identity with least privilege; integrated SQL authentication is preferred where available. Configure Kafka TLS/SASL and broker ACLs for only the required topics/group. Use encrypted SQL connections with certificate verification in production. Do not use TrustServerCertificate=true as a production default.

Keep secrets outside committed JSON, use environment/deployment secret facilities, redact configuration dumps and exceptions, and restrict quarantine/incident data directories. Stored procedure/schema names are administrator-controlled configuration validated as identifiers, never message-controlled dynamic SQL.

Build Release x64 with nullable reference types, analyzers, warnings-as-errors, deterministic builds and a locked dependency restore. Publish service binaries separately from writable data. Installation scripts create ACLs, register service identity/startup/recovery, and never clear quarantine on upgrade/uninstall without an explicit operator action.

Deployment sequence: provision procedures/types and partitions in both destinations; verify durability/permissions; deploy service/config; explicitly initialize consumer offsets if new group; run read-only validation; start one instance; confirm first batches/commits; enable monitoring notifications. Rollback stops intake, drains where possible, stops the service, restores compatible binaries/config, and resumes from broker-committed offsets. Keep old SQL types/procedures until no deployed version requires them.

## 20. Required tests and acceptance criteria

### 20.1 Mapping and domain tests

- DoNotLog missing/false/true/wrong-type/malformed cases.
- Unknown classification, missing required fields, null/default distinction.
- Arrays: empty, missing, independent arrays, typical 2–3 rows, expected maximum 15; no accidental multiplication.
- 200-column schema, decimal boundaries, Unicode lengths, invalid timestamps and timezone conversion.
- Mapping startup validation rejects incompatible TVP ordinals/types.
- Custom mapper determinism and exception containment.
- Batch row/message/byte/time limits; complete messages never split across independent calls.
- Fair scheduling and global memory-pressure flush.
- Delivered-offset gaps and mixed completion/discard ordering.
- Reassignment epochs reject stale completions.
- Schedule boundaries, year rollover and unready destination behaviour.

### 20.2 Real-system failure tests

| Scenario | Required observation |
| --- | --- |
| Kill before SQL call | Kafka replay; no lost output |
| Kill after SQL commit before offset commit | Duplicate allowed; every source retained |
| Lose SQL success response | Retry; no offset advance based on uncertainty |
| Stop SQL for extended period | Owner loop remains alive, memory bounded, Kafka lag rises |
| Slow SQL | Intake pauses/resumes without unbounded growth |
| One invalid row in batch | Rollback, message-boundary isolation, durable quarantine |
| Missing procedure or permission | Pause/configuration incident, no mass quarantine |
| Quarantine disk full/unwritable | Failed message uncommitted; alert |
| Restart during quarantine persistence | Only verified receipts acknowledged/recovered |
| Rebalance during SQL execution | Stale completion ignored; replay duplicates acceptable |
| Kafka commit failure | SQL successes retained; replay safe |
| Consumer offset expired | Stop/alert; no automatic latest reset |
| Switchover starts/ends during write | Existing call finishes; next route correct |
| Alias rotation during retry | Expected generation verified; no wrong-month success |
| New month not ready | Pause, preserve work, notify |
| Service shutdown with unavailable SQL | Finite shutdown; unfinished messages replay |

Run SQL integration tests against SQL Server 2025 with the real procedure/partition design, not only mocks or a different SQL engine. Containerized Kafka is acceptable for development; qualify authentication, retention and rebalance behaviour against the deployment environment.

### 20.3 Performance qualification

The user has not supplied a writer-specific sustained/peak message rate or latency SLA. Do not reuse another pipeline's volume target as a signed requirement. Record those values before production acceptance.

Benchmark representative message-type distribution, raw payload sizes, 2–3-row typical expansion, 15-row maximum cases, 200-column width, realistic strings/nulls, indexes, log/storage configuration and concurrent query load. Test batch targets such as 250/500/1,000/2,000 rows and wait intervals 100/250/500 ms. Measure sustained rate, p50/p95/p99 end-to-end and SQL latency, allocations/GC, working set, log throughput and backlog recovery rate.

Acceptance requires zero missing non-discarded test messages after reconciliation by consumed identity and collection/ordinal, allowing duplicates; SQL ingestion call concurrency exactly one; capacity never exceeds tested hard budgets plus documented bounded overhead; no premature offset commits; all incidents/recoveries delivered in fault tests; switchover cases verified with actual rotation integration.

Run a multi-hour soak covering normal, peak and SQL interruption/recovery. Catch-up throughput must exceed live incoming rate by an agreed margin. Approximate drain time is backlog divided by (processing rate minus arrival rate), using consistent units. If processing rate is not greater than incoming rate, the backlog cannot clear.

## 21. Implementation work packages

1. Establish contracts/options/schema, solution structure, service skeleton and configuration validation.
2. Implement mapping compiler, conversions, array collections and custom mapper registration with domain tests.
3. Implement TVP metadata/schema validation and serial transactional SQL adapter against a real sample table.
4. Implement bounded coordinator, batch scheduling, reservation accounting and writer acknowledgement flow.
5. Integrate Kafka owner loop, delivered-order watermark tracking, explicit commits, pause reasons and rebalance epochs.
6. Implement SQL retry classification, message-boundary isolation, durable quarantine and replay submission.
7. Integrate destination identity/readiness with existing rotation; qualify late-event policy and route retries.
8. Add metrics, health/status, incident persistence and notification outbox/adapter.
9. Run crash/outage/rebalance/rotation tests, representative benchmarks and soak; tune defaults from evidence.
10. Package Windows deployment, operational runbooks, configuration/mapping examples and qualification evidence.

Each package requires its relevant tests and operational acceptance evidence before the next package is called complete. No production claim until rotation and no-loss fault tests pass.

## 22. Operational runbooks

### SQL outage

Confirm pause reason and retained active batch; check database/log/storage/network health; monitor lag and retention risk; restore SQL; verify commits resume, backlog falls and recovery notification follows. Do not reset Kafka offsets forward to clear an incident.

### Unknown or invalid message

Inspect quarantined metadata through approved tooling; correct mapping or producer; deploy validated configuration; submit selected receipts to replay topic; reconcile outcomes; retain audit evidence before resolving receipts.

### Rotation stuck

Check existing rotation status and declared generation. Keep unsafe destination paused. Repair/complete rotation or apply an audited routing decision through the approved integration. Never change an event timestamp or blindly point normal traffic at a database with the wrong generation.

### Growing lag

Compare arrival/completion rates, SQL duration, mapping duration, pauses and per-partition distribution. Confirm whether the bottleneck is SQL, CPU, errors, route safety or commit/monitoring failure. Notify recovery only when sustained conditions recover. This writer never starts automatic historical recovery consumer groups.

## 23. Deployment decisions still required

These do not block most implementation, but must be resolved before production configuration is approved:

| Decision | Required detail |
| --- | --- |
| Throughput/SLA | Sustained/peak messages per second, latency, catch-up target |
| Kafka endpoints | Topics, partitions, group, authentication, retention, initialization |
| Real message samples | Exact type catalogue, field names, array layouts, max payload |
| SQL contracts | Actual tables, TVPs, procedures, indexes and partition datetime |
| Switchover integration | Alternate DB purpose, readiness, generation identity and alias resolution |
| Late events | Accepted month rules and historical routing/quarantine disposition |
| Post-switchover data | Owner of alternate-data movement/query visibility |
| Time semantics | Event timestamp timezone and monthly partition timezone |
| Quarantine durability | Local-disk boundary accepted or replicated/topic-backed acknowledgement |
| Notifications | Email/webhook destination, credentials and escalation thresholds |
| Operations | Data paths, capacity, service account, monitoring access |

## 24. Primary references and evidence scope

The architecture, component boundaries, thresholds and examples above are design recommendations for this workload. Numeric defaults are tuning candidates, not vendor performance claims. The following official documentation supports the platform semantics; verify the chosen package versions during implementation.

1. Confluent .NET consumer configuration: EnableAutoCommit, EnableAutoOffsetStore and MaxPollIntervalMs. https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.ConsumerConfig.html
2. Confluent .NET IConsumer API: Pause/Resume, Consume, offset APIs. https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.IConsumer-2.html
3. Confluent .NET client overview: processing completion, offset management and rebalance races. https://docs.confluent.io/kafka-clients/dotnet/current/overview.html
4. Microsoft SqlClient TVPs: strong typing, READONLY inputs and supported row sources. https://learn.microsoft.com/en-us/sql/connect/ado-net/sql/table-valued-parameters?view=sql-server-ver17
5. Microsoft database-engine TVPs: permissions, lack of column statistics and set-based usage. https://learn.microsoft.com/en-us/sql/relational-databases/tables/use-table-valued-parameters-database-engine?view=sql-server-ver17
6. Microsoft transaction durability: fully durable versus delayed commits and database-level enforcement. https://learn.microsoft.com/en-us/sql/relational-databases/logs/control-transaction-durability?view=sql-server-ver17

Confidence: high in the architecture and delivery semantics. Actual throughput, schema details and rotation integration remain subject to the qualification and decisions above.
