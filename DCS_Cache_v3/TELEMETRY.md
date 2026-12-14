# Service and SDK telemetry

The Rust service exposes authenticated Prometheus text at `GET /metrics`. A reader identity is required; dataset-labelled metrics respect its dataset permissions. Operational counters are process-wide. Labels never contain accounts, values, identities, operation IDs, URLs or arbitrary request paths. Calculate rates from successive scrapes; cumulative totals are not throughput.

| Metric family | Interpretation |
| --- | --- |
| dcs_lookup_requests_total / dcs_lookups_total / dcs_lookup_errors_total | Lookup executions, operations and non-Found/NotFound outcomes across JSON, binary and direct routes |
| dcs_http_request_duration_seconds | Histogram by fixed route class: lookup, admin, other; admitted handler time until response headers |
| dcs_http_inflight / dcs_http_slots_available | Admitted handlers; streaming bodies have a separate lifetime |
| dcs_http_rejected_total / dcs_http_timeouts_total / dcs_http_failures_total | Admission failures, overall deadlines and HTTP5xx outcomes |
| dcs_dataset_lookups_total | Per-dataset outcomes with seven fixed status labels |
| dcs_dataset_stale_total / dcs_dataset_freshness_unknown_total | Returned outcomes that cannot be treated as current verified absence |
| dcs_dataset_active_generation / dcs_dataset_committed_generation / dcs_dataset_behind_committed | Active versus latest known authority; generations are identities, not elapsed time |
| dcs_dataset_snapshot_age_seconds / dcs_dataset_source_age_seconds | Snapshot/source-read ages; unknown source age is omitted |
| dcs_dataset_activations_total | Successful post-start replacement mappings |
| dcs_build_success_total / dcs_build_failure_total / dcs_build_duration_seconds | Completed build outcomes and total duration |
| dcs_build_phase_duration_seconds | Source extraction, sort/write/hash/map build, SQL publication and local manifest persistence; includes failing phases |
| dcs_lease_renewal_duration_seconds / dcs_lease_renewal_failures_total | Background SQL authority checks, including overall deadline |
| dcs_authority_age_seconds / dcs_authority_epoch / dcs_is_leader | Authority knowledge; consider leadership with age |
| dcs_peer_forward_attempts_total / dcs_peer_forward_failures_total / dcs_peer_forward_duration_seconds | Aggregate read/write peer transfers, including cancellation and invalid/oversized bodies |
| dcs_replication_received_bytes_total / dcs_replication_stream_bytes_total | Received candidate payload and outgoing bytes yielded by the stream; not network acknowledgements |
| dcs_replication_success_total / dcs_replication_failure_total / dcs_replication_duration_seconds | Completed catch-up outcomes and duration |
| dcs_download_slots_available / dcs_download_rejected_total | Outgoing snapshot saturation; streaming retains its slot |
| dcs_snapshot_cleanup_deleted_total / dcs_snapshot_cleanup_deferred_total | Cleanup attempts; deferred is not a count of distinct leaked files |
| dcs_snapshot_mapped_bytes / dcs_process_working_set_bytes / dcs_process_private_commit_bytes | Active file bytes, resident pages and private commit: different memory categories |
| dcs_host_available_bytes / dcs_process_start_time_seconds | Windows host physical availability and stable start identity; unavailable readings are omitted |

Finite histogram buckets are0.1,0.5,1,5,10,50,100,500,1000,5000 and30000 milliseconds, then infinity. Each exports cumulative bucket counts, sum in seconds and count using fixed-size atomics. Scrapes are concurrent observations, not transactional snapshots. HTTP duration excludes body transmission and rejected admission; inspect rejections alongside latency. Liveness bypasses admission/instrumentation. Write-forward failures include transport/body failures and HTTP5xx; ordinary returned4xx responses are not transport failures. Read forwarding rejects non-success and wrong-cluster responses. Decoding of a received body is validated by its caller.

Example Prometheus queries:

```promql
histogram_quantile(0.99, sum by (le) (rate(dcs_http_request_duration_seconds_bucket{route="lookup"}[5m])))
rate(dcs_http_rejected_total[5m])
```

Active snapshot bytes exclude retired pinned mappings and are not resident RAM. Windows shares file-backed pages across processes; summed working sets can double-count them. Compare private commit after warmup/drain, host commit/availability, paging, mappings and retained files. The PS5.1 monitor adds CPU/handles/threads, host commit/paging, disk free, referenced/unreferenced files and observed time behind authority. Run it on the server when interpreting its host counters as server pressure.

## PowerShell interval latency

The monitor differences lookup histogram buckets from consecutive scrapes of the same node/process start. JSONL/CSV report `LookupHistogramRequests`, `LookupP99UpperBoundMs` and `LookupP99Overflow`. Coverage is explicit. P99 needs100 completed lookup requests in the interval. First samples, restart/reset, insufficient traffic and missing/malformed histograms report unknown, never zero. CSV schema changes rotate the old file so headers still match rows.

The finite P99 value is the upper edge of its bucket, **not an exact percentile**. Infinity means unknown finite bound and overflow=true. `MaxLookupP99UpperBoundMs` defaults0 (disabled); positive thresholds must be at most30000ms, preferably aligned with buckets. Persistence/hysteresis apply. Unknown readings cannot clear alerts. Overflow has a separate alert when this policy is enabled. Synthetic probe timing remains independent.

## SDK collection

Per-dataset gauges include `dcs_dataset_enabled`, `dcs_dataset_readiness_required` and `dcs_dataset_available` (0/1), even when the dataset has no mapping. `dcs_dataset_active_generation` is0 without a mapping; it is never a real empty generation. Snapshot bytes/age and source age are omitted when unknown; zero or future timestamps do not become age0. Labels remain bounded to compiled numeric dataset IDs and principal scope. A missing required mapping makes readiness503; optional absence can leave readiness200 while availability remains0.

Set `DcsCacheOptions.EnableTelemetry=true` on each participating client. Subscribe your .NET collector or `MeterListener` to meter `Dcs.MemLib`, version0.2.0; no extra library dependency is required. It defaults off because timing/listeners and boxed dataset tags have a cost. Default synchronous primitive mmap access still allocates no managed memory.

| Instrument | Type / meaning |
| --- | --- |
| dcs.client.lookup.duration | Histogram, seconds per sync lookup or async execution/batch; transport=mmap/rest-json/rest-binary/negative-cache/mixed/unresolved |
| dcs.client.lookup.operations / dcs.client.lookup.outcomes | Counters for returned operations; outcomes have bounded dataset/status tags |
| dcs.client.lookup.failures / dcs.client.lookup.cancellations | Failed executions versus explicit caller cancellation |
| dcs.client.lookup.stale | Stale returned outcomes by dataset |
| dcs.client.http.lookup_requests | Actual lookup sends, including retry/reconciliation; excludes metadata polling |
| dcs.client.negative.hits / admissions / evictions / invalidations / admission_rejections | Monotonic counters for enabled clients; each name uses the full dcs.client.negative prefix |
| dcs.client.instances / negative.entries / negative.estimated_bytes / mapped.active_bytes | Gauges summed across live enabled clients, using the full dcs.client prefix |

Gauges decrease on disposal. Weak callbacks do not retain abandoned clients; registration also prunes dead entries without a collector. Dispose normally so polling/mappings stop promptly. Active-mapped bytes exclude retired pinned readers; estimated negative bytes are not a CLR/RSS ceiling. `GetDiagnostics()` provides per-client dataset generation, metadata age and eligibility. Global generation gauges would be misleading when a process accesses multiple clusters.

Batch latency is per execution, not per operation. Operation counters count returned outcomes rather than offered arrivals failing before results. All-negative traffic may issue no lookup HTTP while catalogue polling continues. Metrics aggregate across enabled clients without endpoint/identity labels; use separate processes or collector resource attributes to distinguish deployments.

Tests cover bucket units/boundaries, bounded labels, peer failure/success/cancellation, direct/batch counts, admission, failed builds, real Windows locked-file retry, negative-cache events, client/listener lifetime, sync mmap and gauge release. PS5.1 tests cover interval deltas, low volume, culture, overflow, resets and recovery. Deployed routing/identity, alert drills, soak and SLO qualification remain separate roadmap gates.

`dcs_lookup_response_budget_rejected_total` is one node-wide counter without dataset labels. It counts local JSON/binary/direct lookup refusals before response allocation when the configured conservative response budget cannot accommodate the request. These produce HTTP413; reduce batch size. They are not NotFound outcomes or completed lookup operations. See RUNTIME_POLICY.md for the estimate's scope.

Build admission diagnostics include oldest_active_build_ms (monotonic milliseconds, zero when idle). It follows actual permits through cancellation and drives the configurable PS5.1 build_stuck alert; see MONITORING.md.
