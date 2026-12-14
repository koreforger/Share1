# Refresh operations and durable diagnostics

The mutation/reset/reload response acknowledges a durable intent, not immediate visibility in the mapped cache. Keep its `operation_id` and reuse the same idempotency key when the response is lost. Poll `GET /v1/admin/operations/{id}`; administrator history is `GET /v1/admin/operations`. Both require the appropriate identity and dataset permissions.

| State | Meaning |
| --- | --- |
| pending | Intent exists; no attempt covering its revision has started |
| building | A reserved generation is extracting/building data for this revision |
| failed-retrying | The attempt failed or lost authority; intent remains eligible for retry |
| committed-not-active | SQL published this operation's generation, but this node has not activated it |
| active | This node has mapped the operation's activation generation or a newer generation for that dataset |

The immediate SQL acknowledgement retains the existing `committed-not-published` label; it means source/intent commit, not snapshot publication. The subsequent status endpoint reports the lifecycle above. A technical failure reading the operation catalogue returns HTTP 503; it is not reported as an absent operation. A valid query for an unknown/inaccessible operation returns 404.

SQL stores attempts in `dcs.RefreshAttempts`, keyed by cluster/dataset/reserved generation. Each records its captured target revision, authority epoch, start/completion times, state and a bounded error code. `dcs.OperationStatus` resolves the newest attempt that actually covers each operation's revision. A request arriving after reservation stays pending when that older build publishes. Publication atomically satisfies only captured revisions and records activation generations; delayed failure reporting cannot overwrite a committed attempt.

Attempt registration and failure writes require the current unexpired SQL lease, incarnation and epoch. A building attempt whose epoch no longer matches, or whose lease expired, is exposed as failed-retrying with `authority_lost`. A fresh process reads these diagnostics from SQL rather than reconstructing them from memory. Build failures use `build_failed`; raw source keys/values and exception text are not persisted in the attempt catalogue. More detailed service logs still require protected access.

SQL status includes `attempt_generation`, `attempt_started_utc`, `attempt_completed_utc`, `target_revision`, `satisfied_revision`, `activation_generation` and `error_code`. UTC strings have millisecond precision. An old successful operation remains active even if a later unrelated refresh fails.

Standalone operation history uses atomic `operations.json` writes under `DCS_SNAPSHOT_ROOT`. Attempts record count/start/completion and safe error code. An interrupted building state becomes failed-retrying with `process_restarted` on startup. New operations created during a build are not included in that build's completion list. Corrupt/unreadable history prevents acknowledging new intents; it is never silently replaced with empty history. Do not delete this file to clear a stuck operation: that also discards idempotency records.

Background retries follow `DCS_RUNTIME_POLICY` exponential bounds; see [runtime policy](RUNTIME_POLICY.md). Diagnostics do not cancel outstanding intents or replace recovery procedures. History/attempt archival and retention remain RETAIN-01; failure injection under sustained load remains TEST-05/06/13.

Apply the updated development schema using `pwsh -File scripts/initialize-sql.ps1` before running this source against the isolated Docker database. That helper provisions and seeds only development; production uses the separate versioned [migration process](SQL_MIGRATIONS.md). SQL-01 remains open for production identity/TLS/rollout qualification. Install schema additions before deploying code that queries the new view.

Checks: `cargo test --all-targets` covers local persistence/recovery, newer-intent isolation, redaction and technical failure status. `pwsh -File scripts/test-sql.ps1` additionally checks real SQL durable attempt reads from a fresh authority instance, stale writer rejection, retry failure, actual runtime build failure, committed-state preservation and a newer revision remaining pending.
