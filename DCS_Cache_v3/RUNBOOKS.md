# Incident and recovery runbooks

Use a separate authenticated administrator identity for writes. Start each incident by preserving the UTC window, package/source/contract hashes, node/cluster identity, per-dataset active/committed generations, operation IDs, safe status/error codes and monitor samples/events. Never copy tokens, SQL passwords or business keys into an incident. Retain deployment journals and authority checkpoints. A live process or HTTP200 alone does not prove freshness.

## SQL or writer unavailable

Check `/health/cache`, mutation_available, authority verification age, current writer/epoch and per-dataset freshness_unknown. Existing validated mappings may remain readable. Suspend application writes/retry uncertain writes only with their original key and identity. Verify SQL network/TLS/login and lease procedures under the runtime identity; do not substitute sa or disable trust validation. Restore connectivity, observe a valid lease and current committed catalogue, then catch-up/refresh and exact operation activation. A follower can acquire a higher epoch after expiry; never force the old writer's epoch or counters backwards.

For an isolated peer loss, inspect bounded peer discovery/routing hints and replication failures. Confirm the failed node has been excluded by proxy readiness. A peer catalogue is a hint, not SQL authority. Restore the peer's correct TLS/DNS/auth/cluster configuration and wait for validated downloads before reintroducing traffic. Repeated stale writes from a paused old writer must remain fenced after another incarnation acquires the lease.

## Corrupt/missing snapshot or head

Preserve the failed immutable file/metadata and error code. Check the authorized current/previous/fallback/per-schema manifests and SHA/layout validation; do not edit bytes, rename an old file as a new generation or relax hashes. The service/SDK may retain a compatible last-good cache while reporting degraded/stale state. Repair from a verified peer or let the proven SQL leader rebuild a **higher** generation. Required missing caches remain unready; optional caches can leave the node ready but return DatasetUnavailable for those queries. Verify healthy siblings did not regress and the repaired cache matches the committed generation.

## Stuck or failed intent

Poll `/v1/admin/operations/{operation_id}` with the original caller or administrator. Distinguish pending, captured/build attempt, failed, committed and locally active. An acknowledgement does not prove activation. Inspect per-dataset build status, worker/class/estimated-byte admission, source deadline, minimum/drop/duplicate policy and disk headroom. Fix the underlying source/resource issue, allow bounded retry, and verify the intent's exact generation. Newer mutations must stay pending if not included in the captured revision. Do not issue fresh keys repeatedly, clear history, or reset counters to make status look healthy.

## Disk, locked files and memory growth

Read host free bytes/commit/paging alongside server/client private bytes and working sets. Inspect build staging, snapshot cohorts and retained manifests; active/previous/fallback/SQL heads and unknown-publication journal entries are protected. Windows readers can pin retired files; cleanup should defer sharing violations visibly and reclaim after readers exit. Drain/close a stuck reader through its owner, then observe cleanup; do not terminate unrelated processes or delete mapped generations.

Stop admitting new builds when free space cannot cover active/previous/new candidates plus reserve. Restore capacity or fix an excessive reader/retention policy, then verify last-good data before retry. History pruning is opt-in and cannot shorten an unspecified retry horizon. Do not remove pending-publications.json to force cleanup; unknown SQL outcomes must be reconciled/fenced first.

For suspected leaks compare post-warmup and post-drain resource samples at equivalent loads/generations. Growing resident mmap pages or CLR retained heaps are not by themselves leak proof. Record managed allocation/GC, mapped bytes, negative-cache entries/estimated bytes, handles/threads, active downloads/builds and disk. Rate-limit the generator and repeat with one transport if necessary. Process RAM is not bounded by the configured source or negative-entry estimate. Long-duration proof remains a separate soak gate.

## Schema or certificate failure

SchemaMismatch/unsupported fingerprint is technical failure. Compare compiled contract/decoder metadata to SQL registration and the file's own schema. Preserve a known compatible cohort or remote decoder; use the reviewed reader-first rollout. Do not add a historical version without its exact semantic proof. A decoder removal or incompatible layout requires coordinated migration.

For TLS failure inspect hostname/SAN, chain trust, validity window and protected key/chain files under the actual identity. Replace the matching PEM pair atomically through deployment, wait for native reload or restart as documented, and verify valid connections plus rejection of the old/wrong identity. Client/server protected credentials load on restart; monitoring credentials use a separate DPAPI format/identity. Synthetic pin/trust bypasses are local test facilities, not a production remedy.

## SQL backup restore or rewind

Fence/stop all writers and preserve every node's state.json, sql-authority.json, active/previous/fallback manifests, SQL migration ledger and maximum observed/reserved generations/epochs before restoring. Restore into an isolated database first, apply integrity/ledger/registration checks and rehearse reads without opening production traffic. Local checkpoints must reject restored authority that moved backwards; do not erase the rejecting checkpoint.

Compare the restored authority with **all** known reservations/epochs and acknowledged operation records. A backup can omit acknowledged intent. Replay from the authoritative application/audit source using retained identities/keys, or establish a deliberately new cluster identity, new roots and repointed clients through the approved recovery plan. If every observer/checkpoint was lost, software cannot prove that reuse is safe. A missing checkpoint is not evidence that SQL was never ahead. Never silently reuse an old identity/counter sequence.

Only resume traffic after the approved monotonic/new-identity recovery, source reconciliation, per-cache hash/value checks, operation visibility, fenced old-writer denial and monitor/proxy checks pass. Retain the old database/roots as evidence. Production RPO/RTO and backup encryption/retention require owner approval.
