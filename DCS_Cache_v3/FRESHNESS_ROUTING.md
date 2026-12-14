# Freshness routing and generation preferences

The service resolves freshness independently for each dataset. A peer with newer payments and older wealth data can improve payments without replacing or rejecting valid local wealth answers. Public clients make one normal batch request; service nodes perform bounded internal routing. No SQL query is added to the lookup path.

JSON batches accept an optional per-dataset preference map:

```json
{
  "operations": [
    {"operation":"wealth_clients_exists","account_number":10000000001},
    {"operation":"payment_frequency_exists","account_number":10000000001}
  ],
  "min_preferred_generations":{"1":123,"3":117}
}
```

Keys must identify supported datasets; generations are nonnegative Int64 values. Zero means unknown. Binary DCL3 keeps its existing per-operation MinPreferredGeneration field; the service uses the maximum requested for each dataset. JSON and binary merge these preferences with already-known committed/active generations, so an old peer cannot clear a newer local high-water mark. Responses retain actual generations and explicit stale/freshness-unknown flags.

The C# SDK sends its independently tracked generation preferences for JSON as well as binary. JSON omits the extension when every requested dataset's generation is unknown. Valid stale answers remain usable: being behind is not converted into a technical failure or an invented NotFound. Stale/unverified negative answers remain ineligible for negative caching.

## Internal resolution

Operations needing fresher data are grouped by dataset. Each group is sent to at most one peer, preserving authorization and original response order/IDs. Groups targeting the same peer share one internal request. Different peers can run concurrently under one overall `peer_read_timeout_ms` budget; a failed or timed-out group does not discard another group's completed success. All forwarding carries the caller's authorization and a no-forward-again hop marker.

Merge checks dataset/order/count, generation bounds and consistent generations within each peer dataset group. A candidate never lowers a local generation, replaces a valid answer with a technical error, or bypasses local authorization/key rejection. Unresolved groups keep validated local data with stale flags. Invalid/foreign-cluster responses cannot supply absence.

## Availability hints

Background peer catalogue reads discover active generations. They use `DCS_READER_TOKEN` when configured; that service identity needs Reader access to the datasets it should discover. With auth-file-only configuration and no outbound reader credential, discovery may be denied; caller-authorized forwarding still works with available hints/unknown peers. Snapshot transfer continues to use the separate replication credential.

`peer_metadata_poll_seconds` defaults5; zero disables discovery. `peer_knowledge_ttl_seconds` defaults15. Failure cooldown uses `retry_min_seconds`. Hints expire independently per dataset: observing wealth cannot freshen old payment knowledge. They only rank routing candidates; they never advance authoritative verification timestamps or create authoritative generations. Successful read responses also update bounded hints.

`GET /v1/catalogue` includes `known_nodes`, explicitly marked as routing hints, with observation age, freshness, recent failure and dataset active generations. Dataset permissions filter these observations. Only currently configured/known-leader peers are exposed. The directory retains at most32 peer records; configuration permits at most16 explicit peers plus the current SQL leader. Base URLs must be HTTP(S), at most2048 characters, without embedded credentials, query or fragment. Redirects are disabled. TLS verification remains enabled.

## Rollout and qualification

Deploy updated servers before the updated JSON SDK. Older servers reject the new JSON field once a client has a known generation; JSON has no capability negotiation yet. Existing clients omitting the field work with the updated server, and the binary layout is unchanged. The broader supported-version/decoder rollout matrix remains COMPAT-01/TEST-11; this change is not a production rolling-upgrade qualification.

Tests use two actual HTTP peers with different newer datasets and verify JSON/binary order/IDs, one public request, independent group results, failure, shared timeout, hop prevention and foreign-cluster rejection. Additional tests cover bounded/expired hints, per-dataset age isolation, permission filtering, malformed generations and C# JSON high-water propagation. Partition/soak/deployment gates remain separate.
