# Explicit decoder compatibility

Snapshot format remains3. Schema versions identify dataset layouts and semantics independently. A generated reader accepts only its current version and explicitly declared historical decoders, each bound to the historical semantic layout fingerprint. Matching byte counts, a numeric range alone, or a familiar filename never grants compatibility. Metadata publishes `decoder_min_version`, `decoder_max_version` and `supported_decoder_versions`; gaps in the list remain unsupported.

The current generator supports historical versions whose complete field meanings, encodings, order, null markers, normalization and storage representation are identical to the current decoder. Declare their exact fingerprints, obtained from the previously released metadata:

```json
{
  "id": 1,
  "name": "wealth_clients",
  "schema_version": 2,
  "kind": "int64_set",
  "key": "WealthClientsKey",
  "value": null,
  "compatible_schemas": [
    { "schema_version": 1, "layout_fingerprint": "093031fdd22c1c24b05df077981dde61bd6ea691623b6d47fc6015d2345dd130" }
  ]
}
```

`contracts/compatibility/original-v2.json` is the frozen exercised schema1/schema2 fixture, with an appended audit_accounts cache. Known clients ignore bounded unknown appended manifest entries while continuing to map their known datasets; unknown schemas for a known dataset still require explicit support. A same-width field rename, encoding/nullability change or changed key normalization invalidates the historical fingerprint and generation fails. Incompatible transformations require a separately implemented converter/decoder or a new dataset ID and coordinated migration; they are never inferred. Arbitrary historical binaries and undocumented formats are outside the promise. Legacy missing fingerprints remain allowed only for the frozen original V3 schema1 layouts.

Rust and C# mmap readers select the declared decoder for the file's schema and verify its fingerprint before decoding. The same logical value codec serves the proven identical historical layouts. Unsupported local layouts can retain an independently authorized compatible fallback; otherwise they produce an unavailable/schema error, including for keys that would be absent. They never produce a false miss.

Each publication maintains `fallback-schema-<version>.json` manifests. These preserve authorized files for declared older readers through repeated newer-schema refreshes. Cleanup protects those manifests and retains the configured generation count per dataset/schema cohort, in addition to current/previous/fallback and age protections. This consumes additional disk while old decoders remain supported; monitor retention and retire a cohort only through a reviewed migration/client rollout. A newly provisioned node without older files cannot invent them: older clients need an existing compatible local cohort or the compatible remote codec.

Binary requests carry an explicit schema, and responses must correlate to it. Generated clients use the lowest explicitly supported wire schema, allowing a schema2 client that supports1 to communicate with schema1 services. JSON requests may supply a `schema_versions` map; omission retains legacy schema1 behavior. Unknown schemas return technical `schema_mismatch` results. JSON peer forwarding also chooses a declared compatible wire schema. Normal batches retain one external HTTP request.

Apply SQL migration006 before generating/registering contracts with this release, including current schema1 registrations. It adds the decoder registry and version-aware publication checks. Generated registration proves the existing definition against a historical decoder before allowing an in-place compatible upgrade; it refuses rollback, removed decoder support, removed datasets and unproven definition changes. Changed contract hashes fence prior writers before the new mutation procedure is installed. SQL publication accepts only registered schema versions. Old committed schema1 heads can remain available until a new writer publishes schema2; schedules or durable reload intents perform that transition.

Roll out compatible service support and preserve local cohorts before new clients. Retain old support until all affected clients have migrated and the rollback/retry window is satisfied. The native deployment tooling still refuses fingerprint-changing automatic rollback; use a reviewed compatible deployment plan. Production rolling-network/canary/rollback qualification remains separate from the local fixture matrix.

Run `scripts/test-compatibility.ps1 -Framework net8.0` and again with `net10.0` for the real old/new contract client/service matrix: mmap, JSON, binary, Auto, values, batches, multiple swaps and unavailable local decoder behavior. `scripts/test-sql-migrations.ps1` also exercises compatible registration, old-writer fencing, unknown-schema refusal and an actual restricted SQL source build from schema1 head to schema2. `scripts/verify-local.ps1 -IncludeSql` runs these alongside generation, framework, NGINX and package gates.
