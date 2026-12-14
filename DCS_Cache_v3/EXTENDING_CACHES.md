# Adding a registered cache

This is the current extension workflow, with explicit limits. Generated contracts drive IDs/slots, snapshot layouts, request/value codecs and lookup dispatch. Source containers/builders dispatch by kind rather than IDs1–3. File and registered SQL sources support additional Int64 sets, the spatial representation and fixed maps with generated value records. GUID/string sets, explicit nullable values and fingerprint-proven historical decoder support are implemented; see the complete examples below. Production documentation/qualification is not accepted merely because functional fixtures pass.

## Worked fourth Int64 set

Choose a new permanent positive ID (example17) and a unique snake_case name. IDs are stable identities, not array positions; do not recycle one when removing or renaming a dataset. Current generator bounds are1..32 registered datasets and positive IDs up to Int32.MaxValue. Schema versions1..65535 are available; historical versions require explicit compatible_schemas proofs. Unsupported decoder versions produce technical failure.

Add this entry to datasets in `contracts/datasets.json`:

```json
{"id":17,"name":"blocked_accounts","schema_version":1,"kind":"int64_set","key":"WealthClientsKey","value":null}
```

Add its operation to operations:

```json
{"name":"BlockedAccountsExists","wire_name":"blocked_accounts_exists","dataset_id":17,"fields":[{"name":"account_number","type":"i64"}]}
```

Operations currently use the supported Exists/Fetch/IsCloseTo naming/actions. Fields must match the registered key, or the defined latitude/longitude/distance radius representation. Each dataset/action pair must have one unambiguous opcode; fixed maps can expose both Exists and Fetch. C# method names start with the PascalCase dataset name. Reserved names, generated-name collisions, unsupported layouts and duplicate identities are rejected.

Value records use fixed i32/i64/u32/f64/bool/uuid fields, with1..256 fields per record. Encodings are explicit little-endian numeric fields, Boolean0/1 and16 canonical RFC UUID bytes; fields have no implicit padding. Value f64 fields must be finite so JSON and binary representations agree. Both mmap readers validate values before activation. GUID values and GUID set keys are supported. Values default non-nullable; an explicit nullable:true field uses a canonical marker and fixed payload. Null keys and variable-size values are unsupported.

For a new fixed map, add its value record, set kind to fixed_map and value to that record name, and define both Exists and Fetch actions as needed. File rows contain the key field named by the key record and a value object. Generated Rust typed source decoding writes values into flat buffers under the extraction budget; generated C# clients return the new record type through sync/async/batch fetches. No source/core switch on the new dataset ID or value type is required. Sorting preserves key/value associations and map duplicates reject publication.

Create `data/blocked_accounts.json` for file-mode development:

```json
[99,100,9223372036854775807]
```

The input filename is the contract name plus .json under data_dir. Int64 set files contain numeric arrays. On refresh, publish a complete valid source file atomically; never edit a live snapshot. Duplicate source keys reject publication by default. Explicit Deduplicate is allowed for sets, with counts audited and row minimum/drop policy applied both before and after normalization. Fixed-map duplicates always reject.

Generate/build from the repository root:

```powershell
cargo run --bin contract-gen -- --csharp contracts/datasets.json dotnet/Dcs.MemLib/Contracts.g.cs
npm --prefix web ci
npm --prefix web run build
cargo build
$env:MSBuildEnableWorkloadResolver='false'
dotnet build dotnet/Dcs.Cache.sln -c Release
```

Rust generation runs automatically from build.rs. The C# output is checked in and drift-tested. Use the generated `client.BlockedAccounts.ExistsAsync(99)`, synchronous Exists with LocalOnly/Auto mmap configuration, or `batch.BlockedAccounts.Exists(99)` followed by SubmitAsync. JSON uses blocked_accounts_exists. Binary framing/keys and mmap slots/layouts come from generated bindings, including noncontiguous IDs.

Start the service with the source directory and its own local snapshot root using [configuration](CONFIGURATION.md). Immutable output filenames are service-generated (`17-generation-UUID.snapshot`) and selected through active/previous/fallback manifests. Specify the root with snapshot_root / --snapshot-root / DCS_SNAPSHOT_ROOT; consumers specify LocalSnapshotRoot. Do not choose or modify generation filenames manually.

For scoped bearer identities, add17 explicitly to the allowed dataset list. Bootstrap administrator/reader/writer credentials resolve all registered datasets; an existing hashed scoped rule does not gain a new dataset automatically. Regenerate/review policies for refresh/minimum/negative-cache budgets as needed. Monitor the new dataset's active/committed generations, source age, lookup status/latency, build failures and process/system memory using [telemetry](TELEMETRY.md) and [PS5.1 monitoring](MONITORING.md).

Dataset status includes generated key/value field metadata and supported action/wire names. The embedded Vue explorer and mutation examples use those descriptors, including noncontiguous IDs and custom Int64 field names; adding a cache does not require another UI ID switch. The explorer offers only registered actions. A scoped identity is initially placed on its first visible cache. The overview shows source/snapshot age, active/committed generation and degradation reasons; stale valid data remains usable. Generate/rebuild the embedded web assets and service together after UI changes.

## Tests and proof

`powershell.exe -NoProfile -File scripts/test-registry-sdk.ps1` generates an isolated fourth contract, compiles the real SDK against it and exercises a noncontiguous ID17 through mmap sync/batch access, binary requests/responses and JSON/negative-cache metadata invalidation. Its hand-built mmap fixture checks the reader independently of the service writer. It leaves the main three-cache contract unchanged.

Add `-WithService` to also copy the current service sources into an owned evidence directory, build a separate registry-cache-service executable with that fourth contract and exercise actual file extraction, immutable writer/reader parity, JSON/binary REST, fourth-only authorization, durable reload and unchanged control-dataset generation. The helper clears/restores ambient DCS configuration, retains source/log/result evidence and stops only its own child. This is short functional proof, not load/soak or SQL authority qualification.

Add `-WithValues` to include ID29 AccountFlags with Boolean, Double, UInt32/GUID fields and ID31 WideRows with an80-field value. SDK-only6/6 and actual six-cache service8/8 passed, including independent value refresh, wide/boxed value parity, oversized-batch refusal, missing JSON fields and nonfinite/invalid binary value rejection. `-Framework net8.0` runs the fixture on the installed .NET8 runtime; net10.0 is default. `-WithService -OnlySets` instead builds/runs two Int64 sets without geographic/value records;4/4 passed. These catch hidden dependencies on example types; the main contract is unchanged.

Records above128 encoded bytes use an indirect native value representation so one wide record cannot inflate every set-only lookup result. Source values remain flat buffers; activation validates contents. Query admission uses a conservative generated JSON response bound for both wire formats and can reject an oversized batch with HTTP413 before allocation. See RUNTIME_POLICY.md. Key/value addition does not close the long-run memory/capacity gates.

When adding a real cache to the main contract, also extend its tiny source/oracle fixtures and the fixture-copy list in tests/service.rs. Run the full Rust suite/clippy, generated C# drift check, live SDK tests, .NET8 library build and native configuration/monitor tests. New workloads require capacity/memory/refresh tests with their actual key distribution. Do not substitute a generated-code compile for end-to-end qualification.

## SQL and rollout limits

Generated source SELECT statements derive dcs table/column names by PascalCase conversion of the dataset and record field names. For this set the source is `dcs.BlockedAccounts(AccountNumber bigint)`. Fixed maps select the key then explicit value columns. Generated SQL row decoding requires matching SQL types; u32 value columns use bigint and reject negative/above-UInt32 values. Missing/wrong/null columns fail the refresh and retain prior data. The operator provisions source tables and runtime SELECT grants through reviewed [versioned migrations](SQL_MIGRATIONS.md).

For SQL, provision the new source table and explicit runtime SELECT grant, apply the schema migrations, then generate/review/register the exact compiled contract using the commands in SQL_MIGRATIONS.md. Registration adds dataset intents and installs static generated create/update/delete bindings. Durable reservations capture revisions per dataset, including noncontiguous IDs. Changed registration fences previous writers; unregistered compiled hashes cannot acquire leases. Drain existing writers and coordinate service/client deployment. Removing datasets and incompatible definition changes are refused. Explicit fingerprint-proven compatible schema upgrades are described in SCHEMA_COMPATIBILITY.md.

Run scripts/test-sql-migrations.ps1 for isolated SQL authority and expanded-contract qualification, including restricted runtime grants, registration rollback/fencing and the old committed-head transition. These are short functional checks; SQL capacity, restore, production identity/TLS and soak gates remain separate.

Adding a dataset changes the contract fingerprint and full manifest membership. Current rollback tooling refuses a fingerprint-changing rollback. Current SDK readers ignore bounded unknown appended dataset entries while preserving their known caches; they still validate every mapped layout and reject duplicate identities. The local old/new contract matrix covers appended membership and explicit schema decoders. Deployed rolling-network/canary/rollback qualification remains TEST-11. Do not infer production compatibility from schema_version staying1.

## GUID and string key caches

`contracts/examples/key-types.json` provides standalone GuidSet and StringSet examples; merge reviewed records/datasets/operations into the application contract rather than replacing a deployed contract with the example. GUID source JSON is an array of UUID strings and SQL source `dcs.GuidSubjects(ClientId uniqueidentifier)`; ordering and binary keys use RFC network bytes, never CLR mixed-endian bytes. String source JSON is an array of strings and SQL source `dcs.StringSubjects(Label varbinary(512))` containing UTF-8 bytes. Generated mutations trim/validate/store canonical bytes; binary SQL identity avoids collation merging. Scope IDs41/59 explicitly and regenerate both languages as with the Int64 example. The explorer uses the generated metadata without another dataset-ID switch.

String identity trims the explicit Unicode White_Space v1 set, preserves case/internal whitespace/composition, rejects null/empty/invalid/oversized keys and limits canonical UTF-8 to512 bytes. Generated clients expose synchronous allocation-free local existence, asynchronous local/REST/Auto and typed mixed batches for both key kinds. WIRE_FORMAT.md describes index/pool geometry and validation. Nullable value fields use explicit nullable metadata and markers; variable string values remain outside the fixed-map format.

Known historical decoder support and compatible in-place schema upgrades are now explicit: SCHEMA_COMPATIBILITY.md describes fingerprint proofs, SQL migration006, remote codec selection, per-schema local fallback files and the exercised old/new matrix. Breaking definition changes and decoder removal still require a coordinated migration. Current automatic deployment rollback remains guarded. Production rolling deployment qualification remains TEST-11.
