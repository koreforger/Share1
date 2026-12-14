# V3 file and lookup framing

All integers use explicit little endian, IEEE754 binary64 for coordinates, signed Int64 account numbers, and canonical RFC UUID bytes (not CLR Guid.ToByteArray layout). Never use runtime struct memory layout.

## Immutable snapshots

The 128-byte header is followed by sorted keys and a fixed-width value/index region. Hash is SHA256 over the entire file with bytes 88–119 zeroed. The committed manifest must match the header, hash and length; a filename alone is not authority.

| Offset | Encoding | Field |
|---|---|---|
| 0 | 8 bytes | `MMCACHE\0` |
| 8 / 10 | u16 / u16 | Major 3 / header length 128 |
| 12 / 16 | u32 / u32 | Permanent dataset ID / schema version |
| 20 / 21 / 22 / 23 | u8 each | Kind / key encoding / value encoding / endian marker 1 |
| 24 / 32 | u64 each | Generation / leadership epoch (positive signed-64 range) |
| 40 / 48 | u64 each | Created Unix ms / record count |
| 56 / 64 | u64 each | Key offset 128 / key bytes |
| 72 / 80 | u64 each | Value offset / value bytes |
| 88 | 32 bytes | SHA256 |
| 120 / 124 | u32 each | Key / value strides |

Wealth: kind1/key1/value0, strides8/0. Payment: kind2/key1/value1, strides8/36. Payment value is i32 profile, i64 nid, i32 exception_code, i32 payments_in_window, canonical UUID16. Values align by sorted account position, with no implicit padding.

Geo is an explicit implementation extension to the original generic layout: kind4/key4/value3, strides24/24. Keys are canonical latitude f64, longitude f64, bool byte0/1 and seven zero pad bytes, sorted by coordinates then accuracy. Value region contains XYZ unit vectors in an implicit median KD tree; axis is depth modulo3. Rust and C# independently validate ordering, unit vectors and tree bounds. Radius lookup uses spherical distance; it does not interpret these vectors as domain values. Incompatible older implementations must reject this kind.

`active.json` contains a version3 manifest, cluster identity and the node's available registered snapshot entries; partial availability does not create empty datasets. `previous.json` and `fallback.json` retain authorized recovery metadata. Source-read time is in the manifest, distinct from file creation and SQL verification time. Publication never overwrites an immutable file; files include unique generation and UUID suffixes. Partial downloads are never activated.

## Explicit schema metadata and nullable values

`contract-gen --metadata` exports the same deterministic schema JSON embedded in Rust and `DatasetContracts.MetadataJson` in C#. Authenticated readers can inspect their permitted datasets at `/v1/contracts`. It describes actual field offsets/payload widths, scalar encodings, snapshot strides/padding, key ordering/normalization, null markers, supported decoder versions and a semantic layout fingerprint. Explicit field `encoding` declarations must match the declared scalar type; arbitrary layouts are rejected. Current decoder support is schema1; wider rolling compatibility remains COMPAT-01.

Fields are nonnullable by default. Only explicitly declared nullable value fields use `nullable:true`. Each adds one byte immediately before its usual fixed-width payload:0=null,1=present. A null payload must be allzero; other tag values/nonzero null payloads are invalid. A present payload can contain zero, false or a nil UUID and is distinct from null. Required nullable JSON properties must still be present; omission is invalid. Keys and operation key arguments cannot be nullable. Nonnullable layouts, including the original36-byte payment value, do not change.

New committed snapshot metadata includes `layout_fingerprint`, verified before decoding. This binds field meaning/order/encoding/null representation as well as strides; equal byte length is insufficient. Only the explicitly frozen original V3 layouts in `codegen/legacy-v3.json` allow absent fingerprints for compatibility. Custom/new layouts require them. An incompatible active layout may use a separately authorized compatible fallback; otherwise return a technical unavailable/schema result, never a cache miss. The fingerprint does not change file format3 or existing header bytes, and is distinct from the full-file SHA256.

## DCL3 HTTP lookup envelope

POST `/v1/lookups`, Content-Type `application/vnd.dcs.lookup`. Envelope: magic `DCL3`4, major u16=3, flags u16, request UUID16, operation count u32. Request flags: bit1 (2) asks for timestamps. Response echoes the UUID/count and flags with bit0 (1) set. Unknown flags fail.

Each request record: length u32 excluding itself; operation ID u32; dataset ID u32; schema u32; opcode u8; three reserved zero bytes; minimum preferred generation i64; key length u32; canonical key bytes. Base length28. IDs must be unique; count1..1000; body≤1MiB; key≤512 bytes. Opcodes:1 Exists,2 Fetch,3 geographic proximity. Geo exact wire key is17 bytes (two doubles plus bool); close key is24 (lat,lon,distance).

Each response record: length u32 excluding itself; operation ID u32; dataset ID u32; schema u32; actual generation i64; status u8; flags u8 (bit0 stale, bit1 freshness unknown); reserved u16=0; value length u32; value bytes. Base length28. With metadata requested, append source-read Unix ms u64 and snapshot-created Unix ms u64 (zero unknown), after the value. Response maximum2MiB. A Found Fetch requires the complete canonical value; membership has no value.

Status codes:1 Found,2 NotFound,3 DatasetUnavailable,4 InvalidKey,5 SchemaMismatch,6 NotAuthorised,7 Failed. Denied entries return generation0. Preferred generation is a freshness preference, not permission to invent absence. A peer attempt is bounded to one hop and250ms; valid stale fallback is explicit. Batches pin one store and use the maximum preference for each dataset. Every successful lookup batch includes `X-Dcs-Cluster-Id`; clients reject identity changes.

The server also supports descriptive JSON operations with the same logical semantics. Binary timestamp framing is opt-in so requests without that flag retain the original response layout. Protocol/codec drift tests are in `tests/service.rs` and the C# integration runner.

## String set keys

`kind:string_set` uses snapshot kind3, key encoding3, pool encoding2,16-byte key index stride and zero value stride. Each sorted index entry holds absolute pool offset u64 little-endian, UTF-8 byte length u32, and four zero bytes. Header key region is exactly count*16 bytes; the value region is the contiguous string byte pool. Entries must reference that pool in order without gaps, overlap or unused bytes. Readers validate all arithmetic, UTF-8, lengths, normalization and strict unsigned UTF-8 byte ordering before searching.

String identity version1 trims the25 Unicode White_Space codepoints listed in generated metadata. It preserves case, internal whitespace and Unicode composition; U+200B/U+FEFF are preserved. Canonical keys contain1..512 UTF-8 bytes after trimming. Null/empty/whitespace-only, invalid Unicode and oversized keys are rejected; no truncation. Rust/C# and the explorer share the explicit whitespace set rather than runtime-specific Trim defaults. Binary request framing may contain outer whitespace beyond512 raw bytes for string keys within the overall request cap; the canonical key must still fit512 bytes. Generated clients normalize before framing.

SQL string source columns use `varbinary(512)` containing canonical UTF-8, so SQL collation, case folding and trailing-space comparison cannot merge identities. Generated mutations convert and validate Unicode before storing those bytes. Source extraction validates UTF-8 and applies the same canonicalization; duplicate canonical keys reject by default. Use explicit deduplication only when the dataset policy permits it. Source strings use charged fixed-capacity storage; synchronous C# string mmap existence encodes into bounded stack storage and allocates no per-call key buffer.
