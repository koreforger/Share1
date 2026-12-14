# Developer guide: message types and mappings

## Code map and execution model

`src/main.rs` hosts the CLI/HTTP lifecycle; `config.rs` validates and persists configuration; `mapping.rs` implements fixed handlers, dynamic selectors and SQL coercions; `pipeline.rs` polls Kafka, transforms, allocates keys and writes batches; `state.rs` holds telemetry and durable dead letters; `api.rs` exposes all operator functions. `web/` uses those same APIs. No ingestion behavior should depend on the browser.

Every input is a JSON object with a case-sensitive `type` discriminator. The top-level `DoNotStore: true` flag is checked before domain processing, key allocation and SQL. A mapping's `doNotStorePath` may add a mapped flag path; use a boolean. Unknown non-ignored types and invalid records go to the durable dead-letter file. A skipped record never needs domain keys. Do not implement new handlers that write SQL directly: produce rowsets and let the single writer own SQL and offset acknowledgement.

## Fixed versus dynamic

| Choice | Add/change without rebuild? | Behavior |
| --- | --- | --- |
| New dynamic type | Yes | Configure selectors and SQL types; compile selectors on activation |
| Dynamic override of a fixed type | Yes | Same discriminator, dynamic rules replace the compiled fast path |
| New fixed type | No | Add typed Rust deserialization, validation and row construction, then rebuild/deploy |

Fixed handlers currently exist for `demo.transaction.v1` and `CardTransaction.v2`. Fixed mode requires canonical rules and flag path from `config/default-mappings.json`; modifying either requires dynamic mode. A stored-procedure change is still validated separately. `hasFixedStruct` in API responses is read-only metadata, not part of a saved mapping. Unknown fields in fixed payload structs are rejected. Dynamic mappings can ignore unmapped fields.

## Add a dynamic type end to end

This minimal example introduces `CustomerCreated.v1`. Keep the SQL script in your schema migrations and execute it against `DcsDemo` before activating the mapping. SQL type creation is a one-time migration; changing a TVP requires a planned type/procedure migration.

```sql
CREATE TABLE dbo.Customers (
    customer_id bigint NOT NULL PRIMARY KEY,
    external_id nvarchar(100) NOT NULL,
    display_name nvarchar(200) NULL
);
GO
CREATE TYPE dbo.CustomerTvp AS TABLE (
    customer_id bigint NOT NULL,
    external_id nvarchar(100) NOT NULL,
    display_name nvarchar(200) NULL
);
GO
CREATE PROCEDURE dbo.IngestCustomers @customers dbo.CustomerTvp READONLY AS
BEGIN
    SET NOCOUNT ON;
    INSERT dbo.Customers(customer_id, external_id, display_name)
    SELECT customer_id, external_id, display_name FROM @customers;
END;
GO
```

Save this mapping as `customer-mapping.json`:

```json
{
  "id": "customer_created_v1",
  "type": "CustomerCreated.v1",
  "description": "Customer creation",
  "mode": "dynamic",
  "doNotStorePath": "$.DoNotStore",
  "storedProc": "dbo.IngestCustomers",
  "rules": {
    "entities": [{
      "table": "dbo.Customers",
      "tvpType": "dbo.CustomerTvp",
      "parameter": "customers",
      "source": "$",
      "assignKeyAs": "customer_key",
      "parentKeyRef": null,
      "columns": {
        "customer_id": "@key:customer_key",
        "external_id": "$.customerId",
        "display_name": "$.name"
      },
      "columnTypes": {
        "customer_id": "bigint",
        "external_id": "nvarchar(100)",
        "display_name": "nvarchar(200)"
      },
      "nullable": ["display_name"]
    }]
  }
}
```

The SQL column names, types and nullability must match the TVP. `table` identifies the output rowset; the configured stored procedure performs actual inserts. `parameter` is the procedure's TVP parameter name without `@`. Procedures must accept all configured TVPs, use `SET NOCOUNT ON`, return no result sets, and participate in the caller transaction. Do not commit/rollback it independently or perform external side effects. The writer sends native TDS TVP parameters, resolves SQL column ordinals once per connection, filters already-receipted messages and invokes the procedure in the same transaction as its receipts. TVP column sets must match the mapping. No JSON row payload is sent to SQL.

Create and test through the API (Python standard library):

```python
import json, urllib.request
BASE = 'http://127.0.0.1:8080/api/v1'
TOKEN = ''  # set when API_TOKEN is configured
def call(path, method='GET', body=None, revision=None):
    headers = {'Content-Type': 'application/json'}
    if TOKEN: headers['Authorization'] = 'Bearer ' + TOKEN
    if revision is not None: headers['If-Match'] = f'"{revision}"'
    request = urllib.request.Request(BASE + path, method=method, headers=headers,
        data=json.dumps(body).encode() if body is not None else
             (b'' if method == 'POST' else None))
    return json.load(urllib.request.urlopen(request))

mapping = json.load(open('customer-mapping.json', encoding='utf8'))
payload = {'type': 'CustomerCreated.v1', 'DoNotStore': False,
           'customerId': 'customer-001', 'name': 'Ada'}
call('/mappings/validate', 'POST', mapping)
preview = call('/dry-run', 'POST', {'mapping': mapping, 'payload': payload})
assert preview['keyCount'] == 1 and not preview['ignored']
config = call('/config')
saved = call('/mappings', 'POST', mapping, config['revision'])
call('/actions/reload', 'POST', revision=saved['revision'])
call('/publish', 'POST', {'messages': [payload]})
```

Check the state/events and `dbo.Customers` for SQL completion. Test `name: null`, missing required `customerId`, wrong scalar types and `DoNotStore: true`. Dry-run uses synthetic keys and never allocates SQL keys or commits Kafka offsets. It validates transformations but does not check whether SQL objects actually exist. The console offers the same validate/save/preview/reload workflow.

## Map objects, arrays and relationships

Every entity's `source` is absolute from the whole message; column selectors are relative to the selected item. Define parent entities before children. For the existing nested card example:

| Entity | Source | Key alias | Parent alias |
| --- | --- | --- | --- |
| CardTransactions | `$` | `transaction_id` | none |
| Payments | `$.payments[*]` | `payment_id` | `transaction_id` |
| Beneficiaries | `$.payments[*].beneficiaries[*]` | `beneficiary_id` | `payment_id` |

A payment's `transaction_id` column uses `@parent:transaction_id`; a beneficiary's `payment_id` uses `@parent:payment_id`. The transformer matches the exact ancestor location, so siblings receive their own parent's key. `assignKeyAs` is a logical alias independent of SQL column names: two tables can both use `Id`, with distinct aliases `order_key` and `line_key`. Each entity must have exactly one matching `@key:` column and a unique key alias. Child source paths must descend from the referenced parent's source. Empty source arrays produce zero rows; they still receive durable Kafka receipts when completed.

| Expression | Meaning |
| --- | --- |
| `$`, `$.field`, `$.nested.field` | Current item or one of its fields |
| `$.items[0]`, `$.items[*]` | Array index or fan-out in entity sources |
| `@root:$.currency` | Root field even while processing a nested item |
| `@key:line_key` | Generated key for this row |
| `@parent:order_key` | Generated key of this row's ancestor |
| `@meta:topic`, `@meta:partition`, `@meta:offset` | Original Kafka coordinates |

This is a deliberately limited selector grammar, not full JSONPath: no filters, recursive descent, quoted field names, arithmetic or joins. A column must select at most one scalar. A missing or null column requires its name in `nullable`. Whole objects and arrays cannot be coerced into scalar SQL columns; fan them out as entities or extend the implementation explicitly.

## Type conversions

`columns` and `columnTypes` must contain exactly the same SQL column names. Identifiers use letters, digits and underscores (cannot start with a digit), with schema-qualified `schema.name` for tables, TVP types and procedures. Unsupported SQL types are rejected at configuration validation.

| SQL type | Accepted input / limits |
| --- | --- |
| `bigint`, `int` | Integer JSON number or integer text, within signed 64/32-bit range; no fractional or exponential form |
| `bit` | Boolean or scalar text/number `true`, `false`, `1`, `0` |
| `nvarchar(n)` / `(max)` | JSON string; `n` is 1..4000 UTF-16 code units |
| `varchar(n)` / `(max)` | ASCII JSON string; `n` is 1..8000 |
| `decimal(p,s)`, `numeric(p,s)` | Plain decimal number/text; `p` 1..38, `s` 0..p; overflow and excessive fraction digits rejected |
| `date` | ISO `YYYY-MM-DD`, year 1..9999 |
| `datetime2` | ISO local timestamp or RFC3339 timestamp normalized to UTC; at most 7 fractional digits |
| `datetimeoffset` | RFC3339 with timezone, SQL-compatible range, offset up to ±14 hours, at most 7 fractional digits |

Use decimal strings such as `"9007199254740993.12"` for money across clients that otherwise round JSON numbers. The service preserves numeric precision but cannot recover digits lost before publishing. Prepared scalar values and real bigint keys are emitted as strings to avoid JavaScript precision loss. No automatic rounding is performed. SQL type `datetime2`/`datetimeoffset` syntax here has no explicit precision suffix. Match the TVP definition's precision to the application's accepted values.

## Add a compiled fixed type

Start with a working dynamic mapping and SQL migration, then add the fast path:

1. Add the canonical mapping to `config/default-mappings.json`, with its final discriminator and `mode: "fixed"`. Add that discriminator to `config::has_fixed` in `src/config.rs`.
2. Add typed `serde::Deserialize` structs in `src/mapping.rs`. Follow `Demo` or `Card`: rename wire fields explicitly, include the discriminator and flag, and use `deny_unknown_fields`. Do not use floating-point fields for exact money; retain `serde_json::Value` or decimal text and call `coerce`.
3. Add a branch in `CompiledMapping::prepare_fixed_bytes`. Deserialize directly from payload bytes, verify the discriminator and domain constraints, then construct rowsets in exactly the canonical entity order. Populate key placeholders consistently with the existing handlers; common key assignment replaces them later. Do not allocate keys, write SQL or acknowledge offsets inside the handler. Preserve the common row ceiling, coercion and relationship machinery after the match.
4. Add the same validation to `validate_fixed`, used by preview/general preparation. This keeps preview and the byte fast path consistent. Add a `sample` branch if the sample endpoint and CLI should support the new type (currently only built-in sample types have meaningful fixtures).
5. Add tests comparing fixed-byte and dynamic results for the same canonical mapping, including multiple nested parents, empty arrays, invalid fields, exact decimals and row ceilings. Extend API publish/SQL proof to test actual TVPs and foreign keys. Use a unique event ID in live tests.
6. Build and deploy the new binary/image. Existing `service.json` is never replaced by embedded defaults: explicitly add the new mapping through the API or a stopped-process configuration migration. Activate it with reload; a binary replacement requires process restart.

Reference tests are at the bottom of `src/mapping.rs`. Fixed canonical rules are guarded in `Document::compile`; changing canonical rules for an existing deployed fixed type may invalidate old saved documents. Prefer a new version discriminator (`CustomerCreated.v2`) for breaking wire/schema changes, and migrate existing config deliberately.

For an operational override, read the existing saved mapping, set `mode` to `dynamic`, update expressions/types, validate, dry-run, save using `PUT /mappings/{id}` with `If-Match`, then reload. Switching back to fixed requires restoring the exact embedded rules and flag path. In-flight messages keep their original compiled snapshot; a restart is necessary to replay records stuck with an unprovisioned SQL mapping.

## Build and verify

Native TVPs use the pinned Tiberius 0.13.0 source under `vendor/tiberius`. The small metadata-cache and ExecuteSQL RPC changes are documented in [the driver patch note](../vendor/TIBERIUS-PATCH.md). Domain procedures keep their existing TVP signatures; `sql/init.sql` also provisions the two internal receipt/row-ownership TVP types. The additional live scalar and rotation proof is `python scripts/prove-tvp-rotation.py` after building the native debug executable and initializing the supplied SQL/Kafka environment.

```powershell
cargo fmt --check
cargo test --locked
cargo clippy --all-targets -- -D warnings
docker build -t dcs-log-writer:tls .
python scripts/prove-mtls.py
```

TLS is a default feature. `--no-default-features` deliberately builds a PLAINTEXT-only executable; TLS settings are rejected in that build. Use the Docker build on hosts without the OpenSSL build prerequisites. For changes to web styling run `npm ci` and `npm run build:css`, then rebuild Rust because assets are embedded. Run `scripts/prove.ps1` for the full local integration suite; it intentionally interrupts test dependencies. See [installation](INSTALLATION.md), [API](API.md), [certificate authentication](KAFKA-TLS.md), and [operations](OPERATIONS.md).
