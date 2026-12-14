# API v1

Base URL: `http://127.0.0.1:8080/api/v1`. Requests and responses use JSON except the Prometheus endpoint. IDs, offsets in deliveries, and mapped bigint/decimal values are represented as strings where precision matters.

The OpenAPI 3.1 document is at `/openapi.json`; the complete configuration JSON Schema is at `/api/schema`. `/api/v1/capabilities` lists compiled message types, actual Kafka library features, selector syntax, and SQL transport.

## Authentication and concurrency

Send `Authorization: Bearer <API_TOKEN>` when a token is configured. Without a token, the server permits API requests only with a loopback Host, and it refuses a non-loopback HTTP bind. Mutating requests with a foreign browser Origin are rejected. No cookies are used. External frontends can use a same-origin reverse proxy; cross-origin browser access is disabled by default.

Configuration mutations require `If-Match: "<revision>"`, using the revision from `GET /config` or `GET /state`. The configuration endpoint also returns an ETag. A missing precondition returns 428; a stale revision returns 412. Validation failures return 422 and do not modify files. Saves return the new revision and whether the change is staged/requires a pipeline restart.

## Health

| Method | Endpoint | Behavior |
| --- | --- | --- |
| GET | `/health/live` | 200 while the HTTP service is alive; no authentication |
| GET | `/health/ready` | 200 only when SQL, consumers, assignment and worker pool are ready; otherwise 503 |
| GET | `/health` | Alias for readiness |

These health paths are outside `/api/v1`. A dependency outage does not turn liveness into a readiness check. `dcs-log-writer healthcheck` calls readiness and returns a failing exit status if unavailable.

## Read and configure

| Method | Relative endpoint | Request / result |
| --- | --- | --- |
| GET | `/state`, `/status` | Runtime, saved/active revisions, metrics, key cursor, logs, dependency health, assignments, committed offsets and lag |
| GET | `/capabilities` | Actual compiled capabilities |
| GET | `/config` | Complete saved document with ETag |
| PUT | `/config` | Full Document; stages a validated atomic save |
| POST | `/config/validate` | Full Document; validation only |
| GET | `/runtime` | `{saved,active,revision}` |
| PUT | `/runtime` | Complete Runtime object; stages a save |
| GET | `/mappings` | `{items,revision}`; derived `hasFixedStruct` is read-only |
| POST | `/mappings` | New Mapping; 409 for an existing ID |
| GET | `/mappings/{id}` | Saved mapping |
| PUT | `/mappings/{id}` | Complete Mapping; ID must match the path |
| DELETE | `/mappings/{id}` | Stages deletion; at least one mapping must remain |
| POST | `/mappings/validate` | Mapping; syntax, selectors, types, ancestry and fixed-handler checks |

Do not send the derived `hasFixedStruct` property in writes. Saved mappings are not necessarily active. `/state` reports `revision`, `activeRevision`, and `restartPending` explicitly. Validation checks the mapping contract; target SQL objects must be provisioned separately.

## Preview, publish and control

| Method | Relative endpoint | Request / result |
| --- | --- | --- |
| POST | `/dry-run` | `{mapping: Mapping, payload: object}`; returns normalized `entities`, `keyCount`, `ignored`, `previewOnly` |
| GET | `/samples/{type}?ignored=false` | Built-in demo payload; URL-encode the type |
| POST | `/publish` | `{messages: [jsonValue,...]}`; 1..1000 records; returns Kafka delivery coordinates |
| POST | `/actions/flush` | Waits for the writer to flush; no minimum batch size required |
| POST | `/actions/reserve-keys` | Reserves a fresh persisted range; discards the unused current tail |
| POST | `/actions/reload` | Requires If-Match; activates saved mappings; 409 if runtime settings also changed |
| POST | `/actions/restart` | Requires If-Match; returns 202, then drains/restarts the pipeline |
| GET | `/events?after=0&category=BATCH` | Cursor-based retained event window |
| GET | `/deadletters` | Latest 200 durable dead letters with original byte payloads |
| POST | `/deadletters/{id}/retry` | Republishes retained valid JSON to the first configured input topic; original retained |
| GET | `/metrics` | Prometheus counters and gauges; same bearer authentication as the API |

For restart, poll `/state` until `activeRevision` equals the saved revision and `ready` is true. HTTP remains available during draining. Dry-run keys are synthetic integers starting at one, serialized as strings; they do not predict the next real database key.

`POST /publish` reports broker acknowledgement, not SQL completion. Follow metrics, events or your SQL data to confirm persistence. It can intentionally send invalid domain records to exercise the durable dead-letter path. Invalid raw JSON must be produced as bytes with a Kafka producer; a JSON API cannot represent malformed JSON as an object.

## Example client

```python
import json, urllib.request

base = 'http://127.0.0.1:8080/api/v1'
def call(path, method='GET', body=None, revision=None):
    headers = {'Content-Type': 'application/json'}
    # headers['Authorization'] = 'Bearer your-token'
    if revision is not None:
        headers['If-Match'] = f'"{revision}"'
    request = urllib.request.Request(
        base + path, method=method, headers=headers,
        data=json.dumps(body).encode() if body is not None else
             (b'' if method == 'POST' else None))
    with urllib.request.urlopen(request) as response:
        return json.load(response)

config = call('/config')
runtime = config['runtime']
runtime['minBatchSize'] = 250
saved = call('/runtime', 'PUT', runtime, config['revision'])
call('/actions/restart', 'POST', revision=saved['revision'])
```

## Mapping expressions

Selectors support `$`, `.field`, `[index]`, and `[*]`. Entity sources are absolute paths from the message root; column selectors are relative to the entity's source item.

| Expression | Meaning |
| --- | --- |
| `$.amount` | Scalar field on the current source item |
| `@root:$.currency` | Scalar field on the root message |
| `@key:payment_key` | This row's generated primary key; alias must match `assignKeyAs` |
| `@parent:transaction_key` | Generated key of the exact ancestor row |
| `@meta:topic`, `@meta:partition`, `@meta:offset` | Original Kafka coordinates; preview uses synthetic metadata |

Each entity declares `table`, `tvpType`, TVP `parameter` (without `@`), `source`, `assignKeyAs`, `columns`, `columnTypes`, optional `parentKeyRef`, and optional `nullable` column names. `assignKeyAs` is a unique logical alias, so different SQL tables can all use an `Id` column. Exactly one column per entity must use `@key:`. Define parents before children; child source paths must descend from the referenced parent source.

Supported SQL types: `bigint`, `int`, `bit`, `nvarchar(n|max)`, `varchar(n|max)`, `decimal(p,s)`, `numeric(p,s)`, `date`, `datetime2`, and `datetimeoffset`. Decimal precision is at most 38. Use plain decimal strings for exact monetary input; scientific notation is rejected. `varchar` accepts ASCII; use `nvarchar` for Unicode. Timestamps must fit SQL Server's date/offset range and seven fractional digits; datetime2 timezone inputs are normalized to UTC.

Fixed mappings use their compiled rules and flag path. Select dynamic mode before changing either. Fixed mode rejects unknown input fields; dynamic mappings may ignore unmapped input fields.
