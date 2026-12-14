# Kafka authentication with client certificates (mutual TLS)

The standard build includes Kafka TLS. The consumer and the API/CLI demo publisher use the same `runtime.kafkaSettings`. To authenticate with certificates, use `security.protocol: "SSL"`, a trusted broker CA, a client certificate chain and its matching private key. `SSL` is librdkafka's configuration name for TLS transport and certificate authentication; SASL is not required for a broker using mutual TLS.

The broker must expose a TLS listener, trust the issuing CA of your client certificate, require client authentication (`ssl.client.auth=required` on Kafka), and grant the certificate principal permission to read the topic and join the configured group. Give the publisher write permission if you use it. Your broker administrator supplies the principal/ACL conventions. A CA file alone authenticates the server; it does not authenticate this consumer to the broker.

## Certificate files

Obtain these from your organization or broker operator:

| File | Contents |
| --- | --- |
| `ca.pem` | PEM CA chain trusted to issue broker certificates |
| `client.pem` | Client leaf certificate followed by intermediate certificates in PEM format; client-auth usage |
| `client.key` | Matching PEM private key, readable only by the service account |

Use DNS bootstrap names present in the broker certificate SANs. Every advertised broker address must resolve, be reachable and match its certificate. Keep certificate verification and hostname verification enabled. Ensure host/container clocks are correct and certificates are within validity dates.

## Configuration

Update these fields inside the existing document's `runtime` object; this is a fragment, not a complete replacement configuration:

```json
{
  "brokers": "broker1.example.net:9093,broker2.example.net:9093",
  "topic": "transactions",
  "consumerGroup": "pulsebridge-production",
  "kafkaSettings": {
    "security.protocol": "SSL",
    "ssl.ca.location": "/run/kafka-certs/ca.pem",
    "ssl.certificate.location": "/run/kafka-certs/client.pem",
    "ssl.key.location": "/run/kafka-certs/client.key",
    "enable.ssl.certificate.verification": "true",
    "ssl.endpoint.identification.algorithm": "https"
  }
}
```

All Kafka setting values are strings. On native Windows use paths such as `C:/PulseBridge/certs/client.key` or escape backslashes in JSON. Paths are resolved inside the running application's filesystem; a host path is not a container path. An encrypted key can use librdkafka's `ssl.key.password`, but this value is persisted in configuration and returned to authenticated API clients. Protect the configuration accordingly. The app does not expand environment variables inside `kafkaSettings`; do not enter `${PASSWORD}` expecting substitution. Prefer a private key protected by service-account file permissions when avoiding a persisted passphrase.

For a running service use the Runtime screen's Kafka settings JSON, or fetch `/api/v1/config`, preserve every runtime field, merge the values above and `PUT /api/v1/runtime` using the current quoted `If-Match` revision. Then `POST /api/v1/actions/restart` using the new revision. Restart drains the old consumer and creates a new TLS client. A mapping reload alone does not replace Kafka clients. For initial setup, stop the service, edit `service.json`, run `validate`, then start. Validation checks configuration syntax and build capabilities, not broker access or certificate trust.

## Container mounts and build

Create `compose.certs.yaml` next to `compose.yaml`:

```yaml
services:
  consumer:
    volumes:
      - ./certs:/run/kafka-certs:ro
```

Put the three files in `certs/` (excluded from source control), save the runtime settings above, and run:

```powershell
docker compose -f compose.yaml -f compose.certs.yaml up -d --build consumer
docker compose logs -f consumer
```

The standard Dockerfile includes the OpenSSL build prerequisites and statically links vendored OpenSSL. Standard `cargo build --release --locked` includes TLS as well. For a deliberately minimal PLAINTEXT build, use `cargo build --release --locked --no-default-features`; this executable rejects TLS configurations. Explicit `--features kafka-tls` also works. `/api/v1/capabilities` reports the actual compiled librdkafka features; look for `ssl`.

The Compose example still starts its local PLAINTEXT Kafka dependency. Configuring external brokers does not secure or reconfigure that demo broker. For an external deployment remove the unused demo dependencies in your deployment manifest, provision SQL separately, and keep the service configuration/data mounts persistent.

## Verify and rotate

1. Check `/health/ready` returns 200 and `/api/v1/state` shows an assignment for the configured topic. A live HTTP server alone is not proof of successful Kafka authentication.
2. Publish a unique supported payload, either through `/api/v1/publish` or another authenticated producer. Confirm the consumed/persisted counters and actual SQL rows. Broker delivery acknowledgement alone is insufficient.
3. For rotation, install a matching replacement certificate/key pair and the CA chain, with overlapping broker trust if needed. Restart the process after changing mounted certificate files so clients reopen them; an API pipeline restart also recreates consumer clients. Check readiness, broker authentication logs and a fresh end-to-end record. Roll back the pair and restart if authentication fails.

Inspect logs for expired certificates, issuer/trust errors, key mismatch, hostname mismatch and authorization errors. Topic/group authorization failures require broker ACL changes, not disabling TLS verification. Never troubleshoot by turning off verification in a deployed configuration.

## Repeatable integration proof

With the supplied SQL initialized and Docker running:

```powershell
docker compose up -d sql-init kafka-init
docker build -t dcs-log-writer:tls .
python scripts/prove-mtls.py
```

Python 3 is required. This script creates its own isolated TLS Kafka broker and service containers, uses a temporary CA and client certificates, and leaves the existing broker/application unchanged. Port 8083 must be free. It verifies the Rust publisher authenticates, the Rust consumer consumes, a real SQL row is inserted, and the broker rejects a producer missing its client certificate. Hostname and CA verification stay enabled. Evidence is written to `artifacts/mtls-proof.json`, with logs/certificates in `artifacts/mtls-proof/`. It removes only its own containers. Generated keys are test-only and expire after two days; do not deploy them.

The configuration names and certificate behavior follow the upstream [librdkafka configuration reference](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) and [TLS introduction](https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md#ssl).
