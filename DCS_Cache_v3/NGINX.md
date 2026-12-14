# NGINX reverse proxy

The development implementation uses a Linux NGINX container and a PowerShell5.1 health controller. Production DNS, service identities, certificates, redundancy and deployment qualification remain deferred. The example policy contains placeholders and cannot route a real cluster until configured.

Copy `deploy/nginx/proxy-policy.example.json` to an instance directory. Set the actual `expected_cluster_id` from the service readiness/catalogue response, node readiness URLs and upstream host:port addresses. Every readiness request uses a reader bearer credential. Supply that credential as a current-user DPAPI token file, generated under the controller's own account:

```powershell
Read-Host 'Readiness token' -AsSecureString | ConvertFrom-SecureString | Set-Content C:\DcsProxy\reader.dpapi
powershell.exe -NoProfile -File scripts/update-nginx.ps1 -Mode Initialize -PolicyFile C:\DcsProxy\policy.json -Root C:\DcsProxy\instance
```

Initialization creates a dedicated owned configuration and an all-down upstream pool. It refuses to replace an existing installation. Place `frontend.crt`, `frontend.key` and `backend-ca.crt` in the instance's `tls` directory, restrict private-key/token ACLs, and mount the instance directory read-only at `/etc/nginx/dcs` in an NGINX container. Use its appropriate approved image, bounded Docker log rotation and a label `dcs.cache.proxy.root` equal to the controller's absolute instance path. Start NGINX with `nginx -c /etc/nginx/dcs/nginx.conf -g 'daemon off;'` and publish container8443 through the intended protected network. The supplied template is for Linux container paths; native Windows NGINX installation is not provided.

```powershell
powershell.exe -NoProfile -File scripts/update-nginx.ps1 -Mode Run -PolicyFile C:\DcsProxy\policy.json -Root C:\DcsProxy\instance -TokenFile C:\DcsProxy\reader.dpapi -DockerContainer dcs-cache-proxy-example
```

The controller verifies container ownership before configuration tests/reloads. One controller owns an instance lock. Healthy nodes must return HTTP200, Boolean `read_ready:true` and the expected cluster identity for the configured consecutive sample count. A failure or drain removes the node immediately on the next cycle; recovery requires consecutive healthy samples. No ready nodes produces an all-down pool and technical503 responses. Policy node membership/drain changes are reloaded each cycle; transport, TLS name and cluster identity changes require a separately reviewed installation. Readiness bodies are capped at32KiB and each request has a total deadline. A cycle probes at most16 nodes sequentially, so detection time includes those request deadlines plus the poll interval; choose settings for the actual fleet.

Upstream updates are atomic, checked with `nginx -t`, then gracefully reloaded. Failed checks/reloads restore the previous on-disk upstream file and expose `apply_failed`; they are not a healthy routing result. Set a node's `draining:true` before stopping it and allow the configured10-second worker drain window. Inflight work can finish within that bound; long-lived streams can be closed at the deadline. NGINX performs no election or generation leadership decision.

Frontend TLS permits TLS1.2/1.3. Backend TLS verifies its CA and common configured service name. Production readiness probes use normal OS trust/name checks. Explicit development mode allows loopback HTTP and synthetic loopback certificate pins only; it is not a production trust setting. The NGINX backend still verifies TLS normally against the supplied CA. Client authorization is forwarded to Rust and admin authorization remains enforced there.

Lookup POSTs may retry a failed upstream within two attempts/two seconds. Administrative and other requests have retries disabled, preserving write semantics. Connect/read/send/body/keepalive limits are explicit; snapshot streaming has a separate idle timeout. NGINX read timeouts are idle bounds, while the Rust service and SDK also enforce their execution deadlines. These settings follow the official [proxy directive documentation](https://nginx.org/en/docs/http/ngx_http_proxy_module.html) and [worker shutdown documentation](https://nginx.org/en/docs/ngx_core_module.html#worker_shutdown_timeout).

Access logs contain fixed route categories, status, bytes and elapsed times, never raw query keys or credentials. Noncritical error logging is suppressed because ordinary NGINX error lines can contain request URIs. Configure bounded container log retention; use the Rust audit/metrics for detailed application failures. `/metrics` and the existing `scripts/monitor-cache.ps1` continue to monitor each Rust node and the routed endpoint. `scripts/monitor-nginx.ps1 -Root C:\DcsProxy\instance` checks controller freshness and ready-node count (exit2 for failed/stale/unknown/no-ready). `docker stats --no-stream` supplies container CPU/memory. Read `status.json` for bounded per-node health/drain state. Run at least two independently monitored proxies behind the deployment's VIP/load balancer for proxy redundancy; that deployed design remains to be qualified.

The controller requests "application/vnd.dcs.health+json" via Accept. Rust then returns only readiness and cluster identity, with the same authorization and HTTP200/503 semantics, without serializing the full contract catalogue. This keeps readiness within its32KiB probe bound even for many wide dataset schemas. Clients omitting that media type retain the existing full readiness diagnostics.


Readiness uses an asynchronous header deadline in addition to bounded body reads, rather than relying solely on the .NET Framework synchronous timeout (whose DNS behavior can exceed a short configured value). At most16 outstanding probes are retained, including cancelled operations awaiting cleanup; no extra probes queue when that limit is occupied. See the [Framework timeout contract](https://learn.microsoft.com/en-us/dotnet/api/system.net.httpwebrequest.timeout?view=netframework-4.8.1). Probes contact nodes directly rather than inheriting an OS HTTP proxy.

