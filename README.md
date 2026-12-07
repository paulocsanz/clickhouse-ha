# clickhouse-ha

The official `clickhouse/clickhouse-server` image with a small Rust wrapper in front of it, following the contract
the `mongo-ha`, `redis-ha` and `mysql-ha` images share. Standalone mode only for now; replication, Keeper and the
HAProxy edge come next.

## What the wrapper changes

| | Upstream image | This image |
|---|---|---|
| No password given | Starts, `default` user with an empty password reachable from loopback | Refuses to start |
| Server log | Files inside the container at `trace`; nothing on stdout without a terminal | stdout, one JSON object per line with `level` and `message`, at `information`; no log files |
| TLS | Off | HTTPS on 8443 and native protocol on 9440, next to the plain 8123 and 9000 |
| Listen addresses | `::` and `0.0.0.0`; where `::` already takes IPv4, a warning per port on every start | One address when one covers every interface |
| `clickhouse-client` in the container | Does not trust the server certificate | Trusts the CA on the volume, so a TLS connection to the service's own domain verifies |
| Health | none | `GET :8080/health` and `GET :8080/role` |
| Server stops on its own | Container exits with the server's code, 0 included | Container always exits with a failure |

Everything else is upstream's entrypoint, unchanged: `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`,
`CLICKHOUSE_PASSWORD_FILE`, `CLICKHOUSE_DB`, `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT`, init scripts in
`/docker-entrypoint-initdb.d`. The password is applied from the variable on every boot, so changing it takes a
redeploy.

Running another program (`docker run <image> clickhouse-client ...`, `bash`) bypasses the wrapper.

## Variables

| Variable | Default | |
|---|---|---|
| `CLICKHOUSE_PASSWORD` | required | Or `CLICKHOUSE_PASSWORD_FILE`, or `CLICKHOUSE_SKIP_USER_SETUP=1` when users come from your own `users.d` files |
| `CLICKHOUSE_LOG_LEVEL` | `information` | Any ClickHouse logger level; an unknown value falls back to the default |
| `CLICKHOUSE_TLS_ENABLED` | `true` | `false` opens no TLS listener and issues no certificate |
| `SSL_CERT_DAYS` | `820` | Validity of the server certificate |
| `CLICKHOUSE_SHUTDOWN_TIMEOUT` | `60` | Seconds the server gets after SIGTERM before it is killed |
| `HEALTH_PORT` | `8080` | |

## TLS

A private CA is created once in `/var/lib/clickhouse/railway-tls/` and kept for the life of the volume. The server
certificate is signed by it and lists `RAILWAY_TCP_PROXY_DOMAIN`, `RAILWAY_PUBLIC_DOMAIN`, `RAILWAY_PRIVATE_DOMAIN`
(those that are set), `localhost` and loopback. It is reissued within 30 days of expiry or when that list changes; a
client that trusts `ca.crt` keeps working across reissues.

```bash
clickhouse-client --secure --host "$RAILWAY_TCP_PROXY_DOMAIN" --port "$RAILWAY_TCP_PROXY_PORT" \
  --user default --password "$CLICKHOUSE_PASSWORD"
```

The CA is not in any public trust store: pass `ca.crt` to the client, or accept the certificate unverified
(`--accept-invalid-certificate`), which still encrypts the connection.

## Health

- `GET /health`: 200 once the final server answers `/ping`. During first-boot initialization upstream runs a
  temporary server on loopback; the probe stays 503 until the real one is up.
- `GET /role`: 200 `{"role":"primary"}` when healthy. ClickHouse has no single primary, so every healthy member
  answers 200 and there is no switchover route.

## Build and test

```bash
docker build -f clickhouse-wrapper/Dockerfile -t clickhouse-ha:local .
```

```bash
test/e2e.sh
```

`CLICKHOUSE_VERSION` (build argument, default `26.8`) picks the upstream tag. The e2e builds the image and runs
every scenario against real containers; it removes what it creates.

## Not done yet

- Replication, ClickHouse Keeper and the HAProxy edge (HA mode).
- Backup to a bucket.
- Live password rotation (`POST /credentials/rotate`).
- Retention for the `system.*_log` tables. Upstream keeps most of them forever; their growth on a small volume has
  not been measured yet.
- Cache sizes. Upstream sizes its caches from the container's memory limit.
