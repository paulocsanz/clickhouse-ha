# clickhouse-ha

The official `clickhouse/clickhouse-server` image with a small Rust wrapper in front of it, following the contract
the `mongo-ha`, `redis-ha` and `mysql-ha` images share. One image, three modes (`CLICKHOUSE_MODE`): the server,
standalone or as a replica; a ClickHouse Keeper node; and the HAProxy edge of a cluster.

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
| `CLICKHOUSE_TLS_EXTRA_HOSTNAMES` | none | More names for the certificate, comma-separated (the edge's) |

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
(`--accept-invalid-certificate`), which still encrypts the connection. In a cluster the first replica's CA signs
for every replica: see "One CA for the cluster".

## Health

- `GET /health`: 200 once the final server answers `/ping`. During first-boot initialization upstream runs a
  temporary server on loopback; the probe stays 503 until the real one is up.
- `GET /role`: on a server with no replication, 200 `{"role":"primary"}` when healthy. In a cluster every replica
  takes writes, so "primary" names something else: the node a revert to standalone keeps. The first replica
  answers 200 only while it holds everything the others hold (no part to fetch, no log entry or DDL not applied,
  connected to Keeper); while it lags it answers 503 `{"role":"replica","reason":"..."}`. Every other replica
  answers 503 `{"role":"replica"}`. The template declares it as `dataNodeRoleCheck`, so the panel's revert waits for
  the first replica to catch up, and the platform refuses a revert while it has not. There is no switchover route.

## Cluster

`template/clickhouse-ha.json` is the overlay: the standalone service becomes the first replica, and it adds more
replicas, three Keeper nodes and the edge. All of them run this image.

| Service | Variables | |
|---|---|---|
| Replica | `CLICKHOUSE_REPLICATION_ENABLED=true`, `CLICKHOUSE_KEEPER_HOSTS` (`host:9181,...`), `CLICKHOUSE_INTERSERVER_PASSWORD` (required; the template generates it on `Keeper-1`, since a generated variable is skipped on a service that already exists), `CLICKHOUSE_KEEPER_PASSWORD` (the secret the replicas authenticate to Keeper with, generated the same way; without it Keeper is open) | Every replica holds all the data and takes reads and writes. One shard |
| Added replica | the same, plus `CLICKHOUSE_REPLICA_JOIN_ONLY=true` and `CLICKHOUSE_CA_HOST` (the first replica's private domain) | Joins the databases the first replica registered; never registers one itself. Its certificate is signed by the first replica's CA |
| Keeper | `CLICKHOUSE_MODE=keeper`, `KEEPER_RAFT_HOSTS` (the same hostnames in the same order on every node) | Client port 9181, Raft 9234, `/health` on 8080. A node's Raft id is its position in the list |
| Edge | `CLICKHOUSE_MODE=edge`, `CLICKHOUSE_NODES` (replica hostnames) | 8123, 9000, 8443 and 9440 passed through to the first healthy replica; stats on 8404 |

What turning replication on does to a server that has data, with no query from you:

- Every database of yours becomes a `Replicated` database (path `/clickhouse/databases/<name>` in Keeper), `default`
  included: a table created on one replica exists on all of them.
- Every `MergeTree`-family table becomes its `Replicated` form, in place, at the first start with replication on.
  The rows stay where they are; a new replica fetches them.
- The conversion takes as long as the table has parts: the server moves every part to `detached/` and attaches
  them back one by one (1,000 parts took 20 to 40 seconds on a laptop). `/health` answers 503 until the last one is
  back. A server stopped in the middle does not resume by itself and would come back with part of the rows; the
  wrapper keeps a record on the volume (`railway-conversions-pending`) and, at the next start, attaches what was
  left, with `/health` at 503 until every row is back.
- Tables of other engines (`Log`, `Join`, ...) cannot replicate: each replica has the table, only the first one
  has the rows.
- `CREATE TABLE ... ENGINE = MergeTree` in a replicated database is refused for `CLICKHOUSE_USER`, because the table
  would hold different rows on each replica. Use `ReplicatedMergeTree`, with no arguments.
- A database created later with plain `CREATE DATABASE` is not replicated: it lives on the replica it was created
  on. Create it as `ENGINE = Replicated('/clickhouse/databases/<name>', '{shard}', '{replica}')` and the other
  replicas pick it up within seconds.

Turning replication off (removing `CLICKHOUSE_REPLICATION_ENABLED`, which is what reverting the cluster to a
standalone service does) is the same thing backwards, at the next start:

- Every `Replicated` database is declared `Atomic` again and every `Replicated*MergeTree` table gets its plain
  engine back. Only the metadata files change; the rows stay where they are.
- The server keeps what it held. Replication is asynchronous: rows written through another replica moments before
  are not here if they had not arrived. Stop writing, and wait for `/health` to answer 200, before you turn it off.
- To turn replication on again the Keeper nodes must be new ones. With the old Keeper data the server refuses to
  start ("Found existing ZooKeeper path ... Table will not be converted"), and nothing is lost.

### One CA for the cluster

The first replica keeps the CA on its volume, the one it had as a standalone service, and signs for the others. A
client that trusts that one `ca.crt` verifies TLS on every replica, and through the edge whichever replica it is on.

- The first replica (replication on, no `CLICKHOUSE_REPLICA_JOIN_ONLY`) answers `POST /tls/sign` on the health
  port. The body is `{"csr": "<PEM>", "hostnames": [...]}`, the answer the signed certificate and the CA
  certificate. Only the public key of the request is used: the names come from `hostnames`, which must be
  hostnames, and the certificate is a server certificate, never a CA. The CA key never leaves the volume. A
  standalone server and the other replicas answer 404.
- The request carries `Authorization: Bearer <token>`, where the token is the SHA-256 of
  `railway-clickhouse-ca:` followed by `CLICKHOUSE_INTERSERVER_PASSWORD`. Without it the answer is 401. No new
  secret: whoever holds the interserver secret can already fetch every part of every table from a replica, so a
  certificate for the cluster gives them nothing more, and the secret itself is never sent to the health port.
- A replica with `CLICKHOUSE_CA_HOST` creates its own key, asks that host at start, checks that the answer is for
  its key and verifies against the CA that came with it, and stores `server.crt`, `server.key` and
  `cluster-ca.crt` on its volume. It asks again only when the certificate is due (30 days before expiry, or other
  hostnames).
- It never waits for the first replica. When that one does not answer (it is down, or all of them are starting at
  once) the replica starts with what its volume has: the certificate the cluster signed earlier, or, on a first
  start, one from a CA of its own, as before. It then keeps asking in the background, and the server picks the new
  files up by itself within seconds, with no restart (seen on 26.8).
- Not covered: a replica notices that the first replica's CA was replaced (its volume was lost) only when its own
  certificate is next due. Wipe `railway-tls/` on the replica and restart it to ask sooner.

A replica reports unhealthy while it is joining or more than `CLICKHOUSE_MAX_REPLICA_DELAY` seconds (default 60)
behind, so the edge does not send it clients. The edge keeps every client on one replica and moves to the next
when that one fails: replication is asynchronous, and a client spread across replicas could miss its own write.

## Backup to a bucket

| Variable | Default | |
|---|---|---|
| `CLICKHOUSE_BACKUP_BUCKET`, `_KEY`, `_SECRET`, `_ENDPOINT` | none | The bucket. With `CLICKHOUSE_BACKUP_BUCKET` set, backups are on |
| `CLICKHOUSE_BACKUP_PATH` | `/clickhouse` | Folder in the bucket |
| `CLICKHOUSE_BACKUP_FULL_EVERY` | `24h` | Time between full backups (`s`, `m`, `h`, `d`) |
| `CLICKHOUSE_BACKUP_INCREMENTAL_EVERY` | `1h` | Time between incrementals; `off` takes full backups only |
| `CLICKHOUSE_BACKUP_RETENTION` | `7d` | How far back a restore can go; `off` keeps every backup |
| `CLICKHOUSE_RESTORE_FROM_BUCKET`, `_KEY`, `_SECRET`, `_ENDPOINT`, `_PATH` | none | The bucket to restore from |
| `CLICKHOUSE_RESTORE_BACKUP` | one of the two with the above | The backup to restore, `<folder>/<backup>` as the source logged it |
| `CLICKHOUSE_RECOVERY_TARGET_TIME` | one of the two with the above | A moment in UTC (`2026-12-08T01:30:00Z`): the newest complete backup that started at or before it is restored |

A full backup and its incrementals share a folder named after the time of the full
(`20261207T233000Z/full`, `20261207T233000Z/incr-20261208T003000Z`). Each incremental holds what changed since the
full of its folder, so a restore reads two backups at most. The backup has every database, view, dictionary, user,
role, grant and SQL function; the tables of the server itself (`system`, its logs) are left out. Every backup logs
`backup: started` and `backup: finished` (or `backup: failed`) with its name. A bucket or folder the service was
not backing up to before starts with a full backup.

The complete backups are listed, oldest first, in `backups.json` next to them:
`{"backups":[{"name":"20261207T233000Z/full","takenAt":"2026-12-07T23:30:00Z"}]}`. It is written when the service
starts and after every backup, and it is what the dashboard reads to show the moments a restore can reach, with
the source running or not. A list that could not be written logs `backup: not listed` and is written after the
next backup.

After a backup, the folders older than the newest full backup that is at least `CLICKHOUSE_BACKUP_RETENTION` old
are removed. That full backup is what a restore to the far end of the retention reads, so it stays with its
incrementals: the bucket holds a little more than the retention, never less, and the newest full backup is never
removed. With the defaults that is seven or eight full backups, each the size of the data, plus their
incrementals. A folder leaves `backups.json` first, then loses the manifest of its full backup, then its files,
and the log says `backup: expired`; a removal cut short logs `backup: not expired` and is finished after the next
backup. Nothing else in the bucket is touched.

In a cluster every replica holds all the data, so one backs up for all: the first replica, and only while it is
not behind the others. The other replicas can carry the same variables; they log that they take no backup. A
service that was backing up and becomes the first replica of a cluster goes on in the same folder.

A restore is for a new standalone service with an empty volume: set the `CLICKHOUSE_RESTORE_FROM_*` variables and
either the name of the backup or a moment. A moment restores to the last backup before it, so to the hour with the
default schedule, not to the second. A restore that cannot be done (a moment before the first backup, a backup
that does not exist, a bucket that does not answer) logs `restore: failed` with the reason and the container stops
with an error: a service asked to restore never starts empty. The
variables mirror the backup ones (`CLICKHOUSE_BACKUP_X` on the source is `CLICKHOUSE_RESTORE_FROM_X` on the new
service), which is the shape the platform's point-in-time restore stages. It runs before the service starts for good and logs `restore: finished` or
`restore: failed`; a marker on the volume keeps a restart from running it again. The backup of a cluster restores
the same way: the tables come back with their plain engines (`ReplicatedMergeTree` as `MergeTree`) in plain
databases, and the service can be made a cluster afterwards like any other. For that, the restore runs in a server
of its own with a Keeper inside it; when it ends both are stopped and the service starts for good, so connections
made during the restore are closed once. `/health` answers 200 during the restore, so a long one does not fail the
deployment. An interrupted restore is not resumed.

The bucket credentials go to a configuration file only the server reads, never into a query. A bucket the server
cannot reach does not stop the database: the backup fails and is tried again. A restore that cannot be configured
does stop it.

Not covered: a restore into a service with replication on (it logs that none is run; restore into a standalone
service, then add the replicas); a backup while the first replica is down, since no other replica takes over;
what exists on another replica only, such as a user created there (users are not replicated); deleting old backups
from the bucket.

## Build and test

```bash
docker build -f clickhouse-wrapper/Dockerfile -t clickhouse-ha:local .
```

```bash
test/e2e.sh
```

```bash
test/e2e-ha.sh
```

```bash
test/e2e-backup.sh
```

`CLICKHOUSE_VERSION` (build argument, default `26.8`) picks the upstream tag. The e2e builds the image and runs
every scenario against real containers; it removes what it creates. `e2e-ha.sh` does the same for a cluster: Keeper,
a standalone server with data turned into a replica, more replicas, the edge, and a node of each kind dying.
`e2e-backup.sh` backs a server up to a MinIO bucket and restores other servers from it, then does the same with
that server as the first replica of a cluster.

## Not done yet

- Keeper is only half closed. With `CLICKHOUSE_KEEPER_PASSWORD` the replicas authenticate and everything they
  create is theirs alone: a session without the secret can neither read nor change it. Still open to anything on
  the private network of the environment: the list of names at the root of Keeper and creating nodes there, the
  `mntr` and `ruok` commands, and the Raft port 9234. A cluster created before the secret existed keeps its old
  nodes open.
- A replica follows a replaced cluster CA only when its certificate is next due (see "One CA for the cluster").
- Changing the number of Keeper nodes.
- Recovery when every Keeper volume is lost.
- Deleting old backups from the bucket, and a replica that takes over the backups when the first one is down.
- Live password rotation (`POST /credentials/rotate`).
- Retention for the `system.*_log` tables. Upstream keeps most of them forever; their growth on a small volume has
  not been measured yet.
- Cache sizes. Upstream sizes its caches from the container's memory limit.
