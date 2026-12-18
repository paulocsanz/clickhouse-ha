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
| Listen addresses | `::` and `0.0.0.0`; where `::` already takes IPv4, a warning per port on every start | One address when one covers every interface; `0.0.0.0` alone where only loopback has IPv6 |
| `clickhouse-client` in the container | Does not trust the server certificate | Trusts the CA on the volume, so a TLS connection to the service's own domain verifies |
| Health | none | `GET :8080/health` and `GET :8080/role` |
| Server stops on its own | Container exits with the server's code, 0 included | Container always exits with a failure |
| Users made with SQL | Off: `CREATE USER`, `CREATE ROLE` and `GRANT` are refused unless `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1` | On. `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=0` turns it off |

Everything else is upstream's entrypoint, unchanged: `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`,
`CLICKHOUSE_PASSWORD_FILE`, `CLICKHOUSE_DB`, init scripts in `/docker-entrypoint-initdb.d`. The password is applied from the variable on every boot, so changing it takes a
redeploy.

Running another program (`docker run <image> clickhouse-client ...`, `bash`) bypasses the wrapper.

## Variables

| Variable | Default | |
|---|---|---|
| `CLICKHOUSE_PASSWORD` | required | Or `CLICKHOUSE_PASSWORD_FILE`, or `CLICKHOUSE_SKIP_USER_SETUP=1` when users come from your own `users.d` files |
| `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT` | `1` | Whether `CLICKHOUSE_USER` may make users and roles and grant to them with SQL. Upstream's default is `0` |
| `CLICKHOUSE_LOG_LEVEL` | `information` | Any ClickHouse logger level; an unknown value falls back to the default |
| `CLICKHOUSE_LOG_RETENTION_DAYS` | `7` | Days the `system.*_log` tables keep their rows; `0` leaves upstream's retention. See "System log retention" |
| `CLICKHOUSE_TLS_ENABLED` | `true` | `false` opens no TLS listener and issues no certificate |
| `SSL_CERT_DAYS` | `820` | Validity of the server certificate |
| `CLICKHOUSE_SHUTDOWN_TIMEOUT` | `60` | Seconds the server gets after SIGTERM before it is killed |
| `HEALTH_PORT` | `8080` | |
| `CLICKHOUSE_TLS_EXTRA_HOSTNAMES` | none | More names for the certificate, comma-separated (the edge's) |
| `CLICKHOUSE_EXTRA_CONFIG_XML` | none | Your own server settings, a whole `<clickhouse>...</clickhouse>` document, written to `config.d/extra.xml` |
| `CLICKHOUSE_EXTRA_USERS_XML` | none | The same for users, profiles and quotas, written to `users.d/extra.xml` |

The two `EXTRA` variables are the ones the community ClickHouse template applies with a start command; a service
moved from it to this image keeps its settings with the start command gone. Both files merge before the wrapper's
own, so what the wrapper sets (logger, listeners, TLS, replication) wins where the two disagree.

## System log retention

ClickHouse records its own activity in tables (`system.query_log`, `metric_log`, `text_log`, `trace_log` and about
twenty more). Upstream gives a retention to a few of them and keeps the others for the life of the volume, so they
grow on a server nobody queries. This image gives every one of them a TTL of `CLICKHOUSE_LOG_RETENTION_DAYS` days,
7 unless set. No table is switched off: only how long its rows stay changes.

- A table upstream already keeps for fewer days keeps upstream's number (`asynchronous_insert_log`, 3 days). Up to
  26.9 upstream's file says so; from 26.10 the server has it built in, and the image carries the same numbers.
- `opentelemetry_span_log` gets none: upstream defines it by its engine and it has no `event_date`. It is written
  only when queries carry a trace context.
- `0` writes nothing and the tables are upstream's. A value that is not a whole number of days stops the boot.
- Your own XML wins. A log table `CLICKHOUSE_EXTRA_CONFIG_XML` names is left to you entirely: its TTL, its engine
  (with `replace="replace"`, as upstream's `partition_by` cannot stay next to an `<engine>`), or its removal
  (`<trace_log remove="remove"/>`). The XML the community ClickHouse template ships in this variable works here
  unchanged and gives the same tables: see "Fewer tables" below.
- Changing the number starts new tables. The server renames a log table that no longer matches its configuration to
  `<name>_0`, `_1`, ... and creates a new one. The renamed table keeps the retention it was created with and
  empties on its own.
- A volume first started on an image from before this retention has such `_0` tables with no TTL: they keep their
  rows until dropped. List them with
  `SELECT name FROM system.tables WHERE database = 'system' AND match(name, '_log_\\d+$')` and `DROP TABLE` what you
  do not need.

Measured on 26.8 over 20 minutes of a light steady load (100 rows inserted and one aggregate query every 1.3 s),
each table merged to one part before reading its size: the log tables took 7.4 MB, about 530 MB a day. Upstream
keeps that for good; here it stops growing after 7 days. The day figure is an upper bound: a part of 20 minutes
compresses worse than a part of a day (`metric_log` took 0.9 MB of the 7.4 MB; a day of it built by repeating those
rows took 9 MB, not 65).

### Fewer tables

Five tables were 85% of that: `text_log` (43%), `metric_log` (13%), `processors_profile_log` and `trace_log` (12%
each) and `asynchronous_metric_log` (5%). The image writes them all, as upstream does, because each has a reader: the
server's `/dashboard` reads the two metric tables, the profiler writes `trace_log` and `processors_profile_log`.
On a small volume, switch off the ones you do not read:

```xml
<clickhouse>
  <text_log remove="remove"/>
  <trace_log remove="remove"/>
  <processors_profile_log remove="remove"/>
  <metric_log remove="remove"/>
  <asynchronous_metric_log remove="remove"/>
</clickhouse>
```

in `CLICKHOUSE_EXTRA_CONFIG_XML`. With those five off the same load wrote 1.1 MB in 20 minutes (from the per-table
sizes above, not a run of its own). The XML the community ClickHouse template ships in the same variable (eleven
tables removed, a TTL on `query_log`, `part_log` and `error_log`) was run unchanged on this image and on upstream
with that template's start command: the same eleven log tables exist on both, with the same TTL on its three.

### In the templates

Both templates (`template/clickhouse.json`, and the cluster's first replica in `template/clickhouse-ha.json`)
declare the two variables, so they show in the deploy dialog with their defaults and can be changed there:

- `CLICKHOUSE_LOG_RETENTION_DAYS`, `7`.
- `CLICKHOUSE_EXTRA_CONFIG_XML`, the community ClickHouse template's XML word for word: eleven high-volume tables
  removed (`trace_log`, `text_log`, `metric_log`, `asynchronous_metric_log`, `processors_profile_log`,
  `query_metric_log`, `query_thread_log`, `query_views_log`, `asynchronous_insert_log`, `opentelemetry_span_log`,
  `background_schedule_pool_log`) and `query_log`, `part_log` and `error_log` kept for
  `${{CLICKHOUSE_LOG_RETENTION_DAYS}}` days. The tables the XML does not name get the same number from the image.

The other replicas reference the first replica's two variables. Empty the XML and the server writes every table
again, each kept for the number of days. Run from the template files on 26.8: with 7 and with 14 the eleven tables
are absent and every other log table carries that number.

With this XML the number goes into the TTL of the three tables it names as written, so `0` there is a TTL of zero
days and those three keep no rows at all (seen: `query_log` stayed empty). To keep their rows for good, remove the
three `<ttl>` lines as well as setting `0`. On an image from before this retention the variable reaches only those
three tables.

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
  temporary server on loopback; the probe stays 503 until the real one is up. A replica also waits until it has
  every table Keeper lists for its databases (a replica that starts empty gets a database before its tables) and
  is no further behind than `CLICKHOUSE_MAX_REPLICA_DELAY` seconds.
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
  has the rows, and a later write stays on the replica that took it. The log of each replica names them once
  (`these tables have no replicated engine (...)`).
- What a `CREATE TABLE` in a replicated database does, for `CLICKHOUSE_USER` (the settings are in that user's
  profile; another user has the server's defaults):

  | In the statement | Result |
  |---|---|
  | `ENGINE = ReplicatedMergeTree`, with or without a Keeper path and a replica name | Replicated. From 24.9 the table lives under the server's own path whatever path was written; up to 24.8, under the path written |
  | `ON CLUSTER <name>` | From 26.1, dropped whatever the name, `'{cluster}'` and `default` included: the database already runs the statement on every replica. Before 26.1 the server takes only the database's own name (`ON CLUSTER railway` for a table in `railway`) and refuses any other (`ON CLUSTER is not allowed for Replicated database`); it has no setting for that |
  | `ENGINE = MergeTree`, or another engine of that family | On an image with Railway's build of the server (below): created with the `Replicated` engine of the same name, arguments kept, the inner table of a materialized view included. On an image with the official binary: refused (`Only tables with a replicated engine ... are allowed in a Replicated database`), because the table would hold different rows on each replica and the official binary has no setting that turns the engine into its replicated form |
  | `ENGINE = Distributed` | Refused the same way up to 26.10; 26.11 takes it. From 26.3 the database's cluster is declared with `internal_replication`, so an `INSERT` through a `Distributed` table over it (`Distributed(railway, railway, <table>)` for a table in `railway`) writes each row once on every replica. There is one shard: reading and writing the table itself does the same |

- The macro `cluster` is declared from 24.9, for paths like `/clickhouse/tables/{cluster}/{shard}/{table}`:
  `all_replicas` up to 25.11, the name of `CLICKHOUSE_DB` from 25.12 (not declared there without that variable).
  Its value changes with the release, so it is not declared up to 24.8, where a path is stored as written.
- A database created later, and `DROP DATABASE`:

  | | Railway's build of the server (below) | The official server |
  |---|---|---|
  | `CREATE DATABASE <name>` | `Replicated`, on every replica when the statement returns | On the replica that got the statement; from 25.8 the wrapper then converts it where it stands (below the table). Write `ENGINE = Replicated('/clickhouse/databases/<name>', '{shard}', '{replica}')` and the other replicas pick it up within a minute; add `ON CLUSTER <CLICKHOUSE_DB>` and they have it when the statement returns |
  | `DROP DATABASE <name>` | Dropped on every replica when the statement returns | Dropped on that replica only; `ON CLUSTER <CLICKHOUSE_DB>` drops it on every one |

  A database that starts on one replica (the right column): upstream has no setting that makes it replicated. From
  25.8 the wrapper converts it where it stands, on whichever replica it is, with no restart: the database is
  detached, its files are rewritten as at a start, it is attached again and registered, and the other replicas
  create it and fetch its rows.
  - It waits until two looks, 15 seconds apart, find the database unchanged (no table created, no part written, no
    merge running), so that a script still filling it is not interrupted.
  - It takes about five seconds. For a moment of them the database is not there, and until the end its tables are
    read-only. Nothing is dropped.
  - Its tables that have no replicated form (`Log`, `Join`, ...) are named in the log like those of the first
    conversion: their rows stay on that replica.
  - A database with more than 100 parts is not converted while the server runs. On the first replica the next
    start converts it; on another replica it stays local, and the log says so.
  - `default` and the `CLICKHOUSE_DB` database are every replica's from the start and are not touched this way.
  - Before 25.8: a database with no table, made on the first replica, is dropped and created replicated within 15
    seconds; one with tables is converted at the first replica's next start; one made on another replica stays
    there. `ENGINE = Replicated('/clickhouse/databases/<name>', '{shard}', '{replica}')` in the statement makes it
    replicated at once on any release.
- `CREATE`, `ALTER` and `DROP` do not wait for a replica that is down. Upstream answers such a query once every
  replica registered for the database has applied it: with one down, or deleted, that is three minutes and
  `TIMEOUT_EXCEEDED`, for a change that was made all the same. From 24.1 the wrapper sets, in the `default`
  profile, `distributed_ddl_output_mode = null_status_on_timeout_only_active`: the query waits for the replicas
  that are up, lists the other one as `QUEUED`, and that one applies the change when it is back. A replica that
  was killed counts as up until its Keeper session ends, some seconds later. Before 24.1 the server has no such
  mode; there the query waits 30 seconds (`distributed_ddl_task_timeout`) and answers with an empty status for
  the replica that did not report (`null_status_on_timeout`).
  A query sent `ON CLUSTER` (`CREATE DATABASE`, `CREATE USER`) waits for every host of the cluster. From 24.11 the
  same mode leaves out the one that is down. From 24.1 to 24.10 it does not. On those releases the wrapper sets
  the 30 seconds too: such a query answers after 30 seconds with an empty status for the replica that is down,
  and that one runs it when it is back. A query of a replicated database reaches those 30 seconds only when a
  replica that is up has not applied the change by then; it gets the same empty status and no error.
- A dropped database stays dropped, whether one replica dropped its copy or every one did (the table above).
  Keeper lists a database for as long as one replica has it, a stopped one included, and a replica creates what
  Keeper lists and it lacks: that is how it joins. So each replica keeps a record on the volume
  (`railway-databases-held`) of the databases it has, and does not create again one it had; its log says so
  once. One it has no record of,
  because it was made on another replica or lived for seconds, it creates once a replica that is up has held it
  for 40 seconds without a break: a `DROP` on its way through the cluster is over by then, a replica that has
  just stopped or died no longer counts as up (its Keeper session can outlive it by 30 seconds), and a database
  only a stopped replica holds is not created. A stopped replica drops its copy when it is back. A replica that
  starts on an empty volume has no record and creates every database Keeper lists at once.
  `CLICKHOUSE_DB` itself is always created again: a replica is not ready without it.
- A replica that comes back with an empty volume (wiped, or replaced by a new one) joins again by itself, the
  first replica included. Keeper still lists its databases and tables under its name, for the volume it lost, and
  upstream refuses to join over them (`REPLICA_ALREADY_EXISTS`), for good. The name is the service id, so those
  registrations can only be its own: once the container that held them has left Keeper, the wrapper drops them
  and the replica fetches everything from the others (34 seconds for a small database, on 26.8 and 23.3). The log
  says so for each database. A table made with a Keeper path of its own is found from its definition; one whose
  path has a macro the server does not declare is not, and holds the replica back.
- A replica whose service was deleted stays listed in Keeper: nothing there tells a deleted service from a stopped
  one. No query waits for it (above), but one sent to the database's cluster fails on it without
  `skip_unavailable_shards`. To remove it, on any replica, with the deleted service's id:
  `SYSTEM DROP REPLICA '<service id>'`, then `SYSTEM DROP DATABASE REPLICA '1|<service id>'`.

Turning replication off (removing `CLICKHOUSE_REPLICATION_ENABLED`, which is what reverting the cluster to a
standalone service does) is the same thing backwards, at the next start:

- Every `Replicated` database is declared `Atomic` again and every `Replicated*MergeTree` table gets its plain
  engine back. Only the metadata files change; the rows stay where they are.
- The server keeps what it held. Replication is asynchronous: rows written through another replica moments before
  are not here if they had not arrived. Stop writing, and wait for `/health` to answer 200, before you turn it off.
- To turn replication on again the Keeper nodes must be new ones. With the old Keeper data the server refuses to
  start ("Found existing ZooKeeper path ... Table will not be converted"), and nothing is lost.

### Querying every replica

A query runs on the replica that receives it. To run it on all of them, name a cluster. Which one depends on the
release:

| Upstream | Cluster to name | Example |
|---|---|---|
| 25.12 and later | the one named after a replicated database | `clusterAllReplicas('railway', system.query_log)` |
| 25.8 to 25.11 | either | |
| 24.1 to 25.7 | `all_replicas` | `clusterAllReplicas('all_replicas', system.query_log)` |
| 23.x | none: ask each replica | |

```sql
SELECT hostName(), count() FROM clusterAllReplicas('railway', system.query_log) GROUP BY 1
```

- The cluster of a database is every replica registered for it, the ones that are down included: the query fails
  while one is down, unless you add `SETTINGS skip_unavailable_shards = 1`. Before 25.8 it does not answer at all
  beyond the replica asked: the other replica is reached and refuses the query (`Authentication failed`), because
  the secret between the replicas of a database is a setting of each database there, not of the server.
- `all_replicas` is the replicas that are up, by private domain. Each one registers itself in Keeper
  (`/clickhouse/discovery/all_replicas`) for as long as it runs; none is told the list. A replica that dies leaves
  the cluster when its Keeper session ends (17 and 24 seconds in two runs); until then the query fails on it.
- **`all_replicas` is not declared before 24.1.** Its list in Keeper takes the secret between replicas only from
  24.1: before that the cluster lists every replica and the other one refuses the query (`Authentication failed`,
  seen on 23.3, 23.8 and 23.12). On 23.x no cluster reaches every replica in one query: ask each replica.
- **`all_replicas` is not declared from 25.12.** Upstream stopped re-reading its list on a timer there: a replica
  that could not reach Keeper for longer than its session lasts was missing from the list until it restarted, and
  the query answered with fewer rows and no error (seen on 26.8, the replica still missing 5 minutes later; on 25.8
  both replicas were listed again 41 seconds after Keeper returned). A cluster upgraded from 25.11 or older to
  25.12 or newer loses the name: queries and `Distributed` tables that use it must name the database's cluster.
- On the other replicas the query runs as the user who sent it, and that user's password is not sent: the replicas
  show each other a secret derived from `CLICKHOUSE_INTERSERVER_PASSWORD`. Nothing to set, and a cluster that was
  already running has it after its replicas restart on this image.
- `default` is still upstream's own cluster of one local node, as on a standalone server.

The release lines are where upstream changed (read in its source); the cluster suite checks whichever side the
image is on.

### Users and roles

Upstream keeps what `CREATE USER`, `CREATE ROLE` and `GRANT` make in a directory on the volume. With two replicas,
a user made on one could not log in on the other, and the edge sends a client to either. A replica of this image
keeps them in Keeper (`/clickhouse/access`) instead: made on one replica, they exist on all.

- What the standalone service had is moved to Keeper at the first start with replication on (`MOVE ... TO
  replicated`), with its password, grants, roles and profiles. It takes a few seconds after the server answers.
- One shape is not moved: a settings profile that says who it applies to (`CREATE SETTINGS PROFILE ... TO alice`),
  because ClickHouse drops one side of that link whichever goes first. While the directory has one, nothing in it
  moves, the log says which profile, and those users log in on the first replica only. Give the profile from the
  user's side (`ALTER USER alice SETTINGS PROFILE 'p'`, then `ALTER SETTINGS PROFILE p TO NONE`) and they move.
- Each replica keeps a copy of what Keeper holds on its volume (`railway-access/`). Turning replication off puts
  the copy back in the server's own directory before it starts, so the users survive without the Keeper nodes.
  The copy is at most 15 seconds behind.
- The server does not start without its users: a replica waits for a Keeper node that is serving before it starts
  the server, and says so in the log. Before, a replica restarted with Keeper down came up with its tables
  read-only; now it waits. A server that is running stays up when Keeper goes away.
- A user made with SQL has the `default` profile, so the refusal of plain `MergeTree` above does not reach it.
  `CREATE USER ... SETTINGS PROFILE 'railway_replicated'` gives it the same rule.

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

`CLICKHOUSE_VERSION` (build argument, default `26.8`) picks the upstream tag. The e2e builds the image and runs
every scenario against real containers; it removes what it creates. `e2e-ha.sh` does the same for a cluster: Keeper,
a standalone server with data turned into a replica, more replicas, the edge, and a node of each kind dying.

### Railway's build of the server

The official server refuses `ENGINE = MergeTree` in a replicated database, and an application written for one
server writes exactly that. ClickHouse Cloud turns the engine into its replicated form inside the server; the
open-source binary has the setting for it (`cloud_mode_engine`) and no code behind it. An image built with
`--build-arg CLICKHOUSE_ENGINE=railway --build-arg CLICKHOUSE_ENGINE_IMAGE=<image with the binary at /clickhouse>`
carries the same release compiled with two changes. The first, for tables:

- It acts only where the official server refuses the table: `database_replicated_allow_only_replicated_engine = 1`
  (the profile of `CLICKHOUSE_USER`), a `Replicated` database, a `CREATE` that is not an `ATTACH` and not temporary.
- An engine whose name ends in `MergeTree` and has a `Replicated` twin gets that twin; its arguments stay
  (`ReplacingMergeTree(ver)` becomes `ReplicatedReplacingMergeTree(ver)`). `Log`, `Memory`, `Distributed` and
  the rest are untouched.
- `SET cloud_mode_engine = 0` turns it off for a query, from 24.8. 23.3 has no such setting and no switch.
- A database that is not replicated, and a standalone server, behave as the official binary does.

The second, for databases. The official server makes a database on the replica that got the statement and has no
setting for anything else (`default_database_engine` takes `Atomic` or `Ordinary`), so a migration that creates
its own database finds it on one replica and "database does not exist" on the others:

- `CREATE DATABASE <name>` with no engine, or with `ENGINE = Atomic`, makes the database `Replicated` under
  `/clickhouse/databases/<name>`, and runs on every replica (`ON CLUSTER`, added by the server). A name that is
  not letters, digits and `_`, and any other engine, are left to the official behaviour.
- `DROP DATABASE` of a replicated database runs on every replica the same way.
- Both answer as a statement run on a cluster does: a row for each replica, and no wait for one that is down
  (above); that one makes or drops the database when it is back.
- It acts under the same settings as the first change (and `SET cloud_mode_engine = 0` turns it off the same way),
  and only on a server with the macros `railway_databases_cluster` and `railway_databases_path`: the wrapper
  declares them on a replica, with the cluster of `CLICKHOUSE_DB`, and not without that variable. A replica has
  that cluster once it has joined, so the database the entrypoint makes at the first start is made as before.
- The build is not the official one's profile (no ThinLTO, no PGO). The image fails to build unless the
  binary reports the release of the upstream image it replaces and offers everything that image's binary
  offers by name: functions, table engines and table functions, database engines, formats, data types,
  settings, and the optional parts it was built with (`clickhouse-wrapper/engine-features.sh`).

The file `/usr/share/clickhouse-wrapper/engine` holds `railway` in such an image; the cluster suite reads it and
checks the behaviour above instead of the refusal.

The change and the way the binary is built are in `engine/`: `make-patch.py` writes the edit into a checkout of
the release (two functions in `src/Interpreters/InterpreterCreateQuery.cpp` and one in `InterpreterDropQuery.cpp`,
spelled the way that release spells settings), and `build-release.sh` compiles it inside a builder image, for
amd64 or arm64:

```sh
docker volume create ch-engine
docker build --build-arg LLVM_VERSION=19 -t ch-engine-builder:19 engine/builder   # the compiler the release was made with
docker run --rm -v ch-engine:/work -v "$PWD/engine:/patch:ro" -e TAG=v24.12.6.70-stable -e TARGET=x86_64 \
  ch-engine-builder:19 bash -c 'cp /patch/build-release.sh /tmp/b.sh && bash /tmp/b.sh'
# /work/out/v24.12.6.70-stable/x86_64/clickhouse, and engine.patch beside it
```

`engine/releases.txt` lists the minors published with this build and the release each binary was compiled from.
`.github/workflows/build-and-push.yml` builds the image of every minor from it: a listed minor on that exact
release, with the binary of `ghcr.io/railwayapp-templates/clickhouse-ha-engine:<release>` in the amd64 image (the
arm64 image keeps the official server); any other minor on upstream's `<minor>` tag, built again when upstream
releases a patch. A listed minor does not follow upstream's patch releases: the workflow warns when upstream is
past it, and it moves when the binary of the new release is pushed and its line changes.

### Upstream versions

One image per upstream `major.minor`, tagged with it: a conversion to a cluster pins every node to the version the
standalone server ran. Run both suites with `IMAGE` built on a version before publishing its tag.

| Upstream | Standalone suite | Cluster suite |
|---|---|---|
| 26.1 to 26.11 | passes | passes |
| 25.8 to 25.12 | passes | passes |
| 24.2 to 25.7 | passes (every minor run) | passes (every minor run) |
| 23.3 to 24.1 | passes (every minor run) | passes (every minor run) |
| 23.1, 23.2 | not run | not run. The image build fails on these |

The template's conversion gate says the same (`template/build-ha.py`): majors 23 to 26, from 23.3 on. A
conversion never changes the version: every node starts on the image of the `major.minor` the standalone server
ran. A service on 23.1 or 23.2 is refused before a service is created: nothing was run there.

A Railway domain on the database moves to HAProxy at conversion (`edgeHttpPort`), which serves the HTTP interface
on the same port.

What differs before 25.8, and the wrapper handles:

- **No `SYSTEM RESTORE DATABASE REPLICA`.** A server that starts with a `Replicated` database Keeper has never
  seen lays the database's path out there, finds no replica of its own and leaves the database read-only. The
  wrapper registers the database itself, through the server (`INSERT INTO system.zookeeper`): each table's
  definition from the volume, byte for byte, and the replica with the id the server will look for. It then starts
  the server a second time in the same container, and the server takes the database as registered ("Will create
  new replica from log pointer 1"). `/health` answers 503 until that second start is up. Writing to Keeper through
  the server (`allow_zookeeper_write`) is on for that one start only, told by a file on the volume
  (`railway-registration-pending`), so a start stopped halfway is picked up by the next.
- **A replica is tied to the container's hostname**, and this one lasts until 25.9. Before 25.10 the id a server
  registers a replica under carries the name it takes for its own, and a server that finds another name there
  refuses the replica (`REPLICA_ALREADY_EXISTS`) and leaves the database read-only; of those releases only 25.8
  takes the replica as its own. On the platform the hostname is the container id, new at every deploy. The
  wrapper puts `RAILWAY_PRIVATE_DOMAIN` first for the hostname in `/etc/hosts`, so the name the server takes
  (`fqdn()`) is the private domain, on every deploy. Before 25.8, where it cannot, it registers nothing and
  creates no database, and says so in the log.
- **The cluster named after a database does not answer** beyond the replica asked: see "Querying every replica".
- **A `Replicated` database is experimental before 24.4.** The profile the configured user gets with replication
  on (`railway_replicated`) turns `allow_experimental_database_replicated` on there.
- **Keeper wants a directory outside the volume**: before 25 a RocksDB directory it makes at every start, before
  24.8 the processed copy of its configuration. `keeper_server.storage_path` and `path` keep both on the volume.
- **The images before 25 ship OpenSSL 1.1.1 and HAProxy 2.0.** The CA is requested with a configuration of the
  wrapper's own (on top of the system one, 1.1.1 writes the basic constraints twice and nothing verifies against
  that CA), and the edge's health check is written the way 2.0 reads it. Neither changes on a newer image.
- `clickhouse-keeper-client` has no `--identity` before 25, so it cannot read what the replicas created in Keeper
  with `CLICKHOUSE_KEEPER_PASSWORD` set. Read it through a replica (`system.zookeeper`).

What differs before 24.2:

- **No `convert_to_replicated` flag**, which from 24.2 makes the server turn a MergeTree table into its replicated
  form when it starts. The wrapper rewrites the table's definition on the volume itself, before the server starts:
  `ENGINE = MergeTree(...)` becomes `ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}',
  '{replica}', ...)`, the path and the replica name the flag gives. The server loads the table read-only and the
  wrapper registers it in Keeper (`SYSTEM RESTORE REPLICA`): the step that, on a newer release, finishes a
  conversion that was stopped halfway. A definition whose engine line it cannot read is left as it is, with a
  warning.
- **No cluster reaches every replica on 23.x**: see "Querying every replica".
- **No `MOVE ... TO replicated` before 23.8.** The users and roles the standalone server had are written to Keeper
  by the wrapper, the way the server lays them out there (the text of each one's file under its id, the id under
  its name), at the start that registers the databases; they leave the directory on the volume before the start
  that follows. Ids are kept, so grants and roles hold, and no shape is left out. One whose name or id Keeper
  already has for another stays on the first replica, with a warning.
- **The server does not watch its certificate before 23.8**: it reads it again only with its configuration. When
  a replica gets its certificate from the first one under a running server, the wrapper gives its drop-in a new
  modification time, and the server reads both again. No restart.
- 23.3 and 23.4 ship no `clickhouse-keeper-client`.
- Upstream's, not handled: the entrypoint of 23.3.22, 23.12.6 and 24.1.8 makes no `CLICKHOUSE_DB` on a fresh volume
  (23.8.16 does; a conversion has its databases already). The client of 23.3 takes `CLICKHOUSE_PASSWORD` of its
  environment over `--password`: inside the container, another user's login needs that variable unset.

What differs before 26, and the wrapper handles: a server that starts with a `Replicated` database Keeper has
never seen creates the database's path there itself, empty (so "in Keeper" means "has a replica registered");
`system.database_replicas` came with 25.9 (`/role` reads the same two pointers from Keeper without it); a conversion
leaves the parts a merge or a mutation had replaced in `detached/` under their own names, where 26 renames them
`ignored_` (neither is waited for, attached, or reported).

## Not done yet

- Keeper is only half closed. With `CLICKHOUSE_KEEPER_PASSWORD` the replicas authenticate and everything they
  create is theirs alone: a session without the secret can neither read nor change it. Still open to anything on
  the private network of the environment: the list of names at the root of Keeper and creating nodes there, the
  `mntr` and `ruok` commands, and the Raft port 9234. A cluster created before the secret existed keeps its old
  nodes open.
- A replica follows a replaced cluster CA only when its certificate is next due (see "One CA for the cluster").
- One cluster name for "every replica" on every release: `all_replicas` exists from 24.1 to 25.11 only, and 23.x
  has none (see "Querying every replica").
- Changing the number of Keeper nodes.
- Recovery when every Keeper volume is lost.
- Live password rotation (`POST /credentials/rotate`).
- Cache sizes. Upstream sizes its caches from the container's memory limit.
