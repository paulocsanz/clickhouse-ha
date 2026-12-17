#!/usr/bin/env bash
# End-to-end test of the ClickHouse wrapper image as a cluster: three Keeper
# nodes, replicas and the HAProxy edge, on one Docker network.
#
#   test/e2e-ha.sh                 build the image, then run every scenario
#   IMAGE=<tag> test/e2e-ha.sh     run against an image that is already built
#   ADMIN_USER=railway             the user the servers are made with (CLICKHOUSE_USER); default without it
#
# Every container, volume and network carries the label and name prefix below
# and is removed on exit. Nothing else on the Docker host is touched.
set -uo pipefail

cd "$(dirname "$0")/.."

PREFIX="chw-ha-$$"
LABEL="clickhouse-wrapper-e2e=$$"
PASSWORD="e2e-password"
ADMIN="${ADMIN_USER:-default}"
FAILURES=0

if [ -z "${IMAGE:-}" ]; then
	IMAGE="clickhouse-wrapper-e2e:local"
	docker build -q --label "$LABEL" \
		--build-arg "CLICKHOUSE_VERSION=${CLICKHOUSE_VERSION:-26.8}" \
		-f clickhouse-wrapper/Dockerfile -t "$IMAGE" . >/dev/null || exit 1
fi

cleanup() {
	docker ps -aq --filter "label=$LABEL" | xargs -r docker rm -f >/dev/null 2>&1 || true
	docker volume ls -q --filter "label=$LABEL" | xargs -r docker volume rm >/dev/null 2>&1 || true
	docker network ls -q --filter "label=$LABEL" | xargs -r docker network rm >/dev/null 2>&1 || true
}
trap cleanup EXIT

pass() { echo "  ok    $1"; }
fail() {
	echo "  FAIL  $1"
	FAILURES=$((FAILURES + 1))
}
check() { # check <description> <command...>
	local description=$1
	shift
	if "$@" >/dev/null 2>&1; then pass "$description"; else fail "$description"; fi
}
is() { # is <description> <actual> <expected>
	if [ "$2" = "$3" ]; then pass "$1"; else fail "$1 (got '$2', want '$3')"; fi
}

NETWORK="$PREFIX"
docker network create --label "$LABEL" "$NETWORK" >/dev/null

# Names double as hostnames on the network, the way a private domain does.
K1="$PREFIX-k1" K2="$PREFIX-k2" K3="$PREFIX-k3"
S1="$PREFIX-s1" S2="$PREFIX-s2" S3="$PREFIX-s3"
EDGE="$PREFIX-edge"
KEEPERS="$K1,$K2,$K3"
KEEPER_HOSTS="$K1:9181,$K2:9181,$K3:9181"

# The container's own hostname is another matter: on the platform it is the
# container id, which no other container resolves. Here Docker serves the short
# hostname to the network but not the domain, so the name the server takes for
# its own (`fqdn()`) is one the others cannot resolve either.
run() { # run <name> [docker run args...]: a container on the network with its own volume
	local name=$1
	shift
	docker volume create --label "$LABEL" "$name" >/dev/null
	docker run -d --label "$LABEL" --name "$name" --hostname "${CONTAINER_HOSTNAME:-c-${name##*-}}" --domainname "$PREFIX.invalid" --network "$NETWORK" \
		--ulimit nofile=262144:262144 -v "$name:/var/lib/clickhouse" \
		-e "RAILWAY_PRIVATE_DOMAIN=$name" ${ADMIN_USER:+-e "CLICKHOUSE_USER=$ADMIN_USER"} "$@" "$IMAGE" >/dev/null
}

keeper() { # keeper <name>
	run "$1" -e CLICKHOUSE_MODE=keeper -e "KEEPER_RAFT_HOSTS=$KEEPERS"
}

member() { # member <name>: a replica other than the first, the way the template declares one
	replica "$1" -e CLICKHOUSE_REPLICA_JOIN_ONLY=true -e "CLICKHOUSE_CA_HOST=$S1"
}

replica() { # replica <name> [docker run args...]: a server with replication on
	local name=$1
	shift
	run "$name" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_DB=app \
		-e CLICKHOUSE_REPLICATION_ENABLED=true -e "CLICKHOUSE_KEEPER_HOSTS=$KEEPER_HOSTS" \
		-e CLICKHOUSE_INTERSERVER_PASSWORD=e2e-interserver \
		-e CLICKHOUSE_KEEPER_PASSWORD=e2e-keeper \
		-e "RAILWAY_SERVICE_ID=id-$name" -e "CLICKHOUSE_TLS_EXTRA_HOSTNAMES=$EDGE" "$@"
}

# The upstream entrypoint of a few releases (23.3.22, 23.12.6, 24.1.8) takes a
# fresh volume for one that holds a database and creates no CLICKHOUSE_DB: its
# own inverted check, there without the wrapper too. The suite then makes the
# database itself, as an owner of such a server had to.
upstream_skips_init() { # upstream_skips_init <container>: at its first start on a fresh volume
	# grep -c reads the whole log: with pipefail, grep -q would end the pipe early and fail it.
	[ "$(docker logs "$1" 2>&1 | grep -c 'appears to contain a database; Skipping initialization')" != 0 ]
}

http_status() { # http_status <container> <url>
	docker exec "$1" wget -qO /dev/null -S "$2" 2>&1 | awk '/^  HTTP\//{code=$2} END{print code}'
}

wait_healthy() { # wait_healthy <container> [seconds]
	for _ in $(seq 1 "${2:-120}"); do
		[ "$(http_status "$1" http://127.0.0.1:8080/health)" = "200" ] && return 0
		sleep 1
	done
	echo "        last log lines of $1:"
	docker logs "$1" 2>&1 | tail -5 | cut -c1-240 | sed 's/^/        /'
	return 1
}

# Every client call unsets CLICKHOUSE_USER and CLICKHOUSE_PASSWORD first: the
# client of 23.3 takes both from the container's variables over its own --user
# and --password, so a wrong password, or another user, would log in as the
# configured user.
query() { # query <container> <sql>: on that node itself, not through CLICKHOUSE_HOST
	docker exec "$1" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password "$PASSWORD" --query "$2"
}

# For a wait whose length is the amount of work, not a number of seconds: a
# table comes back part by part, and how long a part takes is the machine's
# business. It ends when /health answers 200 and fails only when what the
# command prints has not changed for that many rounds in a row.
wait_healthy_while() { # wait_healthy_while <container> <rounds without change> <command printing the progress...>
	local container=$1 limit=$2 now last="" idle=0
	shift 2
	while [ "$idle" -lt "$limit" ]; do
		[ "$(http_status "$container" http://127.0.0.1:8080/health)" = "200" ] && return 0
		now=$("$@" 2>/dev/null)
		if [ "$now" != "$last" ]; then
			last=$now
			idle=0
		else
			idle=$((idle + 1))
		fi
		sleep 1
	done
	return 1
}

detached_in() { # detached_in <container> <table data path>: how many entries its detached/ holds
	docker exec "$1" sh -c "ls $2detached 2>/dev/null | wc -l"
}

rows_in() { # rows_in <container> <table>
	query "$1" "SELECT count() FROM $2"
}

eventually() { # eventually <seconds> <command...>: until it prints something truthy
	local seconds=$1
	shift
	for _ in $(seq 1 "$seconds"); do
		"$@" >/dev/null 2>&1 && return 0
		sleep 1
	done
	return 1
}

count_is() { # count_is <container> <table> <expected>
	[ "$(query "$1" "SELECT count() FROM $2" 2>/dev/null)" = "$3" ]
}

table_is_gone() { # table_is_gone <container> <table>
	[ "$(query "$1" "EXISTS TABLE $2" 2>/dev/null)" = "0" ]
}

reads_as() { # reads_as <container> <user> <password>: that user logs in there and reads app.events
	[ "$(docker exec "$1" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user "$2" --password "$3" --query "SELECT count() > 0 FROM app.events" 2>/dev/null)" = 1 ]
}

users_in() { # users_in <container> <storage>: the users that storage holds there
	# Before 23.8 the server names its directory with a space.
	query "$1" "SELECT name FROM system.users WHERE replaceAll(storage, ' ', '_') = '$2' ORDER BY name" | paste -sd, -
}

TLS_DIR=/var/lib/clickhouse/railway-tls

fingerprint() { # fingerprint <container> <file in the TLS directory>
	docker exec "$1" openssl x509 -in "$TLS_DIR/$2" -noout -fingerprint -sha256
}

served_verifies() { # served_verifies <from> <its CA file> <host> <port>: what <host> serves, checked against that CA and its own name
	docker exec "$1" bash -c "openssl s_client -connect $3:$4 -servername $3 -verify_hostname $3 \
		-CAfile $TLS_DIR/$2 -verify_return_error </dev/null 2>&1 | grep -q 'Verify return code: 0 (ok)'"
}

sign_status() { # sign_status <body> [wget args...]: what the first replica answers the second on its signing endpoint
	local body=$1
	shift
	docker exec "$S2" wget -qO /dev/null -S --post-data "$body" "$@" "http://$S1:8080/tls/sign" 2>&1 |
		awk '/^  HTTP\//{code=$2} END{print code}'
}

started_at() { # started_at <container>: when its server started, to tell a restart
	query "$1" "SELECT toUnixTimestamp(now()) - uptime()"
}

engine_of() { # engine_of <container> <database> <table>
	query "$1" "SELECT engine FROM system.tables WHERE database = '$2' AND name = '$3'"
}

replicas_of() { # replicas_of <container> <cluster>: the replicas that answer one query sent to every replica of that cluster
	query "$1" "SELECT getMacro('replica') FROM clusterAllReplicas('$2', system.one) ORDER BY 1" 2>&1 | head -3 | cut -c1-200 | paste -sd, -
}

answer() { # answer <container> <cluster> <replica ids>: exactly those replicas answer, each once
	[ "$(replicas_of "$1" "$2")" = "$3" ]
}

release() { # release <container>: 2508 for 25.8.33.6
	query "$1" "SELECT toUInt32(splitByChar('.', version())[1]) * 100 + toUInt32(splitByChar('.', version())[2])"
}

# Before 25.8 a server refuses its own replica of a database once the
# container's hostname changes, so the wrapper makes the name the server takes
# for its own the one the others reach it at.
names_itself_as_reached() { # names_itself_as_reached <container>
	[ "$(release "$1")" -lt 2508 ]
}

# From 25.10 a replicated database lists its replicas by the name the others
# reach them at, and its cluster answers. On 25.8 and 25.9 it lists them by the
# container's hostname. Before 25.8 the name resolves (above), but the
# database does not read the secret between the replicas from the server's
# configuration, and the other replica refuses the query.
database_cluster_resolves() { # database_cluster_resolves <container>
	[ "$(release "$1")" -ge 2510 ]
}

# From 24.1 to 25.11 the image declares all_replicas. Before, its discovery
# takes no secret and the other replicas refuse the query; from 25.12 the
# server no longer re-reads that list, and the database's own cluster is the
# one to query.
declares_all_replicas() { # declares_all_replicas <container>
	local release
	release=$(release "$1")
	[ "$release" -ge 2401 ] && [ "$release" -le 2511 ]
}

# What the official binary does with a table that would not replicate in a
# replicated database: it refuses it, and has no setting that turns the engine
# into its replicated form. The one place that says so: an image whose server
# does turn it changes this function and nothing else.
explicit_mergetree_is_refused() { # explicit_mergetree_is_refused <container>
	refuses "$1" "CREATE TABLE app.plain (x UInt8) ENGINE = MergeTree ORDER BY x" 'are allowed in a Replicated database' &&
		table_is_gone "$1" app.plain
}

# An image built with Railway's server binary (CLICKHOUSE_ENGINE=railway) says so in a file. That
# server creates the table the official one refuses, with the Replicated engine of the same name.
ENGINE=$(docker run --rm --entrypoint cat "$IMAGE" /usr/share/clickhouse-wrapper/engine 2>/dev/null || true)
replicates_plain_engines() { [ "$ENGINE" = railway ]; }

plain_engine_is_refused_when_off() { # plain_engine_is_refused_when_off <container>: the setting that turns the rewrite off, for one query
	local answer
	answer=$(docker exec "$1" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user "$ADMIN" --password "$PASSWORD" \
		--cloud_mode_engine 0 --query "CREATE TABLE app.plain_off (id UInt64) ENGINE = MergeTree ORDER BY id" 2>&1) && return 1
	grep -q 'are allowed in a Replicated database' <<<"$answer"
}

plain_engine_is_made_replicated() { # plain_engine_is_made_replicated <container> <table> <engine with its arguments> <columns>
	query "$1" "CREATE TABLE IF NOT EXISTS app.$2 ($4) ENGINE = $3 ORDER BY id" >/dev/null 2>&1
	[ "$(engine_of "$1" app "$2")" = "Replicated${3%%(*}" ]
}

database_engine() { # database_engine <container> <database>: its engine there, - where the database is not
	query "$1" "SELECT if(count() = 0, '-', any(engine)) FROM system.databases WHERE name = '$2'" 2>&1 | head -1
}

refuses() { # refuses <container> <sql> <text>: the server answers the statement with an error that carries the text
	local answer
	answer=$(query "$1" "$2" 2>&1) && return 1
	grep -q "$3" <<<"$answer"
}

# From 24.9 the server can take a Keeper path written in a statement and use
# its own instead, and the image sets that. Up to 24.8 the path written is the
# table's path. The macro `cluster` is declared from 24.9 for the same reason:
# its value changes at 25.12 and must not reach a stored path.
# From 25.8 the server registers a database in Keeper by a statement, so the
# wrapper can make one created after the cluster a replicated one while the
# server runs. Before, only a start does.
converts_in_place() { # converts_in_place <container>
	[ "$(release "$1")" -ge 2508 ]
}

# logs_name_local_table <table> <replica>...: each one said the table cannot replicate.
logs_name_local_table() {
	local table=$1 s
	shift
	for s in "$@"; do
		grep -q "these tables have no replicated engine (.*$table" <<<"$(docker logs "$s" 2>&1)" || return 1
	done
}

database_is() { # database_is <container> <database> <engine>
	[ "$(query "$1" "SELECT engine FROM system.databases WHERE name = '$2'")" = "$3" ]
}

replaces_written_paths() { # replaces_written_paths <container>
	[ "$(release "$1")" -ge 2409 ]
}

# From 26.1 the server has a setting that drops ON CLUSTER on a table of a
# replicated database, and the image sets it. Before, the server takes only
# the database's own name there.
drops_on_cluster() { # drops_on_cluster <container>
	[ "$(release "$1")" -ge 2601 ]
}

# Up to 26.10 the restriction on a replicated database also refuses a table
# that keeps no rows of its own (Distributed). 26.11 takes it.
refuses_tables_without_rows_of_their_own() { # refuses_tables_without_rows_of_their_own <container>
	[ "$(release "$1")" -lt 2611 ]
}

# From 26.3 a replicated database can declare its cluster as replicating by
# itself, and the image does: a Distributed table over it sends each row to
# one replica. An older server does not know the setting.
replicates_by_itself() { # replicates_by_itself <container>
	[ "$(release "$1")" -ge 2603 ]
}

keeper_path_of() { # keeper_path_of <container> <table in app>
	query "$1" "SELECT zookeeper_path FROM system.replicas WHERE database = 'app' AND table = '$2'"
}

has_column() { # has_column <container> <table in app> <column>
	[ "$(query "$1" "SELECT count() FROM system.columns WHERE database = 'app' AND table = '$2' AND name = '$3'")" = 1 ]
}

# written_on_one_read_on_the_other <description> <table in app>: 50 rows written on the first replica are read on the second
written_on_one_read_on_the_other() {
	query "$S1" "INSERT INTO app.$2 SELECT number FROM numbers(50)" >/dev/null 2>&1
	check "$1" eventually 30 count_is "$S2" "app.$2" 50
}

# Before 24.1 no cluster reaches every replica: all_replicas is not declared
# and the database's own cluster has no secret (see above).
one_query_reaches() { # one_query_reaches <description> <seconds> <container> <replica ids>
	[ -n "$EVERY_REPLICA" ] || return 0
	check "$1" eventually "$2" answer "$3" "$EVERY_REPLICA" "$4"
}

echo "== keeper ensemble"
keeper "$K1"
keeper "$K2"
keeper "$K3"
for k in "$K1" "$K2" "$K3"; do check "$k: /health answers 200" wait_healthy "$k" 60; done
is "one node leads" "$(for k in "$K1" "$K2" "$K3"; do docker exec "$k" bash -c 'exec 3<>/dev/tcp/127.0.0.1/9181; printf mntr >&3; cat <&3' | grep -c 'zk_server_state.leader'; done | paste -sd+ - | bc)" "1"
keeper_log=$(docker logs "$K1" 2>&1)
# Before 24 the line that announces the start carries no logger.
grep -Eq '"level":"info",("logger":"Application",)?"message":"Starting ClickHouse Keeper' <<<"$keeper_log" &&
	pass "keeper lines reach the log as level and message" ||
	fail "keeper lines reach the log as level and message"

echo "== a standalone server with data"
run "$S1" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_DB=app
check "/health answers 200" wait_healthy "$S1"
upstream_skips_init "$S1" && query "$S1" "CREATE DATABASE app"
query "$S1" "CREATE TABLE app.events (id UInt64, v String) ENGINE = MergeTree ORDER BY id"
query "$S1" "INSERT INTO app.events SELECT number, 'before' FROM numbers(100000)"
query "$S1" "CREATE TABLE app.latest (id UInt64, v String) ENGINE = ReplacingMergeTree ORDER BY id"
query "$S1" "INSERT INTO app.latest SELECT number, 'a' FROM numbers(10)"
# A mutation and a merge leave the parts they replaced on disk for a few
# minutes: the conversion meets them.
query "$S1" "INSERT INTO app.latest SELECT number + 10, 'b' FROM numbers(10)"
query "$S1" "ALTER TABLE app.latest DELETE WHERE id >= 10 SETTINGS mutations_sync = 2"
query "$S1" "OPTIMIZE TABLE app.latest FINAL"
is "the table has outdated parts" "$(query "$S1" "SELECT countIf(NOT active) > 0 FROM system.parts WHERE database = 'app' AND table = 'latest'")" "1"
query "$S1" "CREATE VIEW app.total AS SELECT count() AS c FROM app.events"
# A materialized view without TO keeps its rows in an inner table of its own.
query "$S1" "CREATE MATERIALIZED VIEW app.by_v ENGINE = SummingMergeTree ORDER BY v AS SELECT v, count() AS c FROM app.events GROUP BY v"
query "$S1" "CREATE TABLE app.local_only (x UInt8) ENGINE = Log"
query "$S1" "INSERT INTO app.local_only VALUES (1)"
query "$S1" "CREATE TABLE default.d (x UInt8) ENGINE = MergeTree ORDER BY x"
query "$S1" "INSERT INTO default.d VALUES (1), (2)"
for statement in "CREATE ROLE reader" "GRANT SELECT ON app.* TO reader" \
	"CREATE USER analyst IDENTIFIED BY 'analyst-pass-1'" "GRANT reader TO analyst"; do
	query "$S1" "$statement"
done
check "a user made with SQL reads through its role" reads_as "$S1" analyst analyst-pass-1
is "tables start unreplicated" "$(engine_of "$S1" app events)" "MergeTree"
STANDALONE_CA=$(fingerprint "$S1" ca.crt)
is "a standalone answers no signing request" "$(docker exec "$S1" wget -qO /dev/null -S --post-data '{}' http://127.0.0.1:8080/tls/sign 2>&1 | awk '/^  HTTP\//{code=$2} END{print code}')" "404"
docker stop -t 60 "$S1" >/dev/null
docker rm "$S1" >/dev/null

echo "== replication turned on for it"
replica "$S1"
check "/health answers 200" wait_healthy "$S1"
is "the database is replicated" "$(query "$S1" "SELECT engine FROM system.databases WHERE name = 'app'")" "Replicated"
is "MergeTree became ReplicatedMergeTree" "$(engine_of "$S1" app events)" "ReplicatedMergeTree"
is "ReplacingMergeTree became its replicated form" "$(engine_of "$S1" app latest)" "ReplicatedReplacingMergeTree"
is "the rows are still there" "$(query "$S1" "SELECT count() FROM app.events")" "100000"
is "the table with outdated parts kept its rows, and only those" "$(query "$S1" "SELECT count(), max(id) FROM app.latest FINAL FORMAT CSV")" "10,9"
conversion_log=$(docker logs "$S1" 2>&1)
grep -q 'may miss their rows' <<<"$conversion_log" &&
	fail "outdated parts left in detached/ raise no alarm" ||
	pass "outdated parts left in detached/ raise no alarm"
is "the default database is replicated too" "$(query "$S1" "SELECT engine FROM system.databases WHERE name = 'default'")" "Replicated"
is "no table is read-only" "$(query "$S1" "SELECT countIf(is_readonly) FROM system.replicas")" "0"
is "the replica is named after the service id" "$(query "$S1" "SELECT DISTINCT replica_name FROM system.replicas")" "id-$S1"
if replicates_plain_engines; then
	check "a table written with a plain MergeTree is created replicated" plain_engine_is_made_replicated "$S1" plain_first MergeTree "id UInt64"
else
	check "a table that would not replicate is refused" explicit_mergetree_is_refused "$S1"
fi
check "the user made while standalone moves to Keeper" eventually 30 \
	bash -c "[ \"\$(docker exec $S1 env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password $PASSWORD --query \"SELECT storage FROM system.users WHERE name = 'analyst'\")\" = replicated ]"
check "and still reads through its role" reads_as "$S1" analyst analyst-pass-1
docker exec "$S1" stat -c '%a %U' /etc/clickhouse-server/config.d/railway.xml | grep -q '^640 clickhouse$' &&
	pass "the drop-in with the cluster credentials is not world-readable" ||
	fail "the drop-in with the cluster credentials is not world-readable"

echo "== a second replica joins"
member "$S2"
check "/health answers 200" wait_healthy "$S2"
# Asked once, right away: healthy is what puts the replica behind the edge.
is "healthy, it already has every table of the first" \
	"$(query "$S2" "SELECT count() FROM system.tables WHERE database IN ('app', 'default')")" \
	"$(query "$S1" "SELECT count() FROM system.tables WHERE database IN ('app', 'default')")"
check "it has every row of the MergeTree table" eventually 60 count_is "$S2" app.events 100000
check "and of the ReplacingMergeTree table" eventually 30 count_is "$S2" app.latest 10
check "and of the table in the default database" eventually 30 count_is "$S2" default.d 2
is "the view answers on it" "$(query "$S2" "SELECT c FROM app.total")" "100000"
is "a Log table keeps its rows on the first node only" "$(query "$S2" "SELECT count() FROM app.local_only")" "0"
check "and the log of each replica names it" eventually 30 logs_name_local_table local_only "$S1" "$S2"
check "the user of the first replica logs in on it" reads_as "$S2" analyst analyst-pass-1
query "$S2" "CREATE USER loader IDENTIFIED BY 'loader-pass-1'"
query "$S2" "GRANT reader TO loader"
check "a user made on one replica logs in on the other" eventually 15 reads_as "$S1" loader loader-pass-1
query "$S2" "INSERT INTO app.events SELECT number + 1000000, 'from-s2' FROM numbers(7)"
check "a write on the new replica reaches the first" eventually 30 count_is "$S1" app.events 100007
query "$S2" "CREATE TABLE app.created_on_s2 (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x" >/dev/null
check "a table created on one replica appears on the other" eventually 30 \
	bash -c "[ \"\$(docker exec $S1 env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password $PASSWORD --query \"EXISTS TABLE app.created_on_s2\")\" = 1 ]"
query "$S1" "CREATE DATABASE later ENGINE = Replicated('/clickhouse/databases/later', '{shard}', '{replica}')"
# A replica that is up must have held it for 40 s before another, which never had it, creates it.
check "a database created on one replica appears on the other" eventually 90 \
	bash -c "[ \"\$(docker exec $S2 env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password $PASSWORD --query \"SELECT engine FROM system.databases WHERE name = 'later'\")\" = Replicated ]"

echo "== SQL written for a cluster made by hand"
WRITTEN_PATH='/clickhouse/tables/{shard}/{database}/{table}'
query "$S1" "CREATE TABLE app.written_path (id UInt64) ENGINE = ReplicatedMergeTree('$WRITTEN_PATH', '{replica}') ORDER BY id" >/dev/null
written_on_one_read_on_the_other "a table created with a Keeper path and a replica name replicates" written_path
if replaces_written_paths "$S1"; then
	is "from 24.9 it lives under the server's own path, not the one written" "$(keeper_path_of "$S1" written_path)" \
		"/clickhouse/tables/$(query "$S1" "SELECT uuid FROM system.tables WHERE database = 'app' AND name = 'written_path'")/1"
	if declares_all_replicas "$S1"; then
		is "the macro cluster names all_replicas where it is declared" "$(query "$S1" "SELECT getMacro('cluster')")" "all_replicas"
	else
		is "from 25.12 the macro cluster names the cluster of the configured database" "$(query "$S1" "SELECT getMacro('cluster')")" "app"
	fi
	query "$S1" "CREATE TABLE app.cluster_in_path (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{cluster}/{shard}/{table}', '{replica}') ORDER BY id" >/dev/null
	written_on_one_read_on_the_other "a path with the macro cluster in it is taken" cluster_in_path
	is "and the macro is not in the path the table keeps" \
		"$(docker exec "$S1" grep -c '{cluster}\|all_replicas' /var/lib/clickhouse/metadata/app/cluster_in_path.sql)" "0"
else
	is "up to 24.8 the path written is the table's path" "$(keeper_path_of "$S1" written_path)" "/clickhouse/tables/1/app/written_path"
	is "and the macro cluster, whose value changes at 25.12, is not declared" \
		"$(query "$S1" "SELECT count() FROM system.macros WHERE macro = 'cluster'")" "0"
fi
if drops_on_cluster "$S1"; then
	query "$S1" "CREATE TABLE app.on_cluster_macro ON CLUSTER '{cluster}' (id UInt64) ENGINE = ReplicatedMergeTree('$WRITTEN_PATH', '{replica}') ORDER BY id" >/dev/null
	written_on_one_read_on_the_other "from 26.1 ON CLUSTER '{cluster}' with a written path creates the table on every replica" on_cluster_macro
	query "$S1" "CREATE TABLE app.on_cluster_default ON CLUSTER default (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id" >/dev/null
	written_on_one_read_on_the_other "and so does ON CLUSTER default, the name of upstream's own cluster" on_cluster_default
	query "$S1" "ALTER TABLE app.on_cluster_default ON CLUSTER '{cluster}' ADD COLUMN v String" >/dev/null
	check "an ALTER with ON CLUSTER reaches the other replica" eventually 30 has_column "$S2" on_cluster_default v
else
	refuses "$S1" "CREATE TABLE app.on_cluster_default ON CLUSTER default (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id" 'ON CLUSTER is not allowed for Replicated database' &&
		table_is_gone "$S1" app.on_cluster_default &&
		pass "before 26.1 ON CLUSTER with a name other than the database's is refused" ||
		fail "before 26.1 ON CLUSTER with a name other than the database's is refused"
	query "$S1" "CREATE TABLE app.on_cluster_own ON CLUSTER app (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id" >/dev/null
	written_on_one_read_on_the_other "and with the database's own name it creates the table on every replica" on_cluster_own
fi
# Asked until the server answers with the refusal itself: a replicated
# database asks Keeper first, and a Keeper session lost at that moment is
# another error. A table that was created is never a pass.
if replicates_plain_engines; then
	check "an explicit MergeTree is created as ReplicatedMergeTree" eventually 30 plain_engine_is_made_replicated "$S1" plain_merge MergeTree "id UInt64"
	written_on_one_read_on_the_other "and its rows reach the other replica" plain_merge
	check "an engine with arguments keeps them" eventually 30 \
		plain_engine_is_made_replicated "$S1" plain_replacing "ReplacingMergeTree(id)" "id UInt64"
	written_on_one_read_on_the_other "and replicates too" plain_replacing
	query "$S1" "CREATE MATERIALIZED VIEW app.plain_view ENGINE = SummingMergeTree ORDER BY id AS SELECT id FROM app.plain_merge" >/dev/null 2>&1
	is "the inner table of a materialized view is made replicated too" \
		"$(query "$S1" "SELECT engine FROM system.tables WHERE database = 'app' AND name = concat('.inner_id.', toString((SELECT uuid FROM system.tables WHERE database = 'app' AND name = 'plain_view')))")" "ReplicatedSummingMergeTree"
	if [ "$(query "$S1" "SELECT count() FROM system.settings WHERE name = 'cloud_mode_engine'")" = 1 ]; then
		check "with cloud_mode_engine = 0 the official refusal is back" eventually 30 plain_engine_is_refused_when_off "$S1"
	fi
	# The same server makes a database replicated on every replica, in the statement itself, and
	# drops it on every replica. Each is asked once, right away: the next statement may reach the
	# other replica.
	query "$S2" "CREATE DATABASE made_plain" >/dev/null
	is "a plain CREATE DATABASE is replicated on both replicas when the statement returns" \
		"$(database_engine "$S1" made_plain),$(database_engine "$S2" made_plain)" "Replicated,Replicated"
	is "under the path the wrapper keeps databases at" \
		"$(query "$S1" "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/databases' AND name = 'made_plain'")" "1"
	query "$S1" "CREATE TABLE made_plain.t (id UInt64) ENGINE = MergeTree ORDER BY id" >/dev/null
	query "$S1" "INSERT INTO made_plain.t VALUES (1), (2)"
	check "a table made in it on the other replica has its rows on both" eventually 30 count_is "$S2" made_plain.t 2
	check "a second CREATE DATABASE fails as it always did" refuses "$S1" "CREATE DATABASE made_plain" 'already exists'
	check "and IF NOT EXISTS passes" query "$S2" "CREATE DATABASE IF NOT EXISTS made_plain"
	query "$S1" "CREATE DATABASE made_atomic ENGINE = Atomic" >/dev/null
	is "ENGINE = Atomic is replicated the same way" \
		"$(database_engine "$S1" made_atomic),$(database_engine "$S2" made_atomic)" "Replicated,Replicated"
	query "$S1" "DROP DATABASE made_plain" >/dev/null
	query "$S2" "DROP DATABASE made_atomic SYNC" >/dev/null
	is "DROP DATABASE drops it on both replicas when the statement returns" \
		"$(database_engine "$S1" made_plain),$(database_engine "$S2" made_plain),$(database_engine "$S1" made_atomic),$(database_engine "$S2" made_atomic)" "-,-,-,-"
	is "and Keeper no longer lists it" \
		"$(query "$S1" "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/databases' AND name IN ('made_plain', 'made_atomic')")" "0"
	if [ "$(query "$S1" "SELECT count() FROM system.settings WHERE name = 'cloud_mode_engine'")" = 1 ]; then
		# On the second replica: the first one registers databases, and its wrapper makes an
		# empty database of another engine replicated within a pass, whatever made it.
		docker exec "$S2" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user "$ADMIN" --password "$PASSWORD" \
			--cloud_mode_engine 0 --query "CREATE DATABASE on_one_replica ENGINE = Atomic" >/dev/null 2>&1
		is "with cloud_mode_engine = 0 a database is made as the official server makes it" \
			"$(database_engine "$S2" on_one_replica),$(database_engine "$S1" on_one_replica)" "Atomic,-"
		docker exec "$S2" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user "$ADMIN" --password "$PASSWORD" \
			--cloud_mode_engine 0 --query "DROP DATABASE on_one_replica" >/dev/null 2>&1
	fi
else
	check "an explicit MergeTree is still refused" eventually 30 explicit_mergetree_is_refused "$S1"
fi
if refuses_tables_without_rows_of_their_own "$S1"; then
	check "and so is a Distributed table" eventually 30 \
		refuses "$S1" "CREATE TABLE app.over_replicas AS app.written_path ENGINE = Distributed(app, app, written_path, rand())" 'are allowed in a Replicated database'
else
	query "$S1" "CREATE TABLE app.over_replicas AS app.written_path ENGINE = Distributed(app, app, written_path, rand())" >/dev/null
	is "from 26.11 the official server takes a Distributed table there" "$(engine_of "$S1" app over_replicas)" "Distributed"
	# written_path holds the 50 rows written to it above. A row sent to both
	# replicas would be counted twice on each, so the count is read once
	# nothing is left to send or to fetch, not waited for.
	query "$S1" "INSERT INTO app.over_replicas SELECT number + 1000 FROM numbers(10)" >/dev/null
	query "$S2" "INSERT INTO app.over_replicas SELECT number + 2000 FROM numbers(10)" >/dev/null
	for node in "$S1" "$S2"; do query "$node" "SYSTEM FLUSH DISTRIBUTED app.over_replicas" >/dev/null; done
	check "rows written through it on either replica reach both" eventually 30 \
		bash -c "[ \"\$(docker exec $S1 env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password $PASSWORD --query \"SELECT uniqExact(id) FROM app.written_path\")\" = 70 ] && [ \"\$(docker exec $S2 env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password $PASSWORD --query \"SELECT uniqExact(id) FROM app.written_path\")\" = 70 ]"
	for node in "$S1" "$S2"; do query "$node" "SYSTEM SYNC REPLICA app.written_path" >/dev/null; done
	is "and land once on the first" "$(query "$S1" "SELECT count() FROM app.written_path")" "70"
	is "and once on the other" "$(query "$S2" "SELECT count() FROM app.written_path")" "70"
	query "$S1" "DROP TABLE app.over_replicas SYNC" >/dev/null
fi
if replicates_by_itself "$S1"; then
	is "from 26.3 the cluster of a replicated database replicates by itself" \
		"$(query "$S2" "SELECT groupUniqArray(internal_replication) FROM system.clusters WHERE cluster = 'app'")" "[1]"
fi

echo "== one query on every replica"
is "the container's hostname is not the name the others reach it at" "$(query "$S2" "SELECT hostName()")" "c-s2"
docker exec "$S1" getent hosts "c-s2.$PREFIX.invalid" >/dev/null &&
	fail "and no other replica resolves its full name" || pass "and no other replica resolves its full name"
if names_itself_as_reached "$S2"; then
	is "before 25.8 the server takes the name the others reach it at for its own" "$(query "$S2" "SELECT fqdn()")" "$S2"
else
	is "the server takes the container's full name for its own" "$(query "$S2" "SELECT fqdn()")" "c-s2.$PREFIX.invalid"
fi
if declares_all_replicas "$S1"; then
	EVERY_REPLICA=all_replicas
	check "all_replicas answers one row per replica" eventually 30 answer "$S1" all_replicas "id-$S1,id-$S2"
	check "asked on the other replica too" eventually 30 answer "$S2" all_replicas "id-$S1,id-$S2"
	is "it lists them by the name the others reach them at" \
		"$(query "$S1" "SELECT host_name FROM system.clusters WHERE cluster = 'all_replicas' ORDER BY host_name" | paste -sd, -)" "$S1,$S2"
elif [ "$(release "$S1")" -lt 2401 ]; then
	EVERY_REPLICA=
	is "before 24.1 all_replicas is not declared" \
		"$(query "$S1" "SELECT count() FROM system.clusters WHERE cluster = 'all_replicas'")" "0"
	is "nor is the switch for it set" \
		"$(docker exec "$S1" grep -c allow_experimental_cluster_discovery /etc/clickhouse-server/config.d/railway.xml)" "0"
else
	EVERY_REPLICA=app
	is "from 25.12 all_replicas is not declared" \
		"$(query "$S1" "SELECT count() FROM system.clusters WHERE cluster = 'all_replicas'")" "0"
	is "nor is the switch for it set" \
		"$(docker exec "$S1" grep -c allow_experimental_cluster_discovery /etc/clickhouse-server/config.d/railway.xml)" "0"
fi
[ -n "$EVERY_REPLICA" ] && is "the query runs there as the user who sent it" \
	"$(query "$S1" "SELECT DISTINCT currentUser() FROM clusterAllReplicas('$EVERY_REPLICA', system.one)")" "$ADMIN"
if database_cluster_resolves "$S1"; then
	is "the database's own cluster answers one row per replica" "$(replicas_of "$S1" app)" "id-$S1,id-$S2"
	is "asked on the other replica too" "$(replicas_of "$S2" app)" "id-$S1,id-$S2"
	is "and so does the cluster of a database created later" "$(replicas_of "$S2" later)" "id-$S1,id-$S2"
elif names_itself_as_reached "$S1"; then
	grep -q "Received from $S2:9000.*Authentication failed" <<<"$(query "$S1" "SELECT 1 FROM clusterAllReplicas('app', system.one)" 2>&1)" &&
		pass "before 25.8 the database's own cluster reaches the other replica, which refuses the query" ||
		fail "before 25.8 the database's own cluster reaches the other replica, which refuses the query"
else
	# The row of the node asked, then the other replica by a name nobody
	# resolves. No setting changes the name on 25.8 and 25.9.
	grep -q "c-s2.$PREFIX.invalid.*DNS_ERROR" <<<"$(query "$S1" "SELECT 1 FROM clusterAllReplicas('app', system.one)" 2>&1)" &&
		pass "on 25.8 and 25.9 the database's own cluster names the other replica by its container hostname" ||
		fail "on 25.8 and 25.9 the database's own cluster names the other replica by its container hostname"
fi
query "$S1" "SELECT * FROM system.named_collections FORMAT Vertical" 2>&1 | grep -q "$(printf 'railway-clickhouse-cluster:e2e-interserver' | openssl dgst -sha256 -r | cut -d' ' -f1)" &&
	fail "the secret between the replicas is not shown to the user" ||
	pass "the secret between the replicas is not shown to the user"

echo "== /role names the first replica, and only while it holds everything"
role_status() { http_status "$1" http://127.0.0.1:8080/role; }
role_body() { docker exec "$1" wget -qO- --content-on-error http://127.0.0.1:8080/role 2>/dev/null; }
check "the first replica answers primary" eventually 30 bash -c "[ \"\$(docker exec $S1 wget -qO- http://127.0.0.1:8080/role)\" = '{\"role\":\"primary\"}' ]"
is "the second answers 503" "$(role_status "$S2")" "503"
is "as a replica" "$(role_body "$S2")" '{"role":"replica"}'
query "$S1" "SYSTEM STOP FETCHES app.events"
query "$S2" "INSERT INTO app.events SELECT number + 5000000, 'unfetched' FROM numbers(3)"
check "with a part it has not fetched, the first answers 503" eventually 30 bash -c "[ \"\$(docker exec $S1 wget -qO /dev/null -S http://127.0.0.1:8080/role 2>&1 | awk '/^  HTTP\\//{c=\$2} END{print c}')\" = 503 ]"
grep -q 'table(s) behind the other replicas' <<<"$(role_body "$S1")" &&
	pass "and says it is behind" || fail "and says it is behind"
is "while /health stays 200" "$(http_status "$S1" http://127.0.0.1:8080/health)" "200"
query "$S1" "SYSTEM START FETCHES app.events"
check "once fetched, it answers primary again" eventually 30 bash -c "[ \"\$(docker exec $S1 wget -qO- http://127.0.0.1:8080/role)\" = '{\"role\":\"primary\"}' ]"
query "$S2" "ALTER TABLE app.events DELETE WHERE id >= 5000000 SETTINGS mutations_sync = 2"
check "the rows written meanwhile are gone again on both" eventually 30 count_is "$S1" app.events 100007

echo "== keeper holds the cluster's nodes for the replicas alone"
keeper_client() { # keeper_client <query> [client args...]: from the second replica, against the first Keeper
	local q=$1
	shift
	if [ -n "$KEEPER_CLIENT_IMAGE" ]; then
		docker run --rm --label "$LABEL" --network "$NETWORK" --entrypoint clickhouse-keeper-client \
			"$KEEPER_CLIENT_IMAGE" -h "$K1" -p 9181 "$@" -q "$q" 2>&1
	else
		docker exec "$S2" clickhouse-keeper-client -h "$K1" -p 9181 "$@" -q "$q" 2>&1
	fi
}
# 23.3 and 23.4 ship no clickhouse-keeper-client: there upstream's own of 23.8
# asks, from a container of its own on the same network.
KEEPER_CLIENT_IMAGE=
docker exec "$S2" sh -c 'command -v clickhouse-keeper-client' >/dev/null 2>&1 ||
	KEEPER_CLIENT_IMAGE=clickhouse/clickhouse-server:23.8
grep -q 'Not authenticated' <<<"$(keeper_client "ls '/clickhouse'")" &&
	pass "a session with no identity cannot list them" || fail "a session with no identity cannot list them"
# Quoted, then in bare words: the client of 23.x does not read two quoted
# arguments in a row, and a newer one does not read a bare path.
{ grep -q 'Not authenticated' <<<"$(keeper_client "create '/clickhouse/intruder' 'x'")" ||
	grep -q 'Not authenticated' <<<"$(keeper_client "create /clickhouse/intruder x")"; } &&
	[ "$(query "$S1" "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse' AND name = 'intruder'")" = "0" ] &&
	pass "nor write next to them" || fail "nor write next to them"
# The client of an older release takes no identity.
if [ "$(docker exec "$S2" clickhouse-keeper-client --help 2>&1 | grep -c -- '--identity')" != 0 ]; then
	grep -q 'Not authenticated' <<<"$(keeper_client "ls '/clickhouse'" --identity clickhouse:wrong)" &&
		pass "nor does a wrong secret" || fail "nor does a wrong secret"
	grep -q 'databases' <<<"$(keeper_client "ls '/clickhouse'" --identity clickhouse:e2e-keeper)" &&
		pass "the replicas' identity reads them" || fail "the replicas' identity reads them"
fi
is "a snapshot cannot be asked for without a session" \
	"$(docker exec "$K1" bash -c 'exec 3<>/dev/tcp/127.0.0.1/9181; printf csnp >&3; cat <&3')" ""

echo "== one CA for the cluster: the first replica signs for the others"
CA=$(fingerprint "$S1" ca.crt)
is "the first replica kept the CA it had as a standalone" "$CA" "$STANDALONE_CA"
is "the second holds that CA as the cluster's" "$(fingerprint "$S2" cluster-ca.crt)" "$CA"
check "and never made a CA of its own" docker exec "$S2" bash -c "! test -e $TLS_DIR/ca.key && ! test -e $TLS_DIR/ca.crt"
docker exec "$S2" cat "$TLS_DIR/server.crt" | docker exec -i "$S1" openssl verify -CAfile "$TLS_DIR/ca.crt" 2>&1 | grep -q ': OK$' &&
	pass "its certificate verifies against the first replica's CA" ||
	fail "its certificate verifies against the first replica's CA"
check "what it serves over HTTPS verifies against that CA" served_verifies "$S1" ca.crt "$S2" 8443
check "and on the native TLS port" served_verifies "$S1" ca.crt "$S2" 9440
check "its own client trusts it over TLS" \
	docker exec "$S2" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host "$S2" --port 9440 --secure --user $ADMIN --password "$PASSWORD" --query "SELECT 1"
TOKEN=$(printf 'railway-clickhouse-ca:e2e-interserver' | openssl dgst -sha256 -r | cut -d' ' -f1)
is "a signing request with no secret is refused" "$(sign_status '{}')" "401"
is "and so is one with a wrong secret" "$(sign_status '{}' --header 'Authorization: Bearer wrong')" "401"
is "the secret between the replicas is not the token itself" "$(sign_status '{}' --header 'Authorization: Bearer e2e-interserver')" "401"
is "with the token, what is not a request is refused" "$(sign_status '{"csr":"x","hostnames":["a b"]}' --header "Authorization: Bearer $TOKEN")" "400"
is "a replica other than the first signs nothing" "$(docker exec "$S1" wget -qO /dev/null -S --post-data '{}' --header "Authorization: Bearer $TOKEN" "http://$S2:8080/tls/sign" 2>&1 | awk '/^  HTTP\//{code=$2} END{print code}')" "404"
signed=$(
	docker exec -i -e "TOKEN=$TOKEN" -e "FIRST=$S1" "$S2" bash -s <<'ASK'
cd "$(mktemp -d)" || exit 1
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout key -out csr -subj /CN=probe 2>/dev/null
printf '{"csr":"%s","hostnames":["probe.internal"]}' "$(sed ':a;N;$!ba;s/\n/\\n/g' csr)" >body
wget -qO- --header "Authorization: Bearer $TOKEN" --post-file body "http://$FIRST:8080/tls/sign"
ASK
)
grep -q 'BEGIN CERTIFICATE' <<<"$signed" && ! grep -q 'PRIVATE KEY' <<<"$signed" &&
	pass "with the token it answers a certificate and the CA, and no key" ||
	fail "with the token it answers a certificate and the CA, and no key"
S2_CERT=$(fingerprint "$S2" server.crt)
docker restart -t 60 "$S2" >/dev/null
check "the second replica restarts healthy" wait_healthy "$S2"
is "with the certificate it had" "$(fingerprint "$S2" server.crt)" "$S2_CERT"
check "which still verifies against the first replica's CA" served_verifies "$S1" ca.crt "$S2" 8443

echo "== edge"
run "$EDGE" -e CLICKHOUSE_MODE=edge -e "CLICKHOUSE_NODES=$S1,$S2"
check "the stats page answers" eventually 30 docker exec "$EDGE" wget -qO- http://127.0.0.1:8404/stats
through_edge() { # through_edge <sql>: over HTTP, from the second replica's container, tried once
	docker exec "$S2" wget -T 15 --tries=1 -qO- --header "X-ClickHouse-User: $ADMIN" --header "X-ClickHouse-Key: $PASSWORD" \
		--post-data "$1" "http://$EDGE:8123/"
}
edge_answers() { # edge_answers <sql> <expected>
	[ "$(through_edge "$1" 2>/dev/null)" = "$2" ]
}
check "a query through the edge answers" eventually 30 edge_answers "SELECT count() FROM app.events" 100007
is "the edge sends clients to the first replica" "$(through_edge "SELECT getMacro('replica')")" "id-$S1"
[ -n "$EVERY_REPLICA" ] && is "one query through the edge reaches every replica" "$(through_edge "SELECT count() FROM clusterAllReplicas('$EVERY_REPLICA', system.one)")" "2"
check "the native port works through the edge" \
	docker exec "$S2" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host "$EDGE" --port 9000 --user $ADMIN --password "$PASSWORD" --query "SELECT 1"
check "TLS through the edge matches the certificate" \
	docker exec "$S1" wget -qO- --ca-certificate=/var/lib/clickhouse/railway-tls/ca.crt "https://$EDGE:8443/ping"

echo "== the first replica dies"
docker kill "$S1" >/dev/null
edge_dropped() { # edge_dropped <server>: the edge's HTTP listener no longer sends to it
	[ "$(docker exec "$EDGE" wget -qO- 'http://127.0.0.1:8404/stats;csv' | awk -F, '$1 == "clickhouse_http" && $2 == "'"$1"'" { print $18 }' | grep -c '^UP')" = 0 ]
}
check "the edge takes the dead replica out" eventually 30 edge_dropped node1
check "the edge moves to the other replica" eventually 30 edge_answers "SELECT getMacro('replica')" "id-$S2"
through_edge "INSERT INTO app.events SELECT number + 2000000, 'while-s1-down' FROM numbers(5)" >/dev/null
is "writes go on" "$(query "$S2" "SELECT count() FROM app.events")" "100012"
# A replicated database answers a DDL query once every replica applied it. With
# one down that is three minutes and an error, unless the wrapper says otherwise:
# the replicas that are up from 24.1 (a killed one counts as up until its Keeper
# session ends), half a minute before.
ddl_started=$SECONDS
query "$S2" "CREATE TABLE app.made_while_down (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x" >/dev/null 2>&1 &&
	pass "a table is created with a replica down" ||
	fail "a table is created with a replica down"
ddl_took=$((SECONDS - ddl_started))
[ "$ddl_took" -le 45 ] &&
	pass "and the query does not wait three minutes for the dead replica (${ddl_took}s)" ||
	fail "and the query does not wait three minutes for the dead replica (${ddl_took}s, limit 45s)"
# A query sent ON CLUSTER waits for every host of the cluster. From 24.11 the
# same mode leaves the dead one out; from 24.1 to 24.10 it does not, and on
# 25.8 and 25.9 it finds no host up on the database's own cluster and waits for
# them all. The wrapper bounds the wait there as it does before 24.1.
on_cluster_started=$SECONDS
query "$S2" "CREATE DATABASE made_on_cluster ON CLUSTER app ENGINE = Replicated('/clickhouse/databases/made_on_cluster', '{shard}', '{replica}')" >/dev/null 2>&1 &&
	pass "a query sent ON CLUSTER runs with a replica down" ||
	fail "a query sent ON CLUSTER runs with a replica down"
on_cluster_took=$((SECONDS - on_cluster_started))
[ "$on_cluster_took" -le 45 ] &&
	pass "and it does not wait three minutes for the dead replica either (${on_cluster_took}s)" ||
	fail "and it does not wait three minutes for the dead replica either (${on_cluster_took}s, limit 45s)"
if declares_all_replicas "$S2"; then
	check "all_replicas leaves the dead replica out" eventually 60 answer "$S2" all_replicas "id-$S2"
else
	is "the database's own cluster answers without the dead replica when asked to skip it" \
		"$(query "$S2" "SELECT getMacro('replica') FROM clusterAllReplicas('app', system.one) SETTINGS skip_unavailable_shards = 1")" "id-$S2"
fi
# Each listener of the edge checks the replicas on its own timer: the HTTPS one
# may still hold the dead replica for a few seconds after the HTTP one let go.
check "TLS through the edge verifies against the same CA on the other replica" eventually 30 \
	docker exec "$S2" wget -T 5 --tries=1 -qO- --ca-certificate="$TLS_DIR/cluster-ca.crt" "https://$EDGE:8443/ping"
docker start "$S1" >/dev/null
check "it comes back healthy" wait_healthy "$S1"
check "and catches up" eventually 30 count_is "$S1" app.events 100012
check "and gets the table made while it was down" eventually 30 \
	bash -c "[ \"\$(docker exec $S1 env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password $PASSWORD --query 'EXISTS TABLE app.made_while_down')\" = 1 ]"
query "$S2" "DROP TABLE app.made_while_down SYNC" >/dev/null 2>&1
check "and gets the database made ON CLUSTER while it was down" eventually 30 \
	bash -c "[ \"\$(docker exec $S1 env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password $PASSWORD --query 'EXISTS DATABASE made_on_cluster')\" = 1 ]"
query "$S2" "DROP DATABASE made_on_cluster ON CLUSTER app SYNC" >/dev/null 2>&1
one_query_reaches "one query reaches it again" 30 "$S2" "id-$S1,id-$S2"
is "its CA is the same after the restart" "$(fingerprint "$S1" ca.crt)" "$CA"
is "the second start converted nothing more" "$(docker logs "$S1" 2>&1 | grep -c 'database declared replicated')" "2"

echo "== a keeper node dies"
docker kill "$K3" >/dev/null
query "$S2" "INSERT INTO app.events SELECT number + 3000000, 'two-keepers' FROM numbers(3)"
check "writes replicate with two of three" eventually 30 count_is "$S1" app.events 100015
docker start "$K3" >/dev/null
check "it rejoins" wait_healthy "$K3" 60

echo "== a third replica is added later"
member "$S3"
check "/health answers 200" wait_healthy "$S3"
check "it has every row" eventually 60 count_is "$S3" app.events 100015
is "the three are one cluster" "$(query "$S3" "SELECT count() FROM system.clusters WHERE cluster = 'app'")" "3"
one_query_reaches "one query answers one row for each of the three" 30 "$S1" "id-$S1,id-$S2,id-$S3"
one_query_reaches "asked on the new replica too" 30 "$S3" "id-$S1,id-$S2,id-$S3"
if database_cluster_resolves "$S3"; then
	is "and so does the database's own cluster" "$(replicas_of "$S3" app)" "id-$S1,id-$S2,id-$S3"
fi

echo "== a database made later, and dropped"
# A database that was dropped must stay dropped. The reconciler creates what Keeper lists and a
# replica lacks, and Keeper lists a database for as long as one replica, stopped or a moment
# behind, still has it.
create_later() { # create_later <container> <database>: replicated, on every replica by the statement itself
	query "$1" "CREATE DATABASE $2 ON CLUSTER app ENGINE = Replicated('/clickhouse/databases/$2', '{shard}', '{replica}')"
}
drop_later() { # drop_later <container> <database>: on every replica
	# SYNC: without it the server keeps a dropped table's files for eight minutes, and a
	# replica made standalone in that time logs an error about each as it starts.
	query "$1" "DROP DATABASE $2 ON CLUSTER app SYNC"
}
engines_of() { # engines_of <database> <container>...: its engine on each, - where it is not
	local database=$1 container
	shift
	for container in "$@"; do
		query "$container" "SELECT if(count() = 0, '-', any(engine)) FROM system.databases WHERE name = '$database'" 2>&1 | head -1
	done | paste -sd, -
}
gone_from() { # gone_from <database> <container>
	[ "$(engines_of "$1" "$2")" = "-" ]
}
create_later "$S2" made_later >/dev/null
# Asked once, right away: the next statement may reach any replica.
is "a database made on one replica is replicated on every one when the statement returns" \
	"$(engines_of made_later "$S1" "$S2" "$S3")" "Replicated,Replicated,Replicated"
query "$S3" "CREATE TABLE made_later.t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id" >/dev/null
query "$S3" "INSERT INTO made_later.t VALUES (1), (2)"
check "a table made in it on another replica gets its rows everywhere" eventually 30 count_is "$S1" made_later.t 2
drop_later "$S1" made_later >/dev/null
is "dropped on one replica, it is gone from every one when the statement returns" "$(engines_of made_later "$S1" "$S2" "$S3")" "-,-,-"
is "and Keeper no longer lists it" "$(query "$S1" "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/databases' AND name = 'made_later'")" "0"

# With a replica stopped. Its copy stays registered in Keeper until it is back and drops it too.
create_later "$S1" stays_dropped >/dev/null
query "$S1" "CREATE TABLE stays_dropped.t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id" >/dev/null
check "the third replica has the table" eventually 30 bash -c "[ \"\$(docker exec $S3 env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password $PASSWORD --query \"EXISTS TABLE stays_dropped.t\")\" = 1 ]"
# One pass of the reconciler, so that each replica has recorded the database as one it has.
sleep 20
# And one made moments before the replica stops, dropped right after: too short-lived for any
# replica to have recorded it, and Keeper lists it for the stopped one alone.
create_later "$S1" brief >/dev/null
docker stop -t 60 "$S3" >/dev/null
drop_later "$S2" brief >/dev/null
create_later "$S2" made_meanwhile >/dev/null
is "a database made with a replica stopped is on the others" "$(engines_of made_meanwhile "$S1" "$S2")" "Replicated,Replicated"
drop_later "$S2" stays_dropped >/dev/null
is "a database dropped with a replica stopped is gone from the others" "$(engines_of stays_dropped "$S1" "$S2")" "-,-"
# Longer than a pass of the reconciler (15 s), which creates what Keeper lists and a replica lacks.
sleep 25
is "and is not created again while Keeper still lists it for the stopped replica" "$(engines_of stays_dropped "$S1" "$S2")" "-,-"
is "nor is the one that lived a few seconds" "$(engines_of brief "$S1" "$S2")" "-,-"
for replica in "$S1" "$S2"; do
	is "$replica says so in its log, once" "$(docker logs "$replica" 2>&1 | grep 'not created here again' | grep -c stays_dropped)" "1"
done
docker start "$S3" >/dev/null
check "the stopped replica is back" wait_healthy "$S3"
check "it gets the database made while it was stopped" eventually 90 bash -c "[ \"\$(docker exec $S3 env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host localhost --user $ADMIN --password $PASSWORD --query \"SELECT engine FROM system.databases WHERE name = 'made_meanwhile'\")\" = Replicated ]"
check "and drops the one dropped while it was stopped" eventually 60 gone_from stays_dropped "$S3"
sleep 25
is "which stays dropped on every replica" "$(engines_of stays_dropped "$S1" "$S2" "$S3")" "-,-,-"
is "and so does the one that lived a few seconds" "$(engines_of brief "$S1" "$S2" "$S3")" "-,-,-"
drop_later "$S3" made_meanwhile >/dev/null

# Made and dropped in a row, each statement on another replica: a replica that has dropped a
# database while the next one has not yet must not create it again, and none has it in its
# record, which a database enters a pass after it was made.
for round in 1 2 3 4 5 6; do
	create_later "$S1" "quick_$round" >/dev/null
	drop_later "$S2" "quick_$round" >/dev/null
done
sleep 25
is "databases made and dropped in a row are all gone" \
	"$(for replica in "$S1" "$S2" "$S3"; do query "$replica" "SELECT count() FROM system.databases WHERE name LIKE 'quick\\\\_%'"; done | paste -sd, -)" "0,0,0"

echo "== a replica is deployed again: a new container, under another hostname"
# What a deploy does on the platform, where the hostname is the container id.
docker stop -t 60 "$S3" >/dev/null
docker rm "$S3" >/dev/null
CONTAINER_HOSTNAME="again-$$" member "$S3"
check "/health answers 200" wait_healthy "$S3"
is "the container has another hostname" "$(query "$S3" "SELECT hostName()")" "again-$$"
is "it kept its rows" "$(query "$S3" "SELECT count() FROM app.events")" "100015"
query "$S3" "CREATE TABLE app.after_deploy (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x" >/dev/null
query "$S3" "INSERT INTO app.after_deploy VALUES (1), (2)"
check "a table made on it reaches the others" eventually 30 count_is "$S1" app.after_deploy 2
query "$S1" "DROP TABLE app.after_deploy SYNC" >/dev/null
check "and one dropped on another leaves it" eventually 30 table_is_gone "$S3" app.after_deploy
one_query_reaches "one query still answers one row for each of the three" 30 "$S1" "id-$S1,id-$S2,id-$S3"

S2_LOG=$(docker logs "$S2" 2>&1)
is "the edge's probes leave no error in a replica's log" "$(grep -c 'Broken pipe' <<<"$S2_LOG" || true)" "0"

echo "== a replica comes back with an empty volume"
# A volume that was wiped or replaced: the same service, so the same name in
# Keeper, where its databases and tables are still registered for the volume
# it lost. Upstream refuses to join over them, for good.
docker rm -f "$S3" >/dev/null
docker volume rm "$S3" >/dev/null
member "$S3"
check "/health answers 200" wait_healthy "$S3" 180
check "it has every row again" eventually 60 count_is "$S3" app.events 100015
grep -q 'the volume was replaced' <<<"$(docker logs "$S3" 2>&1)" &&
	pass "its log says what it dropped, and why" || fail "its log says what it dropped, and why"
is "Keeper lists it once" "$(query "$S1" "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/databases/app/replicas'")" "3"
is "none of its tables is read-only" "$(query "$S3" "SELECT countIf(is_readonly) FROM system.replicas")" "0"
query "$S3" "INSERT INTO app.events SELECT number + 4000000, 'new-volume' FROM numbers(2)"
check "a write on it reaches the others" eventually 30 count_is "$S1" app.events 100017
query "$S1" "ALTER TABLE app.events DELETE WHERE v = 'new-volume' SETTINGS mutations_sync = 2" >/dev/null
check "and a delete on another reaches it" eventually 30 count_is "$S3" app.events 100015
one_query_reaches "one query answers one row for each of the three again" 30 "$S1" "id-$S1,id-$S2,id-$S3"

echo "== a replica that starts while the first is down"
S4="$PREFIX-s4"
docker stop -t 60 "$S1" >/dev/null
member "$S4"
check "it is healthy all the same" wait_healthy "$S4"
check "with a CA of its own for the time being" docker exec "$S4" test -e "$TLS_DIR/ca.key"
served_verifies "$S2" cluster-ca.crt "$S4" 8443 &&
	fail "what it serves does not verify against the cluster's CA yet" ||
	pass "what it serves does not verify against the cluster's CA yet"
S4_STARTED=$(started_at "$S4")
docker start "$S1" >/dev/null
check "the first replica comes back" wait_healthy "$S1"
check "it then serves a certificate the first replica signed" eventually 150 served_verifies "$S1" ca.crt "$S4" 8443
check "on the native TLS port too" eventually 15 served_verifies "$S1" ca.crt "$S4" 9440
is "the CA it holds as the cluster's is the first replica's" "$(fingerprint "$S4" cluster-ca.crt)" "$CA"
[ "$(($(started_at "$S4") - S4_STARTED))" -le 2 ] &&
	pass "its server was not restarted for it" || fail "its server was not restarted for it"
check "its own client trusts the new certificate" \
	docker exec "$S4" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --host "$S4" --port 9440 --secure --user $ADMIN --password "$PASSWORD" --query "SELECT 1"
S4_LOG=$(docker logs "$S4" 2>&1)
[ "$(grep -c '"logger":"CertificateReloader","message":"Reloaded certificate' <<<"$S4_LOG")" -ge 2 ] &&
	pass "the server reloaded the certificate by itself" || fail "the server reloaded the certificate by itself"
is "with no error from the reloader" "$(grep '"level":"error"' <<<"$S4_LOG" | grep -c 'CertificateReloader' || true)" "0"
docker rm -f "$S4" >/dev/null

echo "== replication without a password between the replicas"
run "$PREFIX-open" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_REPLICATION_ENABLED=true \
	-e "CLICKHOUSE_KEEPER_HOSTS=$KEEPER_HOSTS"
check "the wrapper refuses to start" eventually 20 bash -c \
	"[ \"\$(docker inspect -f '{{.State.Status}}' $PREFIX-open)\" = exited ] && docker logs $PREFIX-open 2>&1 | grep -q 'CLICKHOUSE_INTERSERVER_PASSWORD must be set'"
docker rm -fv "$PREFIX-open" >/dev/null

echo "== replication turned off: the first replica is standalone again"
docker stop -t 60 "$S1" >/dev/null
docker rm "$S1" >/dev/null
docker rm -f "$S2" "$S3" "$EDGE" "$K1" "$K2" "$K3" >/dev/null
run "$S1" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_DB=app
check "/health answers 200 with no Keeper around" wait_healthy "$S1"
is "its databases are plain again" "$(query "$S1" "SELECT engine FROM system.databases WHERE name IN ('app', 'default') ORDER BY name" | paste -sd, -)" "Atomic,Atomic"
is "ReplicatedMergeTree is MergeTree again" "$(engine_of "$S1" app events)" "MergeTree"
is "and so is its ReplacingMergeTree form" "$(engine_of "$S1" app latest)" "ReplacingMergeTree"
is "every row is still there" "$(query "$S1" "SELECT count() FROM app.events")" "100015"
is "the view answers" "$(query "$S1" "SELECT c FROM app.total")" "100015"
is "the Log table kept its row" "$(query "$S1" "SELECT count() FROM app.local_only")" "1"
is "nothing is replicated" "$(query "$S1" "SELECT count() FROM system.replicas")" "0"
is "the users of the cluster are in its own directory" "$(users_in "$S1" local_directory)" "analyst,loader"
check "and log in, the one made on the other replica too" reads_as "$S1" loader loader-pass-1
query "$S1" "DROP USER loader"
query "$S1" "INSERT INTO app.events SELECT number + 2000000, 'standalone' FROM numbers(5)"
query "$S1" "CREATE TABLE app.plain_again (x UInt8) ENGINE = MergeTree ORDER BY x"
is "it takes writes and plain tables" "$(query "$S1" "SELECT count() FROM app.events")" "100020"
S1_LOG=$(docker logs "$S1" 2>&1)
# 24.2 to 24.4 log one error of their own at every start, about cgroups.
is "its log has no error" "$(grep '"level":"error"' <<<"$S1_LOG" | grep -vc 'cgroup memory observer' || true)" "0"
grep '"level":"error"' <<<"$S1_LOG" | grep -v 'cgroup memory observer' | cut -c1-600 | sed 's/^/        /' || true

echo "== and on again, with new Keeper nodes"
docker stop -t 60 "$S1" >/dev/null
docker rm "$S1" >/dev/null
docker volume rm "$K1" "$K2" "$K3" "$S2" "$S3" >/dev/null
keeper "$K1"
keeper "$K2"
keeper "$K3"
for k in "$K1" "$K2" "$K3"; do check "$k: /health answers 200" wait_healthy "$k" 60; done
replica "$S1"
check "the first replica is healthy" wait_healthy "$S1"
is "its tables are replicated again" "$(engine_of "$S1" app events),$(engine_of "$S1" app plain_again)" "ReplicatedMergeTree,ReplicatedMergeTree"
member "$S2"
check "a new replica is healthy" wait_healthy "$S2"
check "and has every row, the standalone ones included" eventually 60 count_is "$S2" app.events 100020
check "the users reach the new Keeper nodes" eventually 30 reads_as "$S2" analyst analyst-pass-1
is "but for the one dropped while standalone" "$(users_in "$S2" replicated)" "analyst"

echo "== a cluster with no data, every node started at once"
docker ps -aq --filter "label=$LABEL" --filter "name=$PREFIX-s" | xargs -r docker rm -f >/dev/null
docker rm -f "$K1" "$K2" "$K3" >/dev/null
docker volume ls -q --filter "label=$LABEL" | xargs -r docker volume rm >/dev/null
keeper "$K1"
keeper "$K2"
keeper "$K3"
member "$S2"
replica "$S1"
check "the registering node is healthy" wait_healthy "$S1"
check "the join-only node is healthy" wait_healthy "$S2"
is "both hold the database, replicated" "$(for s in "$S1" "$S2"; do query "$s" "SELECT engine FROM system.databases WHERE name = 'app'"; done | paste -sd, -)" "Replicated,Replicated"
query "$S2" "CREATE TABLE app.t (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x" >/dev/null
query "$S2" "INSERT INTO app.t VALUES (1), (2), (3)"
check "rows written on one reach the other" eventually 30 count_is "$S1" app.t 3
one_query_reaches "one query reaches both" 30 "$S2" "id-$S1,id-$S2"
if database_cluster_resolves "$S1"; then
	is "and through the database's own cluster" "$(replicas_of "$S1" app)" "id-$S1,id-$S2"
fi
check "the join-only node ends with a certificate the first signed" eventually 150 served_verifies "$S1" ca.crt "$S2" 8443

echo "== a database made after the cluster"
# What a migration does on a server that used to be alone: a database, its
# tables and a first row, all plain. Upstream makes them on the replica that
# got the statements and has no setting that makes them anything else.
S1_STARTED=$(started_at "$S1")
query "$S1" "CREATE DATABASE made_empty"
if converts_in_place "$S1"; then
	query "$S1" "CREATE DATABASE made_later"
	query "$S1" "CREATE TABLE made_later.t (id UInt64) ENGINE = MergeTree ORDER BY id"
	query "$S1" "INSERT INTO made_later.t SELECT number FROM numbers(1000)"
	if replicates_plain_engines; then
		# Railway's server made the database replicated in the statement itself: there is
		# nothing left to convert, and a table that cannot replicate is refused as in CLICKHOUSE_DB.
		refuses "$S1" "CREATE TABLE made_later.notes (x UInt8) ENGINE = Log" 'Only tables with a Replicated engine' &&
			pass "Railway's server refuses a table that cannot replicate in a database made later" ||
			fail "Railway's server refuses a table that cannot replicate in a database made later"
	else
		query "$S1" "CREATE TABLE made_later.notes (x UInt8) ENGINE = Log"
		query "$S1" "INSERT INTO made_later.notes VALUES (1)"
	fi
	query "$S2" "CREATE DATABASE made_on_other"
	query "$S2" "CREATE TABLE made_on_other.t (id UInt64) ENGINE = ReplacingMergeTree ORDER BY id"
	query "$S2" "INSERT INTO made_on_other.t SELECT number FROM numbers(10)"
	check "one made on the first replica reaches the other, with its rows" eventually 120 count_is "$S2" made_later.t 1000
	is "its table has the replicated engine" "$(engine_of "$S1" made_later t)" "ReplicatedMergeTree"
	is "and kept its rows where it was made" "$(query "$S1" "SELECT count() FROM made_later.t")" "1000"
	check "one made on the other replica reaches the first" eventually 120 count_is "$S1" made_on_other.t 10
	check "one with no table yet is replicated as well" eventually 60 database_is "$S2" made_empty Replicated
	query "$S2" "INSERT INTO made_later.t SELECT number + 1000 FROM numbers(5)"
	check "a row written on the other replica comes back" eventually 30 count_is "$S1" made_later.t 1005
	is "no table is left read-only" "$(for s in "$S1" "$S2"; do query "$s" "SELECT countIf(is_readonly) FROM system.replicas"; done | paste -sd, -)" "0,0"
	is "nothing is left on record" \
		"$(for s in "$S1" "$S2"; do docker exec "$s" sh -c 'cat /var/lib/clickhouse/railway-in-place-pending /var/lib/clickhouse/railway-conversions-pending 2>/dev/null | wc -l'; done | tr -d ' ' | paste -sd, -)" "0,0"
	[ "$(($(started_at "$S1") - S1_STARTED))" -le 2 ] &&
		pass "the server was not restarted for it" || fail "the server was not restarted for it"
	replicates_plain_engines ||
		check "the log names the table that cannot replicate" eventually 30 logs_name_local_table notes "$S1"
	is "both replicas are healthy" "$(for s in "$S1" "$S2"; do http_status "$s" http://127.0.0.1:8080/health; done | paste -sd, -)" "200,200"
else
	check "before 25.8 one with no table yet, made on the first replica, is replicated" eventually 60 database_is "$S2" made_empty Replicated
fi

echo "== the server is killed while it converts a table with many parts"
docker ps -aq --filter "label=$LABEL" --filter "name=$PREFIX-s" | xargs -r docker rm -f >/dev/null
docker rm -f "$K1" "$K2" "$K3" >/dev/null
docker volume ls -q --filter "label=$LABEL" | xargs -r docker volume rm >/dev/null
keeper "$K1"
keeper "$K2"
keeper "$K3"
run "$S1" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_DB=app
check "a standalone server is healthy" wait_healthy "$S1"
upstream_skips_init "$S1" && query "$S1" "CREATE DATABASE app"
query "$S1" "CREATE TABLE app.many (id UInt32, v String) ENGINE = MergeTree PARTITION BY id ORDER BY id"
query "$S1" "INSERT INTO app.many SELECT number, 'x' FROM numbers(600) SETTINGS max_partitions_per_insert_block = 0"
MANY_DIR=$(query "$S1" "SELECT data_paths[1] FROM system.tables WHERE database = 'app' AND name = 'many'")
docker stop -t 60 "$S1" >/dev/null
docker rm "$S1" >/dev/null
replica "$S1"
# The server moves every part to detached/ and attaches them back one by one.
killed=no
for _ in $(seq 1 600); do
	read -r detached attached < <(docker exec "$S1" sh -c \
		"echo \$(ls ${MANY_DIR}detached 2>/dev/null | wc -l) \$(ls -d ${MANY_DIR}*/ 2>/dev/null | grep -vc /detached/)" 2>/dev/null)
	if [ "${detached:-0}" -gt 0 ] && [ "${attached:-0}" -ge 100 ]; then
		docker kill -s KILL "$S1" >/dev/null
		killed=yes
		break
	fi
done
is "it was killed with parts still in detached/" "$killed" "yes"
docker start "$S1" >/dev/null
check "/health answers 200 again" wait_healthy_while "$S1" 180 detached_in "$S1" "$MANY_DIR"
is "and by then every row is back" "$(query "$S1" "SELECT count(), sum(id) FROM app.many" | tr '\t' ' ')" "600 179700"
is "nothing of the table is left in detached/" "$(query "$S1" "SELECT count() FROM system.detached_parts WHERE table = 'many'")" "0"
is "no table is read-only" "$(query "$S1" "SELECT countIf(is_readonly) FROM system.replicas")" "0"
S1_LOG=$(docker logs "$S1" 2>&1)
grep -q 'a conversion was stopped halfway' <<<"$S1_LOG" &&
	pass "the log says a conversion was stopped halfway" ||
	fail "the log says a conversion was stopped halfway"
is "the record of unfinished conversions is gone" "$(docker exec "$S1" sh -c 'ls /var/lib/clickhouse/railway-conversions-pending 2>/dev/null | wc -l')" "0"
member "$S2"
check "a new replica is healthy" wait_healthy_while "$S2" 180 rows_in "$S2" app.many
check "and has every row" eventually 60 count_is "$S2" app.many 600

echo
if [ "$FAILURES" -eq 0 ]; then
	echo "all scenarios passed"
else
	echo "$FAILURES check(s) failed"
	exit 1
fi
