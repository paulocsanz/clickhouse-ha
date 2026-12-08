#!/usr/bin/env bash
# End-to-end test of the ClickHouse wrapper image as a cluster: three Keeper
# nodes, replicas and the HAProxy edge, on one Docker network.
#
#   test/e2e-ha.sh                 build the image, then run every scenario
#   IMAGE=<tag> test/e2e-ha.sh     run against an image that is already built
#
# Every container, volume and network carries the label and name prefix below
# and is removed on exit. Nothing else on the Docker host is touched.
set -uo pipefail

cd "$(dirname "$0")/.."

PREFIX="chw-ha-$$"
LABEL="clickhouse-wrapper-e2e=$$"
PASSWORD="e2e-password"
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

run() { # run <name> [docker run args...]: a container on the network with its own volume
	local name=$1
	shift
	docker volume create --label "$LABEL" "$name" >/dev/null
	docker run -d --label "$LABEL" --name "$name" --hostname "$name" --network "$NETWORK" \
		--ulimit nofile=262144:262144 -v "$name:/var/lib/clickhouse" \
		-e "RAILWAY_PRIVATE_DOMAIN=$name" "$@" "$IMAGE" >/dev/null
}

keeper() { # keeper <name>
	run "$1" -e CLICKHOUSE_MODE=keeper -e "KEEPER_RAFT_HOSTS=$KEEPERS"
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

query() { # query <container> <sql>: on that node itself, not through CLICKHOUSE_HOST
	docker exec "$1" clickhouse-client --host localhost --user default --password "$PASSWORD" --query "$2"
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

engine_of() { # engine_of <container> <database> <table>
	query "$1" "SELECT engine FROM system.tables WHERE database = '$2' AND name = '$3'"
}

echo "== keeper ensemble"
keeper "$K1"
keeper "$K2"
keeper "$K3"
for k in "$K1" "$K2" "$K3"; do check "$k: /health answers 200" wait_healthy "$k" 60; done
is "one node leads" "$(for k in "$K1" "$K2" "$K3"; do docker exec "$k" bash -c 'exec 3<>/dev/tcp/127.0.0.1/9181; printf mntr >&3; cat <&3' | grep -c 'zk_server_state.leader'; done | paste -sd+ - | bc)" "1"
keeper_log=$(docker logs "$K1" 2>&1)
grep -q '"level":"info","logger":"Application","message":"Starting ClickHouse Keeper' <<<"$keeper_log" &&
	pass "keeper lines reach the log as level and message" ||
	fail "keeper lines reach the log as level and message"

echo "== a standalone server with data"
run "$S1" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_DB=app
check "/health answers 200" wait_healthy "$S1"
query "$S1" "CREATE TABLE app.events (id UInt64, v String) ENGINE = MergeTree ORDER BY id"
query "$S1" "INSERT INTO app.events SELECT number, 'before' FROM numbers(100000)"
query "$S1" "CREATE TABLE app.latest (id UInt64, v String) ENGINE = ReplacingMergeTree ORDER BY id"
query "$S1" "INSERT INTO app.latest SELECT number, 'a' FROM numbers(10)"
query "$S1" "CREATE VIEW app.total AS SELECT count() AS c FROM app.events"
query "$S1" "CREATE TABLE app.local_only (x UInt8) ENGINE = Log"
query "$S1" "INSERT INTO app.local_only VALUES (1)"
query "$S1" "CREATE TABLE default.d (x UInt8) ENGINE = MergeTree ORDER BY x"
query "$S1" "INSERT INTO default.d VALUES (1), (2)"
is "tables start unreplicated" "$(engine_of "$S1" app events)" "MergeTree"
docker stop -t 60 "$S1" >/dev/null
docker rm "$S1" >/dev/null

echo "== replication turned on for it"
replica "$S1"
check "/health answers 200" wait_healthy "$S1"
is "the database is replicated" "$(query "$S1" "SELECT engine FROM system.databases WHERE name = 'app'")" "Replicated"
is "MergeTree became ReplicatedMergeTree" "$(engine_of "$S1" app events)" "ReplicatedMergeTree"
is "ReplacingMergeTree became its replicated form" "$(engine_of "$S1" app latest)" "ReplicatedReplacingMergeTree"
is "the rows are still there" "$(query "$S1" "SELECT count() FROM app.events")" "100000"
is "the default database is replicated too" "$(query "$S1" "SELECT engine FROM system.databases WHERE name = 'default'")" "Replicated"
is "no table is read-only" "$(query "$S1" "SELECT countIf(is_readonly) FROM system.replicas")" "0"
is "the replica is named after the service id" "$(query "$S1" "SELECT DISTINCT replica_name FROM system.replicas")" "id-$S1"
check "a table that would not replicate is refused" \
	bash -c "docker exec $S1 clickhouse-client --host localhost --password $PASSWORD --query 'CREATE TABLE app.plain (x UInt8) ENGINE = MergeTree ORDER BY x' 2>&1 | grep -q 'Only tables with a Replicated engine'"
docker exec "$S1" stat -c '%a %U' /etc/clickhouse-server/config.d/railway.xml | grep -q '^640 clickhouse$' &&
	pass "the drop-in with the cluster credentials is not world-readable" ||
	fail "the drop-in with the cluster credentials is not world-readable"

echo "== a second replica joins"
replica "$S2" -e CLICKHOUSE_REPLICA_JOIN_ONLY=true
check "/health answers 200" wait_healthy "$S2"
check "it has every row of the MergeTree table" eventually 60 count_is "$S2" app.events 100000
check "and of the ReplacingMergeTree table" eventually 30 count_is "$S2" app.latest 10
check "and of the table in the default database" eventually 30 count_is "$S2" default.d 2
is "the view answers on it" "$(query "$S2" "SELECT c FROM app.total")" "100000"
is "a Log table keeps its rows on the first node only" "$(query "$S2" "SELECT count() FROM app.local_only")" "0"
query "$S2" "INSERT INTO app.events SELECT number + 1000000, 'from-s2' FROM numbers(7)"
check "a write on the new replica reaches the first" eventually 30 count_is "$S1" app.events 100007
query "$S2" "CREATE TABLE app.created_on_s2 (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x" >/dev/null
check "a table created on one replica appears on the other" eventually 30 \
	bash -c "[ \"\$(docker exec $S1 clickhouse-client --host localhost --password $PASSWORD --query \"EXISTS TABLE app.created_on_s2\")\" = 1 ]"
query "$S1" "CREATE DATABASE later ENGINE = Replicated('/clickhouse/databases/later', '{shard}', '{replica}')"
check "a database created on one replica appears on the other" eventually 45 \
	bash -c "[ \"\$(docker exec $S2 clickhouse-client --host localhost --password $PASSWORD --query \"SELECT engine FROM system.databases WHERE name = 'later'\")\" = Replicated ]"

echo "== keeper holds the cluster's nodes for the replicas alone"
keeper_client() { # keeper_client <query> [client args...]: from the second replica, against the first Keeper
	local q=$1
	shift
	docker exec "$S2" clickhouse-keeper-client -h "$K1" -p 9181 "$@" -q "$q" 2>&1
}
grep -q 'Not authenticated' <<<"$(keeper_client 'ls /clickhouse')" &&
	pass "a session with no identity cannot list them" || fail "a session with no identity cannot list them"
grep -q 'Not authenticated' <<<"$(keeper_client 'create /clickhouse/intruder x')" &&
	pass "nor write next to them" || fail "nor write next to them"
grep -q 'Not authenticated' <<<"$(keeper_client 'ls /clickhouse' --identity clickhouse:wrong)" &&
	pass "nor does a wrong secret" || fail "nor does a wrong secret"
grep -q 'databases' <<<"$(keeper_client 'ls /clickhouse' --identity clickhouse:e2e-keeper)" &&
	pass "the replicas' identity reads them" || fail "the replicas' identity reads them"
is "a snapshot cannot be asked for without a session" \
	"$(docker exec "$K1" bash -c 'exec 3<>/dev/tcp/127.0.0.1/9181; printf csnp >&3; cat <&3')" ""

echo "== edge"
run "$EDGE" -e CLICKHOUSE_MODE=edge -e "CLICKHOUSE_NODES=$S1,$S2"
check "the stats page answers" eventually 30 docker exec "$EDGE" wget -qO- http://127.0.0.1:8404/stats
through_edge() { # through_edge <sql>: over HTTP, from the first replica's container
	docker exec "$S2" wget -T 15 -qO- --header "X-ClickHouse-User: default" --header "X-ClickHouse-Key: $PASSWORD" \
		--post-data "$1" "http://$EDGE:8123/"
}
check "a query through the edge answers" eventually 30 bash -c "[ \"\$(docker exec $S2 wget -qO- --header 'X-ClickHouse-Key: $PASSWORD' --post-data 'SELECT count() FROM app.events' http://$EDGE:8123/)\" = 100007 ]"
is "the edge sends clients to the first replica" "$(through_edge "SELECT getMacro('replica')")" "id-$S1"
check "the native port works through the edge" \
	docker exec "$S2" clickhouse-client --host "$EDGE" --port 9000 --user default --password "$PASSWORD" --query "SELECT 1"
check "TLS through the edge matches the certificate" \
	docker exec "$S1" wget -qO- --ca-certificate=/var/lib/clickhouse/railway-tls/ca.crt "https://$EDGE:8443/ping"

echo "== the first replica dies"
docker kill "$S1" >/dev/null
check "the edge moves to the other replica" eventually 30 \
	bash -c "[ \"\$(docker exec $S2 wget -qO- --header 'X-ClickHouse-Key: $PASSWORD' --post-data \"SELECT getMacro('replica')\" http://$EDGE:8123/)\" = id-$S2 ]"
through_edge "INSERT INTO app.events SELECT number + 2000000, 'while-s1-down' FROM numbers(5)" >/dev/null
is "writes go on" "$(query "$S2" "SELECT count() FROM app.events")" "100012"
docker start "$S1" >/dev/null
check "it comes back healthy" wait_healthy "$S1"
check "and catches up" eventually 30 count_is "$S1" app.events 100012
is "the second start converted nothing more" "$(docker logs "$S1" 2>&1 | grep -c 'database declared replicated')" "2"

echo "== a keeper node dies"
docker kill "$K3" >/dev/null
query "$S2" "INSERT INTO app.events SELECT number + 3000000, 'two-keepers' FROM numbers(3)"
check "writes replicate with two of three" eventually 30 count_is "$S1" app.events 100015
docker start "$K3" >/dev/null
check "it rejoins" wait_healthy "$K3" 60

echo "== a third replica is added later"
replica "$S3" -e CLICKHOUSE_REPLICA_JOIN_ONLY=true
check "/health answers 200" wait_healthy "$S3"
check "it has every row" eventually 60 count_is "$S3" app.events 100015
is "the three are one cluster" "$(query "$S3" "SELECT count() FROM system.clusters WHERE cluster = 'app'")" "3"

S2_LOG=$(docker logs "$S2" 2>&1)
is "the edge's probes leave no error in a replica's log" "$(grep -c 'Broken pipe' <<<"$S2_LOG" || true)" "0"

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
query "$S1" "INSERT INTO app.events SELECT number + 2000000, 'standalone' FROM numbers(5)"
query "$S1" "CREATE TABLE app.plain_again (x UInt8) ENGINE = MergeTree ORDER BY x"
is "it takes writes and plain tables" "$(query "$S1" "SELECT count() FROM app.events")" "100020"
S1_LOG=$(docker logs "$S1" 2>&1)
is "its log has no error" "$(grep -c '"level":"error"' <<<"$S1_LOG" || true)" "0"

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
replica "$S2" -e CLICKHOUSE_REPLICA_JOIN_ONLY=true
check "a new replica is healthy" wait_healthy "$S2"
check "and has every row, the standalone ones included" eventually 60 count_is "$S2" app.events 100020

echo "== a cluster with no data, every node started at once"
docker ps -aq --filter "label=$LABEL" --filter "name=$PREFIX-s" | xargs -r docker rm -f >/dev/null
docker rm -f "$K1" "$K2" "$K3" >/dev/null
docker volume ls -q --filter "label=$LABEL" | xargs -r docker volume rm >/dev/null
keeper "$K1"
keeper "$K2"
keeper "$K3"
replica "$S2" -e CLICKHOUSE_REPLICA_JOIN_ONLY=true
replica "$S1"
check "the registering node is healthy" wait_healthy "$S1"
check "the join-only node is healthy" wait_healthy "$S2"
is "both hold the database, replicated" "$(for s in "$S1" "$S2"; do query "$s" "SELECT engine FROM system.databases WHERE name = 'app'"; done | paste -sd, -)" "Replicated,Replicated"
query "$S2" "CREATE TABLE app.t (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x" >/dev/null
query "$S2" "INSERT INTO app.t VALUES (1), (2), (3)"
check "rows written on one reach the other" eventually 30 count_is "$S1" app.t 3

echo
if [ "$FAILURES" -eq 0 ]; then
	echo "all scenarios passed"
else
	echo "$FAILURES check(s) failed"
	exit 1
fi
