#!/usr/bin/env bash
# End-to-end test of backup to a bucket and restore from one (backup.rs).
#
#   test/e2e-backup.sh                 build the image, then run every scenario
#   IMAGE=<tag> test/e2e-backup.sh     run against an image that is already built
#
# The bucket is a MinIO container. Every container, volume and network
# carries the label and name prefix below and is removed on exit. Nothing
# else on the Docker host is touched.
set -euo pipefail

cd "$(dirname "$0")/.."

PREFIX="chw-bk-$$"
LABEL="clickhouse-wrapper-e2e-backup=$$"
PASSWORD="e2e-password"
S3_KEY="e2e-access-key"
S3_SECRET="e2e-secret-key-0123456789"
BUCKET="e2e-backups"
MINIO="$PREFIX-minio"
NET="$PREFIX-net"
FAILURES=0

if [ -z "${IMAGE:-}" ]; then
	IMAGE="clickhouse-wrapper-e2e:local"
	docker build -q --label "$LABEL" \
		--build-arg "CLICKHOUSE_VERSION=${CLICKHOUSE_VERSION:-26.8}" \
		-f clickhouse-wrapper/Dockerfile -t "$IMAGE" . >/dev/null
fi

cleanup() {
	docker ps -aq --filter "label=$LABEL" | xargs -r docker rm -fv >/dev/null 2>&1 || true
	docker volume ls -q --filter "label=$LABEL" | xargs -r docker volume rm >/dev/null 2>&1 || true
	docker network ls -q --filter "label=$LABEL" | xargs -r docker network rm >/dev/null 2>&1 || true
}
trap cleanup EXIT
# For a hint when a wait gives up: `check` hides what its command prints.
exec 3>&1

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

start() { # start <name> [docker run args...]
	local name=$1
	shift
	docker volume create --label "$LABEL" "$name-data" >/dev/null
	docker run -d --label "$LABEL" --name "$name" --hostname "$name" --network "$NET" \
		--ulimit nofile=262144:262144 -v "$name-data:/var/lib/clickhouse" \
		-e "RAILWAY_PRIVATE_DOMAIN=$name" -e "CLICKHOUSE_PASSWORD=$PASSWORD" \
		-e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 -e CLICKHOUSE_TLS_ENABLED=false "$@" "$IMAGE" >/dev/null
}

wait_healthy() { # wait_healthy <container>
	for _ in $(seq 1 90); do
		docker exec "$1" wget -qO /dev/null http://127.0.0.1:8080/health 2>/dev/null && return 0
		sleep 1
	done
	return 1
}

# The log is read whole before it is searched: under pipefail, a grep that
# stops at its first match makes `docker logs | grep -q` fail.
logs() { # logs [docker logs options] <container>
	docker logs "$@" 2>&1 || true
}

wait_log() { # wait_log <container> <text> [seconds]
	for _ in $(seq 1 "${3:-90}"); do
		grep -q "$2" <<<"$(logs "$1")" && return 0
		sleep 1
	done
	echo "        last error: $(logs "$1" | grep '"level":"ERROR"' | tail -1 | cut -c1-400)" >&3
	return 1
}

query() { # query <container> <sql>
	docker exec "$1" clickhouse-client --host localhost --user default --password "$PASSWORD" --query "$2"
}

# The name of the newest backup of a kind the container logged as finished.
finished() { # finished <container> <kind>
	logs "$1" | grep 'backup: finished' | grep "\"kind\":\"$2\"" | tail -1 |
		sed -E 's/.*"backup":"([^"]+)".*/\1/'
}

objects() { # objects <prefix>
	docker run --rm --label "$LABEL" --network "$NET" \
		-e "MC_HOST_m=http://$S3_KEY:$S3_SECRET@$MINIO:9000" quay.io/minio/mc:latest \
		ls -r "m/$BUCKET/$1" 2>/dev/null | awk '{print $NF}'
}

listed() { # listed <backup> [folder]: the list of backups in the bucket names it
	docker run --rm --label "$LABEL" --network "$NET" \
		-e "MC_HOST_m=http://$S3_KEY:$S3_SECRET@$MINIO:9000" quay.io/minio/mc:latest \
		cat "m/$BUCKET/${2:-clickhouse}/backups.json" 2>/dev/null |
		grep -q "{\"name\":\"$1\",\"takenAt\":\"$(moment_of "${1#*/incr-}" | sed 's/\.000Z$/Z/')\"}"
}

# The name of the first incremental the container starts from now on, once
# it is finished: it holds every row the container has at this moment.
next_incremental() { # next_incremental <container>
	local since name
	sleep 1
	since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
	for _ in $(seq 1 90); do
		name=$(logs --since "$since" "$1" | grep 'backup: started' | grep '"kind":"incremental"' | head -1 |
			sed -E 's/.*"backup":"([^"]+)".*/\1/')
		if [ -n "$name" ] && logs "$1" | grep 'backup: finished' | grep -q "\"backup\":\"$name\""; then
			echo "$name"
			return 0
		fi
		sleep 1
	done
	return 1
}

# A service asked to restore that could not: its container is gone with an
# error instead of serving an empty database.
stopped_with_error() { # stopped_with_error <container>
	[[ "$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$1")" =~ ^exited\ [1-9] ]]
}

eventually() { # eventually <seconds> <command...>
	local seconds=$1
	shift
	for _ in $(seq 1 "$seconds"); do
		"$@" >/dev/null 2>&1 && return 0
		sleep 1
	done
	return 1
}

value_is() { # value_is <container> <sql> <expected>
	[ "$(query "$1" "$2" 2>/dev/null)" = "$3" ]
}

engine_of() { # engine_of <container> <database> <table>
	query "$1" "SELECT engine FROM system.tables WHERE database = '$2' AND name = '$3'"
}

database_engines() { # database_engines <container>: of the user's databases, by name
	query "$1" "SELECT engine FROM system.databases WHERE name IN ('app', 'default', 'made_here') ORDER BY name" | paste -sd, -
}

keeper() { # keeper <name>: a Keeper of one node
	docker volume create --label "$LABEL" "$1-data" >/dev/null
	docker run -d --label "$LABEL" --name "$1" --hostname "$1" --network "$NET" \
		-v "$1-data:/var/lib/clickhouse" -e CLICKHOUSE_MODE=keeper -e "KEEPER_RAFT_HOSTS=$1" \
		-e "RAILWAY_PRIVATE_DOMAIN=$1" "$IMAGE" >/dev/null
}

replication_env() { # replication_env <keeper> <replica name>
	echo "-e CLICKHOUSE_REPLICATION_ENABLED=true -e CLICKHOUSE_KEEPER_HOSTS=$1:9181 -e CLICKHOUSE_INTERSERVER_PASSWORD=e2e-interserver -e RAILWAY_SERVICE_ID=id-$2"
}

# A backup's moment the way the platform writes one: 2026-12-08T01:30:00.000Z.
moment_of() { # moment_of <backup>
	sed -E 's/.*([0-9]{4})([0-9]{2})([0-9]{2})T([0-9]{2})([0-9]{2})([0-9]{2})Z$/\1-\2-\3T\4:\5:\6.000Z/' <<<"${1%/full}"
}

restored_from() { # restored_from <container>: the backup its restore read
	logs "$1" | grep 'restore: started' | tail -1 | sed -E 's/.*"backup":"([^"]+)".*/\1/'
}

bucket_env() { # bucket_env <variable prefix> [secret]
	echo "-e ${1}BUCKET=$BUCKET -e ${1}KEY=$S3_KEY -e ${1}SECRET=${2:-$S3_SECRET} -e ${1}ENDPOINT=http://$MINIO:9000 -e ${1}REGION=auto"
}

docker network create --label "$LABEL" "$NET" >/dev/null
docker run -d --label "$LABEL" --name "$MINIO" --network "$NET" \
	-e "MINIO_ROOT_USER=$S3_KEY" -e "MINIO_ROOT_PASSWORD=$S3_SECRET" \
	quay.io/minio/minio:latest server /data >/dev/null
for _ in $(seq 1 30); do
	docker run --rm --label "$LABEL" --network "$NET" \
		-e "MC_HOST_m=http://$S3_KEY:$S3_SECRET@$MINIO:9000" quay.io/minio/mc:latest \
		mb "m/$BUCKET" >/dev/null 2>&1 && break
	sleep 1
done

echo "== first boot with a bucket"
SRC="$PREFIX-src"
# The service holds its data before it is given a bucket, the way backups are
# turned on for one that exists. Seeded after that boot instead, the rows race
# the first full backup, which starts as soon as the server answers.
start "$SRC"
check "/health answers 200 before there is a bucket" wait_healthy "$SRC"
query "$SRC" "CREATE DATABASE app"
query "$SRC" "CREATE TABLE app.t (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
query "$SRC" "INSERT INTO app.t SELECT number, toString(number) FROM numbers(50000)"
query "$SRC" "CREATE VIEW app.v AS SELECT count() AS n FROM app.t"
query "$SRC" "CREATE USER reader IDENTIFIED BY 'reader-password'"
query "$SRC" "GRANT SELECT ON app.* TO reader"
query "$SRC" "CREATE FUNCTION plus_one AS x -> x + 1"
docker stop -t 60 "$SRC" >/dev/null
docker rm "$SRC" >/dev/null
# shellcheck disable=SC2046
start "$SRC" $(bucket_env CLICKHOUSE_BACKUP_) \
	-e CLICKHOUSE_BACKUP_FULL_EVERY=1h -e CLICKHOUSE_BACKUP_INCREMENTAL_EVERY=8s
check "/health answers 200" wait_healthy "$SRC"
check "a full backup is taken without being asked" wait_log "$SRC" '"kind":"full".*backup: finished\|backup: finished.*"kind":"full"'
FULL=$(finished "$SRC" full)
[[ "$FULL" =~ ^[0-9]{8}T[0-9]{6}Z/full$ ]] && pass "it is named <time>/full ($FULL)" || fail "it is named <time>/full ($FULL)"
objects "clickhouse/$FULL/" | grep -qx '.backup' && pass "its manifest is in the bucket" || fail "its manifest is in the bucket"
objects "clickhouse/$FULL/" | grep -q '^data/app/t/' && pass "the table's parts are in the bucket" || fail "the table's parts are in the bucket"
objects "clickhouse/$FULL/" | grep -q '^data/system/.*_log/' &&
	fail "the server's log tables are left out" || pass "the server's log tables are left out"
check "the bucket's list of backups names it, with its moment" eventually 30 listed "$FULL"

echo "== incremental"
# Rows written after the first backup: whichever incremental comes next has them.
query "$SRC" "INSERT INTO app.t SELECT number + 50000, 'later' FROM numbers(7000)"
BEFORE=$(logs "$SRC" | grep -c 'backup: finished' || true)
for _ in $(seq 1 60); do
	[ "$(logs "$SRC" | grep -c 'backup: finished' || true)" -gt "$BEFORE" ] && break
	sleep 1
done
INCR=$(finished "$SRC" incremental)
[[ "$INCR" == "${FULL%/full}"/incr-* ]] && pass "an incremental lands next to its full ($INCR)" || fail "an incremental lands next to its full ($INCR)"
objects "clickhouse/$INCR/" | grep -qx '.backup' && pass "its manifest is in the bucket" || fail "its manifest is in the bucket"
[ "$(objects "clickhouse/$INCR/" | grep -c '^data/app/t/')" -lt "$(objects "clickhouse/$FULL/" | grep -c '^data/app/t/')" ] &&
	pass "it uploads less than the full" || fail "it uploads less than the full"
check "the bucket's list of backups names it too" eventually 30 listed "$INCR"
check "and still the full before it" listed "$FULL"

echo "== credentials"
query "$SRC" "SELECT name FROM system.backups" | grep -q "$S3_KEY\|$S3_SECRET" &&
	fail "system.backups shows no bucket credential" || pass "system.backups shows no bucket credential"
query "$SRC" "SYSTEM FLUSH LOGS"
[ "$(query "$SRC" "SELECT count() FROM system.query_log WHERE query LIKE '%$S3_SECRET%' OR query LIKE '%$S3_KEY%'")" = "0" ] &&
	pass "the query log shows no bucket credential" || fail "the query log shows no bucket credential"
grep -q "$S3_SECRET" <<<"$(logs "$SRC")" &&
	fail "the container log shows no bucket secret" || pass "the container log shows no bucket secret"
[ "$(docker exec "$SRC" stat -c '%a %U' /etc/clickhouse-server/config.d/railway-backup.xml)" = "640 clickhouse" ] &&
	pass "only the server user reads the disk drop-in" || fail "only the server user reads the disk drop-in"

echo "== restart, same volume"
docker restart -t 60 "$SRC" >/dev/null
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
check "/health answers 200" wait_healthy "$SRC"
for _ in $(seq 1 40); do
	grep -q 'backup: finished' <<<"$(logs --since "$SINCE" "$SRC")" && break
	sleep 1
done
grep 'backup: started' <<<"$(logs --since "$SINCE" "$SRC")" | grep -q '"kind":"full"' &&
	fail "no full backup is taken early" || pass "no full backup is taken early"
[[ "$(finished "$SRC" incremental)" == "${FULL%/full}"/incr-* && "$(finished "$SRC" incremental)" != "$INCR" ]] &&
	pass "the incrementals go on in the same folder" || fail "the incrementals go on in the same folder"

echo "== restore into a new service"
DST="$PREFIX-dst"
# shellcheck disable=SC2046
start "$DST" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e "CLICKHOUSE_RESTORE_BACKUP=$INCR"
check "the restore finishes" wait_log "$DST" 'restore: finished'
check "/health answers 200" wait_healthy "$DST"
[ "$(query "$DST" "SELECT count() FROM app.t")" = "57000" ] && pass "every row of the backup is there" || fail "every row of the backup is there"
[ "$(query "$DST" "SELECT sum(id) FROM app.t")" = "$(query "$SRC" "SELECT sum(id) FROM app.t")" ] && pass "the rows are the same" || fail "the rows are the same"
[ "$(query "$DST" "SELECT n FROM app.v")" = "57000" ] && pass "the view is there" || fail "the view is there"
[ "$(query "$DST" "SELECT plus_one(1)")" = "2" ] && pass "the SQL function is there" || fail "the SQL function is there"
check "the user and its grant are there" \
	docker exec "$DST" clickhouse-client --host localhost --user reader --password reader-password --query "SELECT count() FROM app.t"
grep -q 'backup: started' <<<"$(logs "$DST")" &&
	fail "a service with no backup bucket takes no backup" || pass "a service with no backup bucket takes no backup"

echo "== restart of the restored service"
docker restart -t 60 "$DST" >/dev/null
check "/health answers 200" wait_healthy "$DST"
check "the restore is not run again" wait_log "$DST" 'restore: already done'
[ "$(query "$DST" "SELECT count() FROM app.t")" = "57000" ] && pass "no row is doubled" || fail "no row is doubled"

echo "== restore of the full backup"
OLD="$PREFIX-old"
# shellcheck disable=SC2046
start "$OLD" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e "CLICKHOUSE_RESTORE_BACKUP=$FULL"
check "the restore finishes" wait_log "$OLD" 'restore: finished'
check "/health answers 200" wait_healthy "$OLD"
[ "$(query "$OLD" "SELECT count() FROM app.t")" = "50000" ] && pass "it has the rows of that moment" || fail "it has the rows of that moment"

echo "== restore to a moment"
# What the platform does for a restore to a point in time: the source's
# bucket variables under the restore prefix, region included, and a moment.
AT_INCR="$PREFIX-at-incr"
# shellcheck disable=SC2046
start "$AT_INCR" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e "CLICKHOUSE_RECOVERY_TARGET_TIME=$(moment_of "$INCR")"
check "the restore finishes" wait_log "$AT_INCR" 'restore: finished'
check "/health answers 200" wait_healthy "$AT_INCR"
is "the moment of an incremental restores that incremental" "$(restored_from "$AT_INCR")" "$INCR"
is "with its rows" "$(query "$AT_INCR" "SELECT count() FROM app.t")" "57000"
is "listing the bucket left nothing of root's on the volume" \
	"$(docker exec "$AT_INCR" find /var/lib/clickhouse -maxdepth 1 -user root ! -name '.railway-*' | paste -sd' ' -)" ""
docker restart -t 60 "$AT_INCR" >/dev/null
check "/health answers 200 after a restart" wait_healthy "$AT_INCR"
check "the restore is not run again" wait_log "$AT_INCR" 'restore: already done'
is "no row is doubled" "$(query "$AT_INCR" "SELECT count() FROM app.t")" "57000"

AT_FULL="$PREFIX-at-full"
# shellcheck disable=SC2046
start "$AT_FULL" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e "CLICKHOUSE_RECOVERY_TARGET_TIME=$(moment_of "$FULL")"
check "the restore finishes" wait_log "$AT_FULL" 'restore: finished'
check "/health answers 200" wait_healthy "$AT_FULL"
is "the moment of the full restores the full, not what came after" "$(restored_from "$AT_FULL")" "$FULL"
is "with the rows of that moment" "$(query "$AT_FULL" "SELECT count() FROM app.t")" "50000"

AT_NOW="$PREFIX-at-now"
NEWEST=$(finished "$SRC" incremental)
# shellcheck disable=SC2046
start "$AT_NOW" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e "CLICKHOUSE_RECOVERY_TARGET_TIME=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)"
check "the restore finishes" wait_log "$AT_NOW" 'restore: finished'
[[ "$(restored_from "$AT_NOW")" > "$NEWEST" || "$(restored_from "$AT_NOW")" == "$NEWEST" ]] &&
	pass "this moment restores the newest backup ($(restored_from "$AT_NOW"))" ||
	fail "this moment restores the newest backup ($(restored_from "$AT_NOW"), had $NEWEST)"

TOO_EARLY="$PREFIX-too-early"
# shellcheck disable=SC2046
start "$TOO_EARLY" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e CLICKHOUSE_RECOVERY_TARGET_TIME=2000-01-01T00:00:00Z
check "a moment before the first backup: the log says the restore failed" wait_log "$TOO_EARLY" 'restore: failed'
grep -q 'no complete backup taken at or before' <<<"$(logs "$TOO_EARLY")" && pass "and why" || fail "and why"
check "and the container stops instead of serving an empty database" eventually 30 stopped_with_error "$TOO_EARLY"

# shellcheck disable=SC2046
output=$(docker run --rm --label "$LABEL" --network "$NET" -e "CLICKHOUSE_PASSWORD=$PASSWORD" \
	$(bucket_env CLICKHOUSE_RESTORE_FROM_) -e CLICKHOUSE_RECOVERY_TARGET_TIME=yesterday "$IMAGE" 2>&1) && status=0 || status=$?
[ "$status" -ne 0 ] && grep -q "CLICKHOUSE_RECOVERY_TARGET_TIME must be a UTC moment" <<<"$output" &&
	pass "a moment that is not one stops the container, and the log says so" ||
	fail "a moment that is not one stops the container, and the log says so"

echo "== restore, then back up to the same bucket under another folder"
BOTH="$PREFIX-both"
# shellcheck disable=SC2046
start "$BOTH" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e "CLICKHOUSE_RESTORE_BACKUP=$FULL" \
	$(bucket_env CLICKHOUSE_BACKUP_) -e CLICKHOUSE_BACKUP_PATH=/restored/ch/
check "the restore finishes" wait_log "$BOTH" 'restore: finished'
check "/health answers 200" wait_healthy "$BOTH"
check "a full backup of the restored service follows" wait_log "$BOTH" 'backup: finished'
[[ "$(logs "$BOTH" | grep -o 'restore: finished\|backup: started' | head -2 | tr '\n' ' ')" == "restore: finished backup: started " ]] &&
	pass "the backup starts after the restore" || fail "the backup starts after the restore"
objects "restored/ch/$(finished "$BOTH" full)/" | grep -q '^data/app/t/' &&
	pass "it goes to its own folder" || fail "it goes to its own folder"

echo "== a backup that does not exist"
MISSING="$PREFIX-missing"
# shellcheck disable=SC2046
start "$MISSING" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e CLICKHOUSE_RESTORE_BACKUP=19700101T000000Z/full
check "the log says the restore failed" wait_log "$MISSING" 'restore: failed'
check "the container stops instead of serving an empty database" eventually 30 stopped_with_error "$MISSING"
docker start "$MISSING" >/dev/null
check "started again, it stops again" eventually 60 stopped_with_error "$MISSING"
[ "$(logs "$MISSING" | grep -c 'restore: failed')" -ge 2 ] &&
	pass "and tried the restore again" || fail "and tried the restore again"

echo "== a bucket the server cannot reach"
BAD="$PREFIX-bad"
# shellcheck disable=SC2046
start "$BAD" $(bucket_env CLICKHOUSE_BACKUP_ wrong-secret-0123456789)
check "the database still starts" wait_healthy "$BAD"
check "the log says the backup failed" wait_log "$BAD" 'backup: failed'
[ "$(query "$BAD" "SELECT 1")" = "1" ] && pass "queries are answered" || fail "queries are answered"

echo "== half a bucket configuration"
HALF="$PREFIX-half"
start "$HALF" -e "CLICKHOUSE_BACKUP_BUCKET=$BUCKET"
check "the database still starts" wait_healthy "$HALF"
check "the log says backups are off" wait_log "$HALF" 'backups are off'

echo "== a restore with no backup named"
# shellcheck disable=SC2046
output=$(docker run --rm --label "$LABEL" --network "$NET" -e "CLICKHOUSE_PASSWORD=$PASSWORD" \
	$(bucket_env CLICKHOUSE_RESTORE_FROM_) "$IMAGE" 2>&1) && status=0 || status=$?
[ "$status" -ne 0 ] && pass "the container exits with a failure" || fail "the container exits with a failure"
grep -q "CLICKHOUSE_RESTORE_BACKUP must name the backup" <<<"$output" && pass "the log says what is missing" || fail "the log says what is missing"

echo "== the service becomes the first replica of a cluster"
KEEPER="$PREFIX-keeper"
keeper "$KEEPER"
check "the Keeper answers" wait_healthy "$KEEPER"
docker stop -t 60 "$SRC" >/dev/null
docker rm "$SRC" >/dev/null
# shellcheck disable=SC2046
start "$SRC" $(bucket_env CLICKHOUSE_BACKUP_) $(replication_env "$KEEPER" "$SRC") \
	-e CLICKHOUSE_BACKUP_FULL_EVERY=1h -e CLICKHOUSE_BACKUP_INCREMENTAL_EVERY=8s
check "/health answers 200" wait_healthy "$SRC"
is "its table is replicated" "$(engine_of "$SRC" app t)" "ReplicatedMergeTree"
REPLICA="$PREFIX-replica"
# shellcheck disable=SC2046
start "$REPLICA" $(bucket_env CLICKHOUSE_BACKUP_) $(replication_env "$KEEPER" "$REPLICA") \
	-e CLICKHOUSE_REPLICA_JOIN_ONLY=true -e CLICKHOUSE_BACKUP_INCREMENTAL_EVERY=8s
check "a second replica joins" wait_healthy "$REPLICA"
check "it has the rows" eventually 60 value_is "$REPLICA" "SELECT count() FROM app.t" 57000
query "$SRC" "CREATE TABLE app.agg (k UInt8, n UInt64) ENGINE = ReplicatedSummingMergeTree ORDER BY k" >/dev/null
query "$SRC" "CREATE MATERIALIZED VIEW app.mv TO app.agg AS SELECT id % 2 AS k, count() AS n FROM app.t GROUP BY k" >/dev/null
query "$SRC" "CREATE DATABASE made_here ENGINE = Replicated('/clickhouse/databases/made_here', '{shard}', '{replica}')" >/dev/null
query "$SRC" "CREATE TABLE made_here.r (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id" >/dev/null
query "$SRC" "INSERT INTO made_here.r SELECT number FROM numbers(40)"
# Written on the replica that takes no backup: they reach the bucket through the first.
query "$REPLICA" "INSERT INTO app.t SELECT number + 100000, 'replica' FROM numbers(3000)"
check "rows written on the second replica reach the first" eventually 60 value_is "$SRC" "SELECT count() FROM app.t" 60000
check "and so do the rows of the materialized view" eventually 60 value_is "$SRC" "SELECT sum(n) FROM app.agg" 3000
CLUSTER_INCR=$(next_incremental "$SRC" || true)
[[ "$CLUSTER_INCR" == "${FULL%/full}"/incr-* ]] &&
	pass "the first replica goes on with the incrementals of the same folder ($CLUSTER_INCR)" ||
	fail "the first replica goes on with the incrementals of the same folder ($CLUSTER_INCR)"
check "and lists it in the bucket" eventually 30 listed "$CLUSTER_INCR"
check "the second replica says it takes no backup" wait_log "$REPLICA" 'backups are taken by the first replica' 5
grep -q 'backup: started' <<<"$(logs "$REPLICA")" &&
	fail "and takes none" || pass "and takes none"
SRC_SUM=$(query "$SRC" "SELECT sum(id) FROM app.t")

echo "== restore of the cluster's backup into a standalone service"
CDST="$PREFIX-cdst"
# shellcheck disable=SC2046
start "$CDST" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e "CLICKHOUSE_RESTORE_BACKUP=$CLUSTER_INCR"
# A restore lasts as long as the data is large; a deployment whose health
# check fails all that time is stopped.
wait_healthy "$CDST" && ! grep -q 'restore: finished\|restore: failed' <<<"$(logs "$CDST")" &&
	pass "/health answers 200 while the restore runs" || fail "/health answers 200 while the restore runs"
check "the restore finishes" wait_log "$CDST" 'restore: finished'
# A server told to stop waits for open connections, the wrapper's idle ones
# included: that made a restore of seconds last half a minute.
RESTORE_SECONDS=$(logs "$CDST" | grep 'restore: finished' | sed -E 's/.*"seconds":([0-9]+).*/\1/')
[ "${RESTORE_SECONDS:-99}" -lt 25 ] &&
	pass "its server stops without waiting for a connection of the wrapper (${RESTORE_SECONDS}s in all)" ||
	fail "its server stops without waiting for a connection of the wrapper (${RESTORE_SECONDS}s in all)"
check "/health answers 200" wait_healthy "$CDST"
is "every row of the cluster is there" "$(query "$CDST" "SELECT count() FROM app.t")" "60000"
is "the rows are the same" "$(query "$CDST" "SELECT sum(id) FROM app.t")" "$SRC_SUM"
is "the databases are plain ones" "$(database_engines "$CDST")" "Atomic,Atomic,Atomic"
is "ReplicatedMergeTree came back as MergeTree" "$(engine_of "$CDST" app t)" "MergeTree"
is "ReplicatedSummingMergeTree as SummingMergeTree" "$(engine_of "$CDST" app agg)" "SummingMergeTree"
is "a database made in the cluster has its rows" "$(query "$CDST" "SELECT count() FROM made_here.r")" "40"
is "nothing is replicated" "$(query "$CDST" "SELECT count() FROM system.replicas")" "0"
is "the view answers" "$(query "$CDST" "SELECT n FROM app.v")" "60000"
is "the SQL function is there" "$(query "$CDST" "SELECT plus_one(1)")" "2"
check "the user and its grant are there" \
	docker exec "$CDST" clickhouse-client --host localhost --user reader --password reader-password --query "SELECT count() FROM app.t"
query "$CDST" "INSERT INTO app.t SELECT number + 200000, 'restored' FROM numbers(10)"
is "it takes writes" "$(query "$CDST" "SELECT count() FROM app.t")" "60010"
is "the materialized view takes the new rows" "$(query "$CDST" "SELECT sum(n) FROM app.agg")" "3010"
check "the Keeper of the restore left no file on the volume" docker exec "$CDST" test ! -e /var/lib/clickhouse/railway-restore-keeper
check "nor its configuration" docker exec "$CDST" test ! -e /etc/clickhouse-server/config.d/railway-restore-pass.xml
docker exec "$CDST" bash -c 'exec 3<>/dev/tcp/127.0.0.1/9181' 2>/dev/null &&
	fail "no Keeper is left running" || pass "no Keeper is left running"
docker restart -t 60 "$CDST" >/dev/null
check "/health answers 200 after a restart" wait_healthy "$CDST"
check "the restore is not run again" wait_log "$CDST" 'restore: already done'
is "no row is doubled" "$(query "$CDST" "SELECT count() FROM app.t")" "60010"

echo "== the restored service becomes a cluster of its own"
KEEPER2="$PREFIX-keeper2"
keeper "$KEEPER2"
check "its Keeper answers" wait_healthy "$KEEPER2"
docker stop -t 60 "$CDST" >/dev/null
docker rm "$CDST" >/dev/null
# shellcheck disable=SC2046
start "$CDST" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e "CLICKHOUSE_RESTORE_BACKUP=$CLUSTER_INCR" \
	$(replication_env "$KEEPER2" "$CDST")
check "/health answers 200" wait_healthy "$CDST"
is "its table is replicated" "$(engine_of "$CDST" app t)" "ReplicatedMergeTree"
is "every row is still there" "$(query "$CDST" "SELECT count() FROM app.t")" "60010"
is "no table is read-only" "$(query "$CDST" "SELECT countIf(is_readonly) FROM system.replicas")" "0"
check "the log says a replica restores nothing" wait_log "$CDST" 'a restore is for a standalone service' 5

echo "== the cluster backs up to another folder"
docker stop -t 60 "$SRC" >/dev/null
docker rm "$SRC" >/dev/null
# shellcheck disable=SC2046
start "$SRC" $(bucket_env CLICKHOUSE_BACKUP_) $(replication_env "$KEEPER" "$SRC") \
	-e CLICKHOUSE_BACKUP_PATH=/cluster -e CLICKHOUSE_BACKUP_INCREMENTAL_EVERY=off
check "/health answers 200" wait_healthy "$SRC"
check "the new folder starts with a full backup" wait_log "$SRC" '"kind":"full".*backup: finished\|backup: finished.*"kind":"full"'
CLUSTER_FULL=$(finished "$SRC" full)
objects "cluster/$CLUSTER_FULL/" | grep -q '^data/app/t/' && pass "it is in that folder ($CLUSTER_FULL)" || fail "it is in that folder ($CLUSTER_FULL)"
check "with a list of backups of its own" eventually 30 listed "$CLUSTER_FULL" cluster
# From system, only what the user created: a replica has tables about Keeper
# there that a standalone server cannot create.
OF_THE_SERVER=$(objects "cluster/$CLUSTER_FULL/" | grep '/system/' |
	grep -v '/system/\(users\|roles\|settings_profiles\|row_policies\|quotas\|functions\)[/.]' | head -3 | paste -sd' ' - || true)
is "from system it has only what the user created" "$OF_THE_SERVER" ""
CFULL="$PREFIX-cfull"
# shellcheck disable=SC2046
start "$CFULL" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e CLICKHOUSE_RESTORE_FROM_PATH=/cluster \
	-e "CLICKHOUSE_RESTORE_BACKUP=$CLUSTER_FULL"
check "a standalone service restores it" wait_log "$CFULL" 'restore: finished'
check "/health answers 200" wait_healthy "$CFULL"
is "every row of the cluster is there" "$(query "$CFULL" "SELECT count() FROM app.t")" "60000"
is "the tables are plain ones" "$(engine_of "$CFULL" app t),$(engine_of "$CFULL" made_here r)" "MergeTree,MergeTree"
check "the user and its grant are there" \
	docker exec "$CFULL" clickhouse-client --host localhost --user reader --password reader-password --query "SELECT count() FROM app.t"

echo "== backups older than the retention are removed"
KEEP="$PREFIX-keep"
# A full backup every 15 s kept for 40 s: the first one is out of reach once a
# later full backup is 40 s old, about a minute in.
# shellcheck disable=SC2046
start "$KEEP" $(bucket_env CLICKHOUSE_BACKUP_) -e CLICKHOUSE_BACKUP_PATH=/keep \
	-e CLICKHOUSE_BACKUP_FULL_EVERY=15s -e CLICKHOUSE_BACKUP_INCREMENTAL_EVERY=6s \
	-e CLICKHOUSE_BACKUP_RETENTION=40s
check "/health answers 200" wait_healthy "$KEEP"
query "$KEEP" "CREATE TABLE default.k (id UInt64) ENGINE = MergeTree ORDER BY id"
query "$KEEP" "INSERT INTO default.k SELECT number FROM numbers(3000)"
check "the first full backup is taken" wait_log "$KEEP" '"kind":"full".*backup: finished\|backup: finished.*"kind":"full"'
FIRST=$(logs "$KEEP" | grep 'backup: finished' | grep '"kind":"full"' | head -1 | sed -E 's/.*"backup":"([^"]+)".*/\1/')
check "it is in the list of backups" eventually 30 listed "$FIRST" keep
check "the log says backups were removed" wait_log "$KEEP" 'backup: expired' 150
# Stopped, so that what the bucket holds stays put for the checks below.
docker stop -t 60 "$KEEP" >/dev/null
is "the files of the first full backup are gone from the bucket" "$(objects "keep/${FIRST%/full}/" | wc -l | tr -d ' ')" "0"
listed "$FIRST" keep && fail "the list of backups no longer names it" || pass "the list of backups no longer names it"
LAST=$(finished "$KEEP" full)
check "the newest full backup is still listed ($LAST)" listed "$LAST" keep
KEPT=$(docker run --rm --label "$LABEL" --network "$NET" \
	-e "MC_HOST_m=http://$S3_KEY:$S3_SECRET@$MINIO:9000" quay.io/minio/mc:latest \
	cat "m/$BUCKET/keep/backups.json" 2>/dev/null)
FLOOR_NAME=$(sed -E 's/^\{"backups":\[\{"name":"([^"]+)".*/\1/' <<<"$KEPT")
FLOOR_AT=$(sed -E 's/^\{"backups":\[\{"name":"[^"]+","takenAt":"([^"]+)".*/\1/' <<<"$KEPT")
[[ "$FLOOR_NAME" == */full && "$FLOOR_NAME" > "$FIRST" ]] &&
	pass "the list starts at a later full backup ($FLOOR_NAME)" || fail "the list starts at a later full backup ($FLOOR_NAME)"
OLDEST_FOLDER=$(objects "keep/" | cut -d/ -f1 | grep -v '^backups.json$' | sort -u | head -1)
is "no folder older than the first one listed is left" "$OLDEST_FOLDER" "${FLOOR_NAME%/full}"
AT_FLOOR="$PREFIX-at-floor"
# shellcheck disable=SC2046
start "$AT_FLOOR" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e CLICKHOUSE_RESTORE_FROM_PATH=/keep \
	-e "CLICKHOUSE_RECOVERY_TARGET_TIME=$FLOOR_AT"
check "a restore to the first moment listed finishes" wait_log "$AT_FLOOR" 'restore: finished'
check "/health answers 200" wait_healthy "$AT_FLOOR"
is "from that backup" "$(restored_from "$AT_FLOOR")" "$FLOOR_NAME"
is "with its rows" "$(query "$AT_FLOOR" "SELECT count() FROM default.k")" "3000"
GONE="$PREFIX-gone"
# shellcheck disable=SC2046
start "$GONE" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e CLICKHOUSE_RESTORE_FROM_PATH=/keep \
	-e "CLICKHOUSE_RECOVERY_TARGET_TIME=$(moment_of "$FIRST")"
check "a restore to the moment of the removed backup fails" wait_log "$GONE" 'restore: failed'
check "and the container stops" eventually 30 stopped_with_error "$GONE"

echo
if [ "$FAILURES" -eq 0 ]; then
	echo "all checks passed"
else
	echo "$FAILURES check(s) failed"
	exit 1
fi
