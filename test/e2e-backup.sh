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
	docker ps -aq --filter "label=$LABEL" | xargs -r docker rm -f >/dev/null 2>&1 || true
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

start() { # start <name> [docker run args...]
	local name=$1
	shift
	docker volume create --label "$LABEL" "$name-data" >/dev/null
	docker run -d --label "$LABEL" --name "$name" --network "$NET" --ulimit nofile=262144:262144 \
		-v "$name-data:/var/lib/clickhouse" -e "CLICKHOUSE_PASSWORD=$PASSWORD" \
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
# shellcheck disable=SC2046
start "$SRC" $(bucket_env CLICKHOUSE_BACKUP_) \
	-e CLICKHOUSE_BACKUP_FULL_EVERY=1h -e CLICKHOUSE_BACKUP_INCREMENTAL_EVERY=8s
check "/health answers 200" wait_healthy "$SRC"
query "$SRC" "CREATE DATABASE app"
query "$SRC" "CREATE TABLE app.t (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
query "$SRC" "INSERT INTO app.t SELECT number, toString(number) FROM numbers(50000)"
query "$SRC" "CREATE VIEW app.v AS SELECT count() AS n FROM app.t"
query "$SRC" "CREATE USER reader IDENTIFIED BY 'reader-password'"
query "$SRC" "GRANT SELECT ON app.* TO reader"
query "$SRC" "CREATE FUNCTION plus_one AS x -> x + 1"
check "a full backup is taken without being asked" wait_log "$SRC" '"kind":"full".*backup: finished\|backup: finished.*"kind":"full"'
FULL=$(finished "$SRC" full)
[[ "$FULL" =~ ^[0-9]{8}T[0-9]{6}Z/full$ ]] && pass "it is named <time>/full ($FULL)" || fail "it is named <time>/full ($FULL)"
objects "clickhouse/$FULL/" | grep -qx '.backup' && pass "its manifest is in the bucket" || fail "its manifest is in the bucket"
objects "clickhouse/$FULL/" | grep -q '^data/app/t/' && pass "the table's parts are in the bucket" || fail "the table's parts are in the bucket"
objects "clickhouse/$FULL/" | grep -q '^data/system/.*_log/' &&
	fail "the server's log tables are left out" || pass "the server's log tables are left out"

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
check "/health answers 200" wait_healthy "$DST"
check "the restore finishes" wait_log "$DST" 'restore: finished'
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
check "/health answers 200" wait_healthy "$OLD"
check "the restore finishes" wait_log "$OLD" 'restore: finished'
[ "$(query "$OLD" "SELECT count() FROM app.t")" = "50000" ] && pass "it has the rows of that moment" || fail "it has the rows of that moment"

echo "== restore, then back up to the same bucket under another folder"
BOTH="$PREFIX-both"
# shellcheck disable=SC2046
start "$BOTH" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e "CLICKHOUSE_RESTORE_BACKUP=$FULL" \
	$(bucket_env CLICKHOUSE_BACKUP_) -e CLICKHOUSE_BACKUP_PATH=/restored/ch/
check "/health answers 200" wait_healthy "$BOTH"
check "the restore finishes" wait_log "$BOTH" 'restore: finished'
check "a full backup of the restored service follows" wait_log "$BOTH" 'backup: finished'
[[ "$(logs "$BOTH" | grep -o 'restore: finished\|backup: started' | head -2 | tr '\n' ' ')" == "restore: finished backup: started " ]] &&
	pass "the backup starts after the restore" || fail "the backup starts after the restore"
objects "restored/ch/$(finished "$BOTH" full)/" | grep -q '^data/app/t/' &&
	pass "it goes to its own folder" || fail "it goes to its own folder"

echo "== a backup that does not exist"
MISSING="$PREFIX-missing"
# shellcheck disable=SC2046
start "$MISSING" $(bucket_env CLICKHOUSE_RESTORE_FROM_) -e CLICKHOUSE_RESTORE_BACKUP=19700101T000000Z/full
check "/health answers 200" wait_healthy "$MISSING"
check "the log says the restore failed" wait_log "$MISSING" 'restore: failed'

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

echo
if [ "$FAILURES" -eq 0 ]; then
	echo "all checks passed"
else
	echo "$FAILURES check(s) failed"
	exit 1
fi
