#!/usr/bin/env bash
# End-to-end test of the ClickHouse wrapper image, standalone mode.
#
#   test/e2e.sh                 build the image, then run every scenario
#   IMAGE=<tag> test/e2e.sh     run against an image that is already built
#   CLICKHOUSE_VERSION=26.8     upstream version to build on
#   ADMIN_USER=railway          the user the servers are made with (CLICKHOUSE_USER); default without it
#
# Every container and volume carries the label and name prefix below and is
# removed on exit. Nothing else on the Docker host is touched.
set -euo pipefail

cd "$(dirname "$0")/.."

PREFIX="chw-e2e-$$"
LABEL="clickhouse-wrapper-e2e=$$"
PASSWORD="e2e-first-password"
ROTATED="e2e-second-password"
ADMIN="${ADMIN_USER:-default}"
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

start() { # start <name> <volume> [docker run args...]
	local name=$1 volume=$2
	shift 2
	docker run -d --label "$LABEL" --name "$name" --ulimit nofile=262144:262144 \
		-v "$volume:/var/lib/clickhouse" ${ADMIN_USER:+-e "CLICKHOUSE_USER=$ADMIN_USER"} "$@" "$IMAGE" >/dev/null
}

http_status() { # http_status <container> <url>
	docker exec "$1" wget -qO /dev/null -S "$2" 2>&1 | awk '/^  HTTP\//{code=$2} END{print code}'
}

wait_healthy() { # wait_healthy <container>
	for _ in $(seq 1 90); do
		[ "$(http_status "$1" http://127.0.0.1:8080/health)" = "200" ] && return 0
		sleep 1
	done
	return 1
}

# Every client call unsets CLICKHOUSE_USER and CLICKHOUSE_PASSWORD first: the
# client of 23.3 takes both from the container's variables over its own --user
# and --password, so a wrong password, or another user, would log in as the
# configured user.
query() { # query <container> <password> <sql>
	docker exec "$1" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --user $ADMIN --password "$2" --query "$3"
}

ttl_days() { # ttl_days <container> <password> <system table>: the days of its TTL, empty without one
	query "$1" "$2" "SELECT extract(create_table_query, 'TTL \\w+ \\+ toIntervalDay\\((\\d+)\\)') FROM system.tables WHERE database = 'system' AND name = '$3'"
}

# The log tables upstream writes differ by release: text_log from 24.8 (before,
# it ships commented out), error_log from 24.7 (the release that added it).
release() { # release <container> <password>: 2508 for 25.8.33.6
	query "$1" "$2" "SELECT toUInt32(splitByChar('.', version())[1]) * 100 + toUInt32(splitByChar('.', version())[2])"
}

# The upstream entrypoint of a few releases (23.3.22, 23.12.6, 24.1.8) takes a
# fresh volume for one that holds a database and creates no CLICKHOUSE_DB: its
# own inverted check, there without the wrapper too. The suite then makes the
# database itself, as an owner of such a server had to.
upstream_skips_init() { # upstream_skips_init <container>: at its first start on a fresh volume
	# grep -c reads the whole log: with pipefail, grep -q would end the pipe early and fail it.
	[ "$(docker logs "$1" 2>&1 | grep -c 'appears to contain a database; Skipping initialization')" != 0 ]
}

reads_as() { # reads_as <container> <user> <password>: the rows of app.t that user sees
	docker exec "$1" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --user "$2" --password "$3" --query "SELECT count() FROM app.t" 2>/dev/null
}

fingerprint() { # fingerprint <container> <file>
	docker exec "$1" openssl x509 -noout -fingerprint -sha256 -in "/var/lib/clickhouse/railway-tls/$2"
}

echo "== no password"
output=$(docker run --rm --label "$LABEL" "$IMAGE" 2>&1) && status=0 || status=$?
[ "$status" -ne 0 ] && pass "the container exits with a failure" || fail "the container exits with a failure"
grep -q "CLICKHOUSE_PASSWORD must be set" <<<"$output" && pass "the log says what is missing" || fail "the log says what is missing"

echo "== another program"
check "clickhouse-client runs without starting a server" \
	docker run --rm --label "$LABEL" "$IMAGE" clickhouse-client --version

echo "== first boot"
VOLUME="$PREFIX-data"
docker volume create --label "$LABEL" "$VOLUME" >/dev/null
start "$PREFIX-a" "$VOLUME" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_DB=app \
	-e RAILWAY_PRIVATE_DOMAIN=clickhouse.railway.internal --hostname clickhouse.railway.internal
A="$PREFIX-a"
check "/health answers 200" wait_healthy "$A"
[ "$(docker exec "$A" wget -qO- http://127.0.0.1:8080/role)" = '{"role":"primary"}' ] &&
	pass "/role answers primary" || fail "/role answers primary"
[ "$(query "$A" "$PASSWORD" "SELECT 1")" = "1" ] && pass "the password works" || fail "the password works"
check "a wrong password is refused" bash -c "! docker exec $A env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --user $ADMIN --password wrong --query 'SELECT 1'"
check "an empty password is refused" bash -c "! docker exec $A env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --user $ADMIN --password '' --query 'SELECT 1'"
if upstream_skips_init "$A"; then
	query "$A" "$PASSWORD" "CREATE DATABASE app" &&
		pass "upstream's entrypoint of this release makes no CLICKHOUSE_DB on a fresh volume: made by hand" ||
		fail "upstream's entrypoint of this release makes no CLICKHOUSE_DB on a fresh volume: made by hand"
else
	[ "$(query "$A" "$PASSWORD" "EXISTS DATABASE app")" = "1" ] && pass "CLICKHOUSE_DB is created" || fail "CLICKHOUSE_DB is created"
fi
query "$A" "$PASSWORD" "CREATE TABLE app.t (id UInt64) ENGINE = MergeTree ORDER BY id"
# Railway's server makes a database replicated only where the configuration names a cluster for it.
query "$A" "$PASSWORD" "CREATE DATABASE made_later"
[ "$(query "$A" "$PASSWORD" "SELECT engine FROM system.databases WHERE name = 'made_later'")" = "Atomic" ] &&
	pass "a database made later is Atomic, as on the official server" || fail "a database made later is Atomic, as on the official server"
query "$A" "$PASSWORD" "DROP DATABASE made_later" && pass "and is dropped" || fail "and is dropped"
query "$A" "$PASSWORD" "INSERT INTO app.t SELECT number FROM numbers(1000)"
query "$A" "$PASSWORD" "CREATE USER reader IDENTIFIED BY 'reader-pass-1'" &&
	query "$A" "$PASSWORD" "GRANT SELECT ON app.* TO reader" &&
	pass "the configured user can make users" || fail "the configured user can make users"
[ "$(reads_as "$A" reader reader-pass-1)" = "1000" ] && pass "and the new user reads what it was granted" || fail "and the new user reads what it was granted"

echo "== logs"
logs=$(docker logs "$A" 2>&1)
grep -q '"level":"info","logger":"Application","message":"Starting ClickHouse' <<<"$logs" &&
	pass "server lines reach the container log as level and message" ||
	fail "server lines reach the container log as level and message"
check "the server writes no log file in the container" \
	bash -c "! docker exec $A sh -c 'ls /var/log/clickhouse-server/*.log'"
grep -q '"level":"debug"' <<<"$logs" &&
	fail "the server logs at information, not trace" || pass "the server logs at information, not trace"
grep -q 'Address already in use' <<<"$logs" &&
	fail "no listen address is bound twice" || pass "no listen address is bound twice"

echo "== TLS"
TLS=/var/lib/clickhouse/railway-tls
check "HTTPS on 8443 verifies against the CA on the volume" \
	docker exec "$A" wget -qO- --ca-certificate="$TLS/ca.crt" https://localhost:8443/ping
check "the certificate covers the private domain" \
	bash -c "docker exec $A openssl x509 -noout -ext subjectAltName -in $TLS/server.crt | grep -q 'DNS:clickhouse.railway.internal'"
check "the native TLS port takes queries" \
	docker exec "$A" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --secure --port 9440 --host localhost \
	--accept-invalid-certificate --user $ADMIN --password "$PASSWORD" --query "SELECT 1"
check "the server key is not world-readable" \
	bash -c "[ \"\$(docker exec $A stat -c %a $TLS/server.key)\" = 600 ]"
# With CLICKHOUSE_HOST set, as the template sets it, the client goes to that
# host and tries TLS first.
[ "$(docker exec -e CLICKHOUSE_HOST=clickhouse.railway.internal "$A" env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client \
	--user $ADMIN --password "$PASSWORD" --query "SELECT 1")" = "1" ] &&
	[ "$(docker logs "$A" 2>&1 | grep -c 'alert unknown ca')" = 0 ] &&
	pass "clickhouse-client in the container trusts the certificate" ||
	fail "clickhouse-client in the container trusts the certificate"
CA_BEFORE=$(fingerprint "$A" ca.crt)
CERT_BEFORE=$(fingerprint "$A" server.crt)

echo "== graceful stop"
docker stop -t 60 "$A" >/dev/null
[ "$(docker inspect -f '{{.State.ExitCode}}' "$A")" = "0" ] && pass "SIGTERM ends the container with exit 0" || fail "SIGTERM ends the container with exit 0"
docker rm "$A" >/dev/null

echo "== second boot, same volume, new password, new domain"
start "$PREFIX-b" "$VOLUME" -e "CLICKHOUSE_PASSWORD=$ROTATED" \
	-e RAILWAY_PRIVATE_DOMAIN=clickhouse.railway.internal -e RAILWAY_TCP_PROXY_DOMAIN=proxy.example.test
B="$PREFIX-b"
check "/health answers 200" wait_healthy "$B"
[ "$(query "$B" "$ROTATED" "SELECT count() FROM app.t")" = "1000" ] && pass "data survives, the new password works" || fail "data survives, the new password works"
check "the old password is refused" bash -c "! docker exec $B env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --user $ADMIN --password $PASSWORD --query 'SELECT 1'"
[ "$(fingerprint "$B" ca.crt)" = "$CA_BEFORE" ] && pass "the CA is kept" || fail "the CA is kept"
[ "$(fingerprint "$B" server.crt)" != "$CERT_BEFORE" ] && pass "a new domain reissues the server certificate" || fail "a new domain reissues the server certificate"
check "the reissued certificate covers the proxy domain and still verifies" \
	bash -c "docker exec $B openssl x509 -noout -ext subjectAltName -in $TLS/server.crt | grep -q 'DNS:proxy.example.test' && docker exec $B wget -qO- --ca-certificate=$TLS/ca.crt https://localhost:8443/ping"
CERT_B=$(fingerprint "$B" server.crt)

echo "== the server dies on its own"
docker exec "$B" bash -c 'kill -9 "$(pgrep -x clickhouse-serv | head -1)"'
for _ in $(seq 1 30); do
	[ "$(docker inspect -f '{{.State.Running}}' "$B")" = "false" ] && break
	sleep 1
done
code=$(docker inspect -f '{{.State.ExitCode}}' "$B")
[ "$(docker inspect -f '{{.State.Running}}' "$B")" = "false" ] && [ "$code" != "0" ] &&
	pass "the container exits with a failure ($code)" || fail "the container exits with a failure ($code)"
docker rm "$B" >/dev/null

echo "== third boot, nothing changed"
start "$PREFIX-c" "$VOLUME" -e "CLICKHOUSE_PASSWORD=$ROTATED" \
	-e RAILWAY_PRIVATE_DOMAIN=clickhouse.railway.internal -e RAILWAY_TCP_PROXY_DOMAIN=proxy.example.test
C="$PREFIX-c"
check "/health answers 200 after a kill -9" wait_healthy "$C"
[ "$(query "$C" "$ROTATED" "SELECT count() FROM app.t")" = "1000" ] && pass "data survives the kill" || fail "data survives the kill"
[ "$(reads_as "$C" reader reader-pass-1)" = "1000" ] && pass "so does the user made with SQL" || fail "so does the user made with SQL"
[ "$(fingerprint "$C" server.crt)" = "$CERT_B" ] && pass "the server certificate is reused" || fail "the server certificate is reused"

echo "== TLS off"
docker volume create --label "$LABEL" "$PREFIX-plain" >/dev/null
start "$PREFIX-d" "$PREFIX-plain" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_TLS_ENABLED=false \
	-e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=0
D="$PREFIX-d"
check "/health answers 200" wait_healthy "$D"
check "no TLS listener is opened" bash -c "! docker exec $D wget -qO- --no-check-certificate https://localhost:8443/ping"

echo "== retention of the system log tables"
query "$D" "$PASSWORD" "SYSTEM FLUSH LOGS"
# Upstream's own config.xml with the comments out: what it declares for a log
# table differs between versions (26.10 moved most of it into the server).
upstream_declares() { # upstream_declares <container> <log table> <text>
	docker exec "$1" cat /etc/clickhouse-server/config.xml | python3 -c '
import re, sys
xml = re.sub(r"<!--.*?-->", "", sys.stdin.read(), flags=re.S)
table = re.search(r"<%s>(.*?)</%s>" % (sys.argv[1], sys.argv[1]), xml, re.S)
sys.exit(0 if table and sys.argv[2] in table.group(1) else 1)' "$2" "$3"
}
# The one table that may go without: where upstream defines it by its engine
# (up to 26.9), the server refuses a TTL next to it.
upstream_declares "$D" opentelemetry_span_log "<engine>" && without="opentelemetry_span_log" || without=""
[ "$(query "$D" "$PASSWORD" "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.tables WHERE database = 'system' AND engine = 'MergeTree' AND name LIKE '%\\_log' AND create_table_query NOT LIKE '% TTL %' ORDER BY name)")" = "$without" ] &&
	pass "every log table has a retention, but the one upstream defines by its engine" ||
	fail "every log table has a retention, but the one upstream defines by its engine"
[ "$(ttl_days "$D" "$PASSWORD" query_log)" = "7" ] && [ "$(ttl_days "$D" "$PASSWORD" asynchronous_metric_log)" = "7" ] &&
	pass "it is seven days unless set" || fail "it is seven days unless set"
[ "$(ttl_days "$D" "$PASSWORD" asynchronous_insert_log)" = "3" ] &&
	pass "a table upstream keeps for fewer days keeps upstream's" || fail "a table upstream keeps for fewer days keeps upstream's"
query "$D" "$PASSWORD" "INSERT INTO system.query_log (event_date, event_time, query) VALUES (today() - 8, now() - INTERVAL 8 DAY, 'e2e-old'), (today() - 6, now() - INTERVAL 6 DAY, 'e2e-recent')"
query "$D" "$PASSWORD" "OPTIMIZE TABLE system.query_log FINAL"
[ "$(query "$D" "$PASSWORD" "SELECT arrayStringConcat(groupArray(query), ',') FROM system.query_log WHERE query IN ('e2e-old', 'e2e-recent')")" = "e2e-recent" ] &&
	pass "a row older than the retention is gone, a newer one stays" || fail "a row older than the retention is gone, a newer one stays"
HEAVIEST=5
[ "$(release "$D" "$PASSWORD")" -lt 2408 ] && HEAVIEST=4
[ "$(query "$D" "$PASSWORD" "SELECT count() FROM system.tables WHERE database = 'system' AND name IN ('text_log', 'trace_log', 'processors_profile_log', 'metric_log', 'asynchronous_metric_log')")" = "$HEAVIEST" ] &&
	pass "no log table is switched off, the heaviest $HEAVIEST upstream writes included" ||
	fail "no log table is switched off, the heaviest $HEAVIEST upstream writes included"
# 24.2 to 24.4 log one error of their own at every start, about cgroups.
docker logs "$D" 2>&1 | grep 'Failed to flush system log\|"level":"error"' | grep -vq 'cgroup memory observer' &&
	fail "the server logs no error over it" || pass "the server logs no error over it"
# The same server was started with CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=0. Asked
# last: the refusal is an error in its log.
check "user management the operator turned off stays off" bash -c \
	"docker exec $D env -u CLICKHOUSE_USER -u CLICKHOUSE_PASSWORD clickhouse-client --user $ADMIN --password $PASSWORD --query \"CREATE USER nobody IDENTIFIED BY 'nobody-pass-1'\" 2>&1 | grep -q 'Not enough privileges'"

echo "== another retention on the same volume"
docker stop -t 60 "$D" >/dev/null
docker rm "$D" >/dev/null
start "$PREFIX-f" "$PREFIX-plain" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_TLS_ENABLED=false \
	-e CLICKHOUSE_LOG_RETENTION_DAYS=14
F="$PREFIX-f"
check "/health answers 200" wait_healthy "$F"
query "$F" "$PASSWORD" "SYSTEM FLUSH LOGS"
[ "$(ttl_days "$F" "$PASSWORD" query_log)" = "14" ] && pass "new rows go to a table with the new retention" || fail "new rows go to a table with the new retention"
[ "$(ttl_days "$F" "$PASSWORD" query_log_0)" = "7" ] && [ "$(query "$F" "$PASSWORD" "SELECT count() > 0 FROM system.query_log_0")" = "1" ] &&
	pass "the table from before is renamed, with its rows and its own retention" ||
	fail "the table from before is renamed, with its rows and its own retention"
docker stop -t 60 "$F" >/dev/null
docker rm "$F" >/dev/null
start "$PREFIX-g" "$PREFIX-plain" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_TLS_ENABLED=false \
	-e CLICKHOUSE_LOG_RETENTION_DAYS=0
G="$PREFIX-g"
check "/health answers 200 with the retention off" wait_healthy "$G"
query "$G" "$PASSWORD" "SYSTEM FLUSH LOGS"
check "no drop-in is written" bash -c "! docker exec $G test -e /etc/clickhouse-server/config.d/defaults.xml"
# Upstream's own configuration keeps processors_profile_log 30 days from 25.x; before, for ever.
UPSTREAM_DAYS=$(docker exec "$G" sed -n '/<processors_profile_log>/,/<\/processors_profile_log>/s/.*<ttl>.*INTERVAL \([0-9]*\) DAY.*/\1/p' /etc/clickhouse-server/config.xml)
[ -z "$(ttl_days "$G" "$PASSWORD" query_log)" ] && [ "$(ttl_days "$G" "$PASSWORD" processors_profile_log)" = "$UPSTREAM_DAYS" ] &&
	{ [ "$(release "$G" "$PASSWORD")" -lt 2408 ] || [ "$(query "$G" "$PASSWORD" "EXISTS TABLE system.text_log")" = "1" ]; } &&
	pass "the tables are upstream's: query_log kept forever, processors_profile_log as upstream ships it (${UPSTREAM_DAYS:-no} days), text_log written from 24.8" ||
	fail "the tables are upstream's: query_log kept forever, processors_profile_log as upstream ships it (${UPSTREAM_DAYS:-no} days), text_log written from 24.8"
output=$(docker run --rm --label "$LABEL" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_LOG_RETENTION_DAYS=7d "$IMAGE" 2>&1) && status=0 || status=$?
[ "$status" -ne 0 ] && grep -q "CLICKHOUSE_LOG_RETENTION_DAYS must be a whole number of days" <<<"$output" &&
	pass "a retention that is not a number of days stops the boot and says so" ||
	fail "a retention that is not a number of days stops the boot and says so"

echo "== the operator's own XML"
docker volume create --label "$LABEL" "$PREFIX-extra" >/dev/null
start "$PREFIX-e" "$PREFIX-extra" -e "CLICKHOUSE_PASSWORD=$PASSWORD" \
	-e 'CLICKHOUSE_EXTRA_CONFIG_XML=<clickhouse><max_table_size_to_drop>12345</max_table_size_to_drop><logger><console>0</console></logger><trace_log remove="remove"/><query_log><ttl>event_date + INTERVAL 30 DAY DELETE</ttl></query_log><part_log replace="replace"><engine>ENGINE = MergeTree PARTITION BY toYYYYMM(event_date) ORDER BY (event_date, event_time)</engine></part_log></clickhouse>' \
	-e 'CLICKHOUSE_EXTRA_USERS_XML=<clickhouse><profiles><default><max_threads>3</max_threads></default></profiles></clickhouse>'
E="$PREFIX-e"
check "/health answers 200" wait_healthy "$E"
[ "$(query "$E" "$PASSWORD" "SELECT value FROM system.server_settings WHERE name = 'max_table_size_to_drop'")" = "12345" ] &&
	pass "CLICKHOUSE_EXTRA_CONFIG_XML reaches the server" || fail "CLICKHOUSE_EXTRA_CONFIG_XML reaches the server"
[ "$(query "$E" "$PASSWORD" "SELECT value FROM system.settings WHERE name = 'max_threads'")" = "3" ] &&
	pass "CLICKHOUSE_EXTRA_USERS_XML reaches the users" || fail "CLICKHOUSE_EXTRA_USERS_XML reaches the users"
extra_logs=$(docker logs "$E" 2>&1)
grep -q '"logger":"Application","message":"Starting ClickHouse' <<<"$extra_logs" &&
	pass "what the wrapper sets wins over it (logs stay on the console)" ||
	fail "what the wrapper sets wins over it (logs stay on the console)"
query "$E" "$PASSWORD" "SYSTEM FLUSH LOGS"
[ "$(ttl_days "$E" "$PASSWORD" query_log)" = "30" ] && [ -z "$(ttl_days "$E" "$PASSWORD" part_log)" ] &&
	[ "$(query "$E" "$PASSWORD" "EXISTS TABLE system.part_log")$(query "$E" "$PASSWORD" "EXISTS TABLE system.trace_log")" = "10" ] &&
	pass "a log table it names is its own: its TTL, its engine, its removal" ||
	fail "a log table it names is its own: its TTL, its engine, its removal"
[ "$(ttl_days "$E" "$PASSWORD" metric_log)" = "7" ] &&
	{ [ "$(release "$E" "$PASSWORD")" -lt 2408 ] || [ "$(ttl_days "$E" "$PASSWORD" text_log)" = "7" ]; } &&
	pass "the log tables it does not name keep the retention" || fail "the log tables it does not name keep the retention"

echo "== the templates' own variables"
# The XML each template file declares, with the reference in it rendered as
# the platform renders it.
template_xml() { # template_xml <template file> <days>
	python3 - "$1" "$2" <<'PY'
import json, sys
services = json.load(open(sys.argv[1]))["services"].values()
xml = next(
    v["defaultValue"]
    for s in services
    for name, v in s["variables"].items()
    if name == "CLICKHOUSE_EXTRA_CONFIG_XML" and "<clickhouse>" in v["defaultValue"]
)
print(xml.replace("${{CLICKHOUSE_LOG_RETENTION_DAYS}}", sys.argv[2]), end="")
PY
}
for template in clickhouse clickhouse-ha; do
	T="$PREFIX-t-$template"
	docker volume create --label "$LABEL" "$T" >/dev/null
	start "$T" "$T" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_TLS_ENABLED=false \
		-e CLICKHOUSE_LOG_RETENTION_DAYS=7 -e "CLICKHOUSE_EXTRA_CONFIG_XML=$(template_xml "template/$template.json" 7)"
	check "$template.json: /health answers 200" wait_healthy "$T"
	query "$T" "$PASSWORD" "SELECT 1 FORMAT Null"
	query "$T" "$PASSWORD" "SYSTEM FLUSH LOGS"
	[ "$(query "$T" "$PASSWORD" "SELECT count() FROM system.tables WHERE database = 'system' AND name IN ('trace_log', 'text_log', 'metric_log', 'asynchronous_metric_log', 'processors_profile_log', 'query_metric_log', 'query_thread_log', 'query_views_log', 'asynchronous_insert_log', 'opentelemetry_span_log', 'background_schedule_pool_log')")" = "0" ] &&
		pass "$template.json: the eleven high-volume log tables are not written" ||
		fail "$template.json: the eleven high-volume log tables are not written"
	KEPT=777
	# A table the template's XML does not name: backup_log where upstream's
	# configuration declares it, crash_log before. 23.3 creates a log table at
	# its first row, not at the flush, and crash_log has none: nothing to read
	# there ("the log tables it does not name keep the retention" covers it).
	UNNAMED=backup_log
	docker exec "$T" grep -q '<backup_log>' /etc/clickhouse-server/config.xml || UNNAMED=crash_log
	[ "$(release "$T" "$PASSWORD")" -lt 2407 ] && KEPT=77
	[ "$(ttl_days "$T" "$PASSWORD" query_log)$(ttl_days "$T" "$PASSWORD" part_log)$(ttl_days "$T" "$PASSWORD" error_log)" = "$KEPT" ] &&
		{ [ "$(ttl_days "$T" "$PASSWORD" "$UNNAMED")" = "7" ] || [ "$(query "$T" "$PASSWORD" "EXISTS TABLE system.$UNNAMED")" = "0" ]; } &&
		pass "$template.json: the tables it keeps, named in the XML or not, hold the days" ||
		fail "$template.json: the tables it keeps, named in the XML or not, hold the days"
	docker rm -f "$T" >/dev/null
done

echo
if [ "$FAILURES" -eq 0 ]; then
	echo "all scenarios passed"
else
	echo "$FAILURES check(s) failed"
	exit 1
fi
