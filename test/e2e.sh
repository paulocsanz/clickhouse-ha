#!/usr/bin/env bash
# End-to-end test of the ClickHouse wrapper image, standalone mode.
#
#   test/e2e.sh                 build the image, then run every scenario
#   IMAGE=<tag> test/e2e.sh     run against an image that is already built
#   CLICKHOUSE_VERSION=26.8     upstream version to build on
#
# Every container and volume carries the label and name prefix below and is
# removed on exit. Nothing else on the Docker host is touched.
set -euo pipefail

cd "$(dirname "$0")/.."

PREFIX="chw-e2e-$$"
LABEL="clickhouse-wrapper-e2e=$$"
PASSWORD="e2e-first-password"
ROTATED="e2e-second-password"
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
		-v "$volume:/var/lib/clickhouse" "$@" "$IMAGE" >/dev/null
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

query() { # query <container> <password> <sql>
	docker exec "$1" clickhouse-client --user default --password "$2" --query "$3"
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
check "a wrong password is refused" bash -c "! docker exec $A clickhouse-client --user default --password wrong --query 'SELECT 1'"
check "an empty password is refused" bash -c "! docker exec $A clickhouse-client --user default --password '' --query 'SELECT 1'"
[ "$(query "$A" "$PASSWORD" "EXISTS DATABASE app")" = "1" ] && pass "CLICKHOUSE_DB is created" || fail "CLICKHOUSE_DB is created"
query "$A" "$PASSWORD" "CREATE TABLE app.t (id UInt64) ENGINE = MergeTree ORDER BY id"
query "$A" "$PASSWORD" "INSERT INTO app.t SELECT number FROM numbers(1000)"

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
	docker exec "$A" clickhouse-client --secure --port 9440 --host localhost \
	--accept-invalid-certificate --user default --password "$PASSWORD" --query "SELECT 1"
check "the server key is not world-readable" \
	bash -c "[ \"\$(docker exec $A stat -c %a $TLS/server.key)\" = 600 ]"
# With CLICKHOUSE_HOST set, as the template sets it, the client goes to that
# host and tries TLS first.
[ "$(docker exec -e CLICKHOUSE_HOST=clickhouse.railway.internal "$A" clickhouse-client \
	--user default --password "$PASSWORD" --query "SELECT 1")" = "1" ] &&
	! docker logs "$A" 2>&1 | grep -q 'alert unknown ca' &&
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
check "the old password is refused" bash -c "! docker exec $B clickhouse-client --user default --password $PASSWORD --query 'SELECT 1'"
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
[ "$(fingerprint "$C" server.crt)" = "$CERT_B" ] && pass "the server certificate is reused" || fail "the server certificate is reused"

echo "== TLS off"
docker volume create --label "$LABEL" "$PREFIX-plain" >/dev/null
start "$PREFIX-d" "$PREFIX-plain" -e "CLICKHOUSE_PASSWORD=$PASSWORD" -e CLICKHOUSE_TLS_ENABLED=false
D="$PREFIX-d"
check "/health answers 200" wait_healthy "$D"
check "no TLS listener is opened" bash -c "! docker exec $D wget -qO- --no-check-certificate https://localhost:8443/ping"

echo "== the operator's own XML"
docker volume create --label "$LABEL" "$PREFIX-extra" >/dev/null
start "$PREFIX-e" "$PREFIX-extra" -e "CLICKHOUSE_PASSWORD=$PASSWORD" \
	-e 'CLICKHOUSE_EXTRA_CONFIG_XML=<clickhouse><max_table_size_to_drop>12345</max_table_size_to_drop><logger><console>0</console></logger></clickhouse>' \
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

echo
if [ "$FAILURES" -eq 0 ]; then
	echo "all scenarios passed"
else
	echo "$FAILURES check(s) failed"
	exit 1
fi
