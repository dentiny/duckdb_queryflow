#!/usr/bin/env bash
# Functional tests of the live dashboard: feeds a DuckDB shell with the extension one statement at a time through a
# FIFO, and checks the HTTP endpoints of start_query_flow_ui() with curl while the queries run.
#
# Usage: test/http/query_flow_ui.sh [duckdb shell], build/release/duckdb by default
set -uo pipefail

DUCKDB=${1:-build/release/duckdb}
WORK=$(mktemp -d)
PORT=$((20000 + RANDOM % 20000))
BASE="http://127.0.0.1:$PORT"
FAILURES=0
SHELL_PID=
BACKGROUND=()

cleanup() {
	exec 3>&- 2>/dev/null
	for pid in "${BACKGROUND[@]}" $SHELL_PID; do
		kill "$pid" 2>/dev/null
	done
	rm -rf "$WORK"
}
trap cleanup EXIT

check() { # check <description> <command...>
	local description=$1
	shift
	if "$@"; then
		echo "ok   $description"
	else
		echo "FAIL $description"
		FAILURES=$((FAILURES + 1))
	fi
}

not() {
	! "$@"
}

# Runs one statement in the shell, without waiting for it
sql() {
	echo "$1" >&3
}

wait_until() { # wait_until <seconds> <command...>
	local deadline=$((SECONDS + $1))
	shift
	until "$@"; do
		if [ $SECONDS -ge $deadline ]; then
			return 1
		fi
		sleep 0.1
	done
}

http_status() {
	curl -s -o /dev/null -w '%{http_code}' "$@"
}

expect_status() { # expect_status <status> <curl arguments...>
	local expected=$1 actual
	shift
	actual=$(http_status "$@")
	if [ "$actual" != "$expected" ]; then
		echo "     got HTTP $actual instead of $expected"
		return 1
	fi
}

server_up() {
	[ "$(http_status --max-time 2 "$BASE/api/queries")" = 200 ]
}

server_down() {
	[ "$(http_status --max-time 2 "$BASE/api/queries")" = 000 ]
}

# Stops the background clients, quietly
stop_background() {
	kill "${BACKGROUND[@]}" 2>/dev/null
	wait "${BACKGROUND[@]}" 2>/dev/null
	BACKGROUND=()
}

# The id of the newest query listed by /api/queries whose SQL starts with the prefix and that has the status
query_id() { # query_id <sql prefix> <status>
	curl -s "$BASE/api/queries" | tr '{' '\n' | grep -F "\"query\":\"$1" | grep -F "\"status\":\"$2\"" | head -1 |
		sed -E 's/^"query_id":([0-9]+),.*/\1/'
}

has_query() { # has_query <sql prefix> <status>
	[ -n "$(query_id "$1" "$2")" ]
}

# The data of the events of a type a stream received
events() { # events <file> <type>
	grep -A1 "^event: $2\$" "$1" | grep '^data: ' | cut -c7-
}

# Whether the event streams writing to the files all began, possibly after refused attempts
streams_started() { # streams_started <file...>
	local file
	for file in "$@"; do
		grep -q 'retry: 1000$' "$file" 2>/dev/null || return 1
	done
}

# Whether a stream received an event of the type whose data begins with the prefix
has_event() { # has_event <file> <type> <data prefix>
	events "$1" "$2" | grep -qF "$3"
}

mkfifo "$WORK/in"
"$DUCKDB" <"$WORK/in" >"$WORK/out" 2>"$WORK/err" &
SHELL_PID=$!
exec 3>"$WORK/in"

echo "# starting the dashboard on $BASE with $DUCKDB"
sql "LOAD duckdb_query_flow;"
sql "CALL start_query_flow_ui(port := $PORT, include_sql := true);"
check "the server listens on 127.0.0.1:$PORT" wait_until 30 server_up
if ! server_up; then
	cat "$WORK/out" "$WORK/err"
	exit 1
fi

echo "# requests must name the server"
check "a foreign Host is refused" expect_status 403 -H 'Host: attacker.example' "$BASE/api/queries"
check "a DNS-rebound Host is refused" expect_status 403 -H "Host: attacker.example:$PORT" "$BASE/api/queries"
check "a Host on another port is refused" expect_status 403 -H "Host: 127.0.0.1:$((PORT + 1))" "$BASE/api/queries"
check "localhost is a valid Host" expect_status 200 -H "Host: localhost:$PORT" "$BASE/api/queries"
check "a foreign Origin is refused" expect_status 403 -H 'Origin: http://attacker.example' "$BASE/api/queries"
check "the event stream refuses a foreign Origin" expect_status 403 -H 'Origin: http://attacker.example' "$BASE/api/events"
check "a cross-site cancel is refused" expect_status 403 -X POST -H 'Origin: http://attacker.example' \
	"$BASE/api/queries/1/cancel"
check "the Origin of the page is accepted" expect_status 200 -H "Origin: http://127.0.0.1:$PORT" "$BASE/api/queries"
headers=$(curl -s -D - -o /dev/null "$BASE/")
check "the page restricts what it loads" grep -qi "^content-security-policy: default-src 'none'" <<<"$headers"
check "the page cannot be framed" grep -qi '^x-frame-options: DENY' <<<"$headers"
check "responses are not cached" grep -qi '^cache-control: no-store' <<<"$headers"
check "an unknown path is 404" expect_status 404 "$BASE/nope"
check "a query id that is not a number is 400" expect_status 400 "$BASE/api/queries/abc"
check "an unknown query is 404" expect_status 404 "$BASE/api/queries/999999"
check "cancelling an unknown query is 404" expect_status 404 -X POST "$BASE/api/queries/999999/cancel"

echo "# finished queries of every kind are listed and served"
sql "SET query_flow_sample_ms = 20;"
sql "SET query_flow_mode = 'tap';"
sql "CREATE TABLE t AS SELECT range AS i, range % 97 AS g FROM range(2000000);"
sql "SELECT g, count(*), sum(i) FROM t GROUP BY g ORDER BY g LIMIT 3;"
sql "SELECT count(*) FROM t a JOIN t b USING (i) WHERE a.g < 5;"
sql "WITH w AS (SELECT g, row_number() OVER (PARTITION BY g ORDER BY i DESC) AS rn FROM t) SELECT count(*) FROM w WHERE rn = 1;"
sql "SELECT error('ui failure');"
check "the join is listed as succeeded" wait_until 60 has_query "SELECT count(*) FROM t a JOIN" SUCCEEDED
check "the CTAS is listed as succeeded" has_query "CREATE TABLE t AS" SUCCEEDED
check "the aggregate is listed as succeeded" has_query "SELECT g, count(*), sum(i)" SUCCEEDED
check "the window is listed as succeeded" wait_until 30 has_query "WITH w AS" SUCCEEDED
check "the failing query is listed as failed" wait_until 30 has_query "SELECT error(" FAILED
id=$(query_id "SELECT count(*) FROM t a JOIN" SUCCEEDED)
curl -s "$BASE/api/queries/$id" >"$WORK/trace"
header=$(head -1 "$WORK/trace")
frame_count=$(sed -E 's/.*"frame_count":([0-9]+).*/\1/' <<<"$header")
check "the trace begins with the query line" grep -q "^{\"type\":\"query\",\"format\":\"duckdb-flow-v0\",\"query_id\":$id," <<<"$header"
check "the trace has one line per frame" test "$(wc -l <"$WORK/trace" | tr -d ' ')" = "$((frame_count + 1))"
check "the trace holds the tapped plan" grep -q '"tapped":true' <<<"$header"
check "the trace is served as JSON Lines" grep -qi '^content-type: application/x-ndjson' \
	<<<"$(curl -s -D - -o /dev/null "$BASE/api/queries/$id")"
check "the page embeds the history" grep -q "\"query_id\":$id," <<<"$(curl -s "$BASE/")"
check "cancelling a finished query is 409" expect_status 409 -X POST "$BASE/api/queries/$id/cancel"

echo "# concurrent event streams follow a query from its start to its end"
for n in 1 2 3; do
	curl -s -N --max-time 60 "$BASE/api/events" >"$WORK/events$n" &
	BACKGROUND+=($!)
done
check "three event streams are open at once" wait_until 10 streams_started "$WORK"/events{1,2,3}
sql "SELECT count(*) FROM range(400000000) r(i) WHERE hash(i) % 7 = 1;"
statuses=()
for n in $(seq 20); do
	http_status "$BASE/api/queries" >"$WORK/status$n" &
	statuses+=($!)
done
wait "${statuses[@]}"
check "concurrent requests are all answered" test "$(cat "$WORK"/status* | tr -d '\n')" = "$(printf '200%.0s' $(seq 20))"
check "the streamed query succeeds" wait_until 60 has_query "SELECT count(*) FROM range(400000000)" SUCCEEDED
id=$(query_id "SELECT count(*) FROM range(400000000)" SUCCEEDED)
for n in 1 2 3; do
	file="$WORK/events$n"
	check "stream $n received the end of the query" wait_until 10 has_event "$file" end \
		"{\"query_id\":$id,\"status\":\"SUCCEEDED\""
	check "stream $n announced the query" has_event "$file" query \
		"{\"type\":\"query\",\"format\":\"duckdb-flow-v0\",\"query_id\":$id,"
	check "stream $n received its frames" has_event "$file" frame "{\"type\":\"frame\",\"query_id\":$id,"
done
check "a stream tells the client how soon to reconnect" grep -q '^retry: 1000$' "$WORK/events1"
stop_background

echo "# a running query is followed again after reconnecting, and cancelled"
sql "SELECT count(*) FROM range(1000000000000) r(i) WHERE hash(i) % 7 = 3;"
check "the endless query is listed as running" wait_until 30 has_query "SELECT count(*) FROM range(1000000000000)" RUNNING
id=$(query_id "SELECT count(*) FROM range(1000000000000)" RUNNING)
curl -s -N --max-time 1 "$BASE/api/events" >"$WORK/dropped"
check "the dropped stream announced the running query" has_event "$WORK/dropped" query "\"query_id\":$id,"
curl -s -N --max-time 60 "$BASE/api/events" >"$WORK/reconnected" &
BACKGROUND+=($!)
check "the reconnected stream announces the running query again" wait_until 10 has_event "$WORK/reconnected" query \
	"\"query_id\":$id,"
check "the trace of a running query is served" grep -q '"status":"RUNNING"' <<<"$(curl -s "$BASE/api/queries/$id" | head -1)"
check "the cancel is accepted" expect_status 202 -X POST "$BASE/api/queries/$id/cancel"
check "the query ends cancelled" wait_until 30 has_query "SELECT count(*) FROM range(1000000000000)" CANCELLED
check "the reconnected stream sees it cancelled" wait_until 10 has_event "$WORK/reconnected" end \
	"{\"query_id\":$id,\"status\":\"CANCELLED\""
check "cancelling it again is 409" expect_status 409 -X POST "$BASE/api/queries/$id/cancel"
check "the shell reports the interruption" grep -qi 'interrupt' "$WORK/out" "$WORK/err"
stop_background

echo "# event streams are bounded, and released when their client leaves"
# The server notices a departed client on its next tick, so a stream stopped just before may still hold a slot
for n in $(seq 8); do
	curl -s -N --max-time 60 --retry 10 --retry-delay 1 "$BASE/api/events" >"$WORK/held$n" &
	BACKGROUND+=($!)
done
check "eight event streams are open at once" wait_until 10 streams_started "$WORK"/held{1..8}
check "a ninth event stream is refused" expect_status 503 --max-time 5 "$BASE/api/events"
check "other requests are still answered" expect_status 200 --max-time 5 "$BASE/api/queries"
stop_background
stream_accepted() {
	[ "$(http_status --max-time 1 "$BASE/api/events")" = 200 ]
}
check "the streams of departed clients are released" wait_until 10 stream_accepted

echo "# one server per database, and per port"
sql "CALL start_query_flow_ui(port := 0);"
check "a second server of the same database is refused" wait_until 10 grep -q "already running at $BASE/" \
	"$WORK/out" "$WORK/err"
echo "LOAD duckdb_query_flow; CALL start_query_flow_ui(port := $PORT);" | "$DUCKDB" >"$WORK/second" 2>&1
check "another database cannot take the port" grep -q "cannot listen on 127.0.0.1:$PORT" "$WORK/second"

echo "# stopping and restarting"
sql "CALL stop_query_flow_ui();"
check "the server stops" wait_until 30 server_down
sql "CALL start_query_flow_ui(port := $PORT);"
check "it restarts on the same port" wait_until 30 server_up
check "without include_sql the queries are listed without their SQL" not grep -q '"query":' \
	<<<"$(curl -s "$BASE/api/queries")"
check "without include_sql traces leave out the SQL" not grep -q '"query":"' \
	<<<"$(curl -s "$BASE/api/queries/$id" | head -1)"
sql "CALL stop_query_flow_ui();"
check "it stops again" wait_until 30 server_down

exec 3>&-
wait "$SHELL_PID"
SHELL_PID=

if [ $FAILURES -ne 0 ]; then
	echo "$FAILURES check(s) failed"
	echo "--- shell output"
	cat "$WORK/out" "$WORK/err"
	exit 1
fi
echo "all checks passed"
