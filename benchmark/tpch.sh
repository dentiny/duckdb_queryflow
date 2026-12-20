#!/usr/bin/env bash
# Overhead of query flow on TPC-H: runs the 22 queries under every configuration below, each round in a fresh shell
# that runs them once to warm up and once timed, and compares the wall time, CPU time and peak RSS to
# query_flow_mode = 'off'. Prints the results as Markdown tables.
#
# Usage: benchmark/tpch.sh [duckdb shell] [scale factor] [rounds], build/release/duckdb, 10 and 10 by default
# The database is generated once into $DATA_DIR, benchmark/data by default.
set -euo pipefail

DUCKDB=${1:-build/release/duckdb}
SF=${2:-10}
ROUNDS=${3:-10}
DATA_DIR=${DATA_DIR:-benchmark/data}
DB="$DATA_DIR/tpch_sf$SF.duckdb"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
# The shell renders its output differently when it detects a coding agent
export DUCKDB_AGENT_MODE=0

CONFIGS=(off observe tap tap_50ms tap_bytes)

settings() { # settings <config>
	case $1 in
	off) echo "SET query_flow_mode = 'off';" ;;
	observe) echo "SET query_flow_mode = 'observe';" ;;
	tap) echo "SET query_flow_mode = 'tap';" ;;
	tap_50ms)
		echo "SET query_flow_mode = 'tap';"
		echo "SET GLOBAL query_flow_sample_ms = 50;"
		;;
	tap_bytes)
		echo "SET query_flow_mode = 'tap';"
		echo "SET query_flow_track_bytes = true;"
		;;
	esac
}

if [ "$(uname)" = Darwin ]; then
	TIME_FLAG=-l
else
	TIME_FLAG=-v
fi

# Peak RSS in MiB from the report of /usr/bin/time, in bytes on macOS and in KiB with GNU time
peak_rss() { # peak_rss <time report>
	awk '/maximum resident set size/ { print $1 / 1048576 } /Maximum resident set size/ { print $NF / 1024 }' "$1"
}

if [ ! -f "$DB" ]; then
	echo "generating TPC-H at scale factor $SF into $DB" >&2
	mkdir -p "$DATA_DIR"
	rm -f "$DB.tmp"
	echo "CALL dbgen(sf = $SF);" | "$DUCKDB" "$DB.tmp" >/dev/null
	mv "$DB.tmp" "$DB"
fi

RUNS="$WORK/runs.csv"
RSS="$WORK/rss.csv"
: >"$RUNS"
: >"$RSS"
for round in $(seq "$ROUNDS"); do
	# Rotating the order spreads any drift of the machine over the configurations
	for i in "${!CONFIGS[@]}"; do
		config=${CONFIGS[$(((i + round) % ${#CONFIGS[@]}))]}
		echo "round $round of $ROUNDS: $config" >&2
		out="$WORK/$config.$round"
		{
			settings "$config"
			echo "SET enable_progress_bar = false;"
			echo ".mode trash"
			for query in $(seq 22); do echo "PRAGMA tpch($query);"; done
			echo ".timer on"
			for query in $(seq 22); do echo "PRAGMA tpch($query);"; done
		} | /usr/bin/time "$TIME_FLAG" "$DUCKDB" -readonly "$DB" >"$out.log" 2>"$out.time"
		if grep -q 'Error' "$out.log" "$out.time"; then
			cat "$out.log" "$out.time" >&2
			exit 1
		fi
		# Run Time (s): real <s> user <s> sys <s>
		grep '^Run Time' "$out.log" |
			awk -v config="$config" -v round="$round" '{ printf "%s,%d,%d,%s,%s,%s\n", config, round, NR, $5, $7, $9 }' \
				>>"$RUNS"
		echo "$config,$round,$(peak_rss "$out.time")" >>"$RSS"
	done
done

# Per query, the median over the rounds; totals add up those medians
"$DUCKDB" <<EOF
.mode trash
CREATE TABLE runs AS
SELECT * FROM read_csv('$RUNS', header = false,
                       columns = {'config': 'VARCHAR', 'round': 'INT', 'query': 'INT', 'wall_s': 'DOUBLE', 'user_cpu': 'DOUBLE', 'sys_cpu': 'DOUBLE'});
CREATE TABLE rss AS
SELECT * FROM read_csv('$RSS', header = false, columns = {'config': 'VARCHAR', 'round': 'INT', 'rss_mib': 'DOUBLE'});
CREATE TABLE configs AS SELECT unnest(['off', 'observe', 'tap', 'tap_50ms', 'tap_bytes']) AS config, generate_subscripts(['off', 'observe', 'tap', 'tap_50ms', 'tap_bytes'], 1) AS position;
CREATE TABLE queries AS SELECT config, query, median(wall_s) AS wall_s FROM runs GROUP BY ALL;
CREATE TABLE summary AS
SELECT config, position,
       (SELECT sum(wall_s) FROM queries q WHERE q.config = c.config) AS wall_s,
       (SELECT median(cpu) FROM (SELECT sum(user_cpu + sys_cpu) AS cpu FROM runs r WHERE r.config = c.config GROUP BY round)) AS cpu,
       (SELECT median(rss_mib) FROM rss WHERE rss.config = c.config) AS rss_mib
FROM configs c;
.mode list
.headers off
SELECT '## TPC-H SF$SF, rounds: $ROUNDS, threads: ' || current_setting('threads') || ', DuckDB ' || version();
SELECT '';
SELECT '| configuration | wall time (s) | overhead | CPU time (s) | overhead | peak RSS (MiB) | overhead |';
SELECT '|---|---:|---:|---:|---:|---:|---:|';
SELECT printf('| %s | %.2f | %+.1f%% | %.2f | %+.1f%% | %.0f | %+.1f%% |', s.config, s.wall_s, (s.wall_s / o.wall_s - 1) * 100,
              s.cpu, (s.cpu / o.cpu - 1) * 100, s.rss_mib, (s.rss_mib / o.rss_mib - 1) * 100)
FROM summary s, summary o WHERE o.config = 'off' ORDER BY s.position;
SELECT '';
SELECT '| query | ' || string_agg(config, ' | ' ORDER BY position) || ' |' FROM configs;
SELECT '|---|' || string_agg('---:|', '' ORDER BY position) FROM configs;
SELECT printf('| Q%02d | ', q.query) || string_agg(printf('%.3f', q.wall_s), ' | ' ORDER BY c.position) || ' |'
FROM queries q JOIN configs c USING (config) GROUP BY q.query ORDER BY q.query;
EOF
