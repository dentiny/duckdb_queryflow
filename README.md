# DuckDB Query Flow

This repository is based on https://github.com/duckdb/extension-template, check it out if you want to build and ship your own DuckDB extension.

---

`duckdb_query_flow` is a pure DuckDB extension (no core patches) for real-time query execution observability: live
operator-edge throughput, current execution stage detection, per-thread CPU sampling, an enhanced terminal progress bar,
and interactive HTML replay / live web dashboard of query execution.

![The live dashboard following a running four-way join on TPC-H SF10](docs/images/live-dashboard.png)


## Building
### Managing dependencies
DuckDB extensions uses VCPKG for dependency management. Enabling VCPKG is very simple: follow the [installation instructions](https://vcpkg.io/en/getting-started) or just run the following:
```shell
git clone https://github.com/Microsoft/vcpkg.git
./vcpkg/bootstrap-vcpkg.sh
export VCPKG_TOOLCHAIN_PATH=`pwd`/vcpkg/scripts/buildsystems/vcpkg.cmake
```
Note: this extension currently has no third-party dependencies, so VCPKG is optional and this step can be skipped.

### Build steps
Now to build the extension, run:
```sh
make
```
The main binaries that will be built are:
```sh
./build/release/duckdb
./build/release/test/unittest
./build/release/extension/duckdb_query_flow/duckdb_query_flow.duckdb_extension
```
- `duckdb` is the binary for the duckdb shell with the extension code automatically loaded.
- `unittest` is the test runner of duckdb. Again, the extension is already linked into the binary.
- `duckdb_query_flow.duckdb_extension` is the loadable binary as it would be distributed.

## Running the extension
The shell built by `make`, `./build/release/duckdb`, has the extension loaded already. Any other DuckDB client of the
same version as the `duckdb` submodule can load the loadable binary instead. It is not signed, so the client must allow
unsigned extensions, such as the CLI started with `duckdb -unsigned`:
```sql
LOAD 'build/release/extension/duckdb_query_flow/duckdb_query_flow.duckdb_extension';
```

### Quick start
Nothing is observed until `query_flow_mode` is set. Once it is, every query is sampled while it runs and kept in the
history when it ends:
```sql
SET query_flow_mode = 'tap';
CREATE TABLE t AS SELECT range AS i, range % 1000 AS g FROM range(100000000);
SELECT g, count(*) AS n, sum(i) FROM t WHERE i % 3 = 0 GROUP BY g ORDER BY n DESC LIMIT 5;

-- The observed queries, to find the query_id of the one to look into, say 42
SELECT query_id, status, duration_ms, left(query, 40) AS query FROM query_flow_history();
-- What it was doing every 100 ms
SELECT frame_index, elapsed_ms, stage, running_thread_count FROM query_flow_frames(42);
-- A page replaying it, to open in a browser
CALL query_flow_export_html('flow.html', 42);
```
In the CLI, a query running long enough to show DuckDB's progress bar shows the [progress line](#progress-lines)
instead. To follow queries while they run, the [live dashboard](#live-dashboard) serves them to a browser:
```sql
CALL start_query_flow_ui();
-- open http://127.0.0.1:4214/, then run queries in the shell
```

### Python
The extension loads into the `duckdb` Python package of the same version. A cursor is another connection to the same
database, so one thread can follow a query that another runs:
```python
import threading
import time

import duckdb

con = duckdb.connect(config={'allow_unsigned_extensions': 'true'})
con.load_extension('build/release/extension/duckdb_query_flow/duckdb_query_flow.duckdb_extension')
con.execute("SET GLOBAL query_flow_mode = 'tap'")
con.execute("CREATE TABLE t AS SELECT range AS i, range % 1000 AS g FROM range(100000000)")

watcher = con.cursor()
query = threading.Thread(
    target=lambda: con.execute("SELECT g, count(*), sum(i) FROM t WHERE i % 3 = 0 GROUP BY g").fetchall()
)
query.start()
while query.is_alive():
    print(watcher.execute("""
        SELECT elapsed_ms, stage, cpu_cores FROM query_flow_active()
        WHERE connection_id <> current_connection_id()
    """).fetchall())
    time.sleep(0.2)
query.join()

print(con.execute("SELECT query_id, status, duration_ms FROM query_flow_history()").fetchall())
con.execute("CALL query_flow_export_html('flow.html')")
```
The live dashboard is served from the Python process for as long as its database is open:
```python
url, port = con.execute("CALL start_query_flow_ui()").fetchone()
```

### Settings
| Setting | Scope | Default | Description |
|---|---|---|---|
| `query_flow_mode` | session or global | `off` | `off`, `observe` (lifecycle hooks and live metrics, plan untouched) or `tap` (`observe` plus per-edge plan taps) |
| `query_flow_sample_ms` | global | `100` | Sampling interval in milliseconds, at least `10` |
| `query_flow_max_history` | global | `64` | Number of queries kept in the history, at least `1` |
| `query_flow_max_memory` | global | `64MiB` | Memory the history may take, a size such as `512KB` or `1GiB` |
| `query_flow_track_bytes` | session or global | `false` | Whether taps also count the bytes flowing along each edge |
| `query_flow_progress_bar` | session or global | `true` | Whether observed queries print the [progress line](#progress-lines) instead of the progress bar |

`query_flow_status()` reports the effective configuration:
```
D SET query_flow_mode = 'observe';
D SELECT * FROM query_flow_status();
┌─────────┬─────────┬───────────┬─────────────┬────────────┬─────────────┬──────────────┐
│  mode   │ enabled │ sample_ms │ max_history │ max_memory │ track_bytes │ progress_bar │
│ varchar │ boolean │   int64   │    int64    │  varchar   │   boolean   │   boolean    │
├─────────┼─────────┼───────────┼─────────────┼────────────┼─────────────┼──────────────┤
│ observe │ true    │       100 │          64 │ 64.0 MiB   │ false       │ true         │
└─────────┴─────────┴───────────┴─────────────┴────────────┴─────────────┴──────────────┘
```

### Query history
While `query_flow_mode` is not `off`, every query of the connection is recorded when it ends. `query_flow_history()`
lists the retained queries of all connections, oldest first: `query_id`, `connection_id`, `status` (`SUCCEEDED`,
`FAILED` or `CANCELLED`), `mode`, `query`, `error`, `statement_count`, `duration_ms`, `sample_ms`, the interval
between its frames (see [Frames](#frames)), and `memory_bytes`, the memory it takes as estimated from its frames and
plans.

The history is kept in memory only, and bounded by both `query_flow_max_history` queries and `query_flow_max_memory`.
The oldest queries are evicted first, but the newest one is always kept. A query that does not fit in
`query_flow_max_memory` on its own has its frames thinned out until it does: every other frame is dropped, which
doubles its `sample_ms`, and its baseline and final frames are kept. Queries still running are not counted, their
frames are bounded as described in [Frames](#frames).
```sql
SET query_flow_mode = 'observe';
SELECT sum(range) FROM range(100000000);
SELECT query_id, status, query, duration_ms FROM query_flow_history();
```

### Frames
While an observed query runs, a background thread samples it every `query_flow_sample_ms`. Each query gets a baseline
frame when it begins, the periodic frames, and a final frame when it ends. `query_flow_frames([query_id])` lists the
frames of the queries in the history. Counters are cumulative since the current statement began, so rates are the
difference between consecutive frames of the same `statement_index`. `progress_percentage` is only available while
`enable_progress_bar` is on. A query keeps at most 4096 frames: beyond that every other frame is dropped and the query
is sampled half as often.
```sql
SET enable_progress_bar = true;
SET enable_progress_bar_print = false;
SELECT frame_index, elapsed_ms, progress_percentage, file_read_bytes, buffer_pool_used_bytes
FROM query_flow_frames(42);
```

### Active queries
The history only holds queries once they ended. `query_flow_active()` lists the observed queries running on any
connection right now, including the one calling it, so another connection can follow a long query while it runs. Each
row has the `query_id`, `connection_id`, `mode`, `query`, current `statement_index`, the `elapsed_ms` so far, and the
metrics of its latest frame, taken `elapsed_ms - frame_elapsed_ms` ago: its `stage` (see [Stages](#stages)),
`progress_percentage`, `cpu_time_ns`,
`running_thread_count`, `file_read_bytes`, `spilled_bytes` and `buffer_pool_used_bytes`. The rates `cpu_cores`,
`file_read_bytes_per_second` and `spilled_bytes_per_second` are the growth between the two latest frames, `NULL` until
the current statement has two frames.
```sql
SELECT connection_id, query, elapsed_ms, stage, progress_percentage, cpu_cores, file_read_bytes_per_second
FROM query_flow_active()
WHERE connection_id <> current_connection_id();
```

### Threads and CPU
Every frame also lists the OS threads that executed tasks of the query so far (`threads`: `os_thread_id`,
`cpu_time_ns`, `running`, `active_edge_id`, see [Active edges](#active-edges)), their total `cpu_time_ns`, and how many of them were executing a task of the query when the
frame was taken (`running_thread_count`). DuckDB's worker threads are shared by all queries, so only the CPU time a
thread spends executing tasks of the query is attributed to it; work outside of tasks, such as planning, is not
counted. Unlike the other counters, CPU time is cumulative since the query began. The CPU time of a running task is read
from the thread's CPU clock, which is available on Linux and macOS; on other platforms the CPU time stays 0. Cores kept
busy between two frames are the difference in `cpu_time_ns` divided by the difference in `elapsed_ms` (times 1e6).
```sql
SELECT frame_index, elapsed_ms, running_thread_count, cpu_time_ns, unnest(threads, recursive := true)
FROM query_flow_frames(42);
```

### Plans
Once DuckDB's optimizers are done with a statement of an observed query, the topology of its optimized logical plan is
recorded. `query_flow_plan([query_id])` lists the operators (`node_id`, numbered in preorder
so the root is 0, `operator_type`, `operator_name`, `estimated_cardinality` and the EXPLAIN `details`) and
`query_flow_plan_edges([query_id])` the edges between them, from `producer_node_id` to `consumer_node_id`:
- `kind` is `child` for an operator feeding its parent, `cte_scan` for a materialized CTE feeding an operator scanning
  it, and `recursive_cte_scan` for a recursive CTE feeding the scan of its working table, which closes a cycle.
- `join_side` is `build` for the input a join materializes (its right input) and `probe` for the input streamed
  through it. Range joins may materialize both inputs, and delim joins are not labelled.
- `tapped` tells whether the edge carries a tap, see [Taps](#taps).

Statements are identified by `statement_index`. Only statements DuckDB optimizes while they run have a plan: executing
a prepared statement reuses the plan optimized when it was prepared, and nothing is optimized while `enable_optimizer`
is off or the `extension` optimizer is disabled.
```sql
SELECT n.node_id, n.operator_name, e.join_side, n.estimated_cardinality
FROM query_flow_plan(42) n
LEFT JOIN query_flow_plan_edges(42) e ON e.producer_node_id = n.node_id AND e.kind = 'child';
```

### Taps
In `tap` mode, the recorded plan is also changed: a tap, a pass-through operator counting the rows and chunks flowing
through it, is placed on `child` edges between an operator and its parent. A tap emits its input unchanged without
copying it, so the query returns the same results. An edge is only tapped where the tap cannot change how DuckDB plans
or executes the query, so some edges stay untapped:
- Nothing below an `EXPLAIN` (the explained plan stays as it is), a `PREPARE` (its plan is kept for later queries) or
  a recursive CTE (DuckDB could no longer reuse the pipelines of the recursion across iterations).
- The inputs of positional joins, delim joins, materialized CTEs, and of the operators writing to a table (`INSERT`,
  `UPDATE`, `DELETE`, `MERGE INTO`, `CREATE TABLE AS`), and the output of CTE scans, since their planning looks at
  these operators.
- The chain of projections from a `LIMIT` down to a scan or an aggregate, and the chain of projections and filters
  from an aggregate, a window or an AsOf join down to a scan reporting its partitions, such as a scan of hive
  partitioned files, which their planning looks through.
- The inputs and output of operators of other extensions.

```sql
SET query_flow_mode = 'tap';
SELECT g, count(*) FROM t GROUP BY g;
SELECT edge_id, producer_node_id, consumer_node_id, tapped FROM query_flow_plan_edges(42) WHERE kind = 'child';
```

### Edge throughput
Every frame also reads the taps of the plan of the current statement. `query_flow_edge_frames([query_id])` lists, for
each frame and tapped edge, the `row_count` and `chunk_count` that went through the edge so far. Like the other
counters they are cumulative since the statement began, so the throughput of an edge is the difference between two
frames. Threads publish their counts every few chunks and when their pipeline ends, so the counts of a running
statement may lag slightly behind, while those of the final frame are exact. The edges are read downstream first, so
an operator passing rows on, such as a projection, never appears to produce more rows than it consumed.

With `query_flow_track_bytes` enabled when a query begins, its taps also count the `byte_count` of each edge, which is
`NULL` otherwise. These are the bytes of the non-NULL values: the width of each fixed-size value, the length of each
string or blob, and for lists, arrays and structs the bytes of their elements or fields. They measure the data rather
than the memory holding it, which vectors sharing buffers, dictionaries and string heaps make ambiguous. Counting them
takes a pass over every value going through a tap, which is why it is off by default.
```sql
SET query_flow_track_bytes = true;
SELECT f.frame_index, f.edge_id, e.producer_node_id, e.consumer_node_id, f.row_count, f.byte_count
FROM query_flow_edge_frames(42) f
JOIN query_flow_plan_edges(42) e USING (query_id, statement_index, edge_id)
ORDER BY f.frame_index, f.edge_id;
```

### Active edges
In tap mode, every frame also tells where each running thread is in the plan: its `active_edge_id` is the tapped edge
of the current statement it last passed a chunk along in its current task step. The thread is then executing the
consumer of that edge, or an operator after it in the pipeline up to the next tapped edge, or fetching the next chunk
from the source of the pipeline. It is `NULL` for a thread that is not running, has not passed a chunk along a tapped
edge since its task step began, or in observe mode. Attributing the CPU time a thread spent between two frames to its
active edge gives a thread × operator heat map:
```sql
WITH frame_threads AS (
	SELECT frame_index, statement_index, unnest(threads) AS thread FROM query_flow_frames(42)
)
SELECT t.frame_index, t.thread.os_thread_id, t.thread.cpu_time_ns, p.operator_type AS consumer
FROM frame_threads t
JOIN query_flow_plan_edges(42) e ON e.statement_index = t.statement_index AND e.edge_id = t.thread.active_edge_id
JOIN query_flow_plan(42) p ON p.statement_index = e.statement_index AND p.node_id = e.consumer_node_id
ORDER BY t.frame_index, t.thread.os_thread_id;
```

### Stages
Every frame names the `stage` the statement was in, also reported by `query_flow_active()`:
- `Planning` until the plan of the statement is recorded, and `Finished` in the final frame.
- In tap mode, the pipeline most of the running threads were executing, from their active edges, as
  `<operator> #<node_id> [<phase>]`. A pipeline is named after the operator it feeds: `Join #2 [Build]` while it
  builds the hash table of join 2, `Aggregate #1 [Ingest]` while it feeds aggregate 1 (likewise for sorts, windows,
  materialized CTEs and the operators writing to a table), and `Join #2 [Probe]` if it probes a join on the way. A
  pipeline producing the query result is named after what it reads: `Join #2 [Probe]`, `Aggregate #1 [Emit]` for the
  output of a blocking operator, or `SEQ_SCAN #3 [Scan]`. Ties go to the pipeline of the thread that joined the query
  first.
- `Executing` if threads were running but none of them had an active edge, which is always the case in observe mode,
  and `Idle` if none were running.

Once the statement has a previous frame, the stage ends with the rate it read files (`, I/O Read 12.5 MB/s`) and
spilled (`, Spilling 3.0 MB/s`) at since then, if it did.
```sql
SELECT frame_index, elapsed_ms, stage FROM query_flow_frames(42);
```

### Progress lines
`query_flow_progress_lines([query_id], width := 80)` replays, for every frame, the one-line dashboard of the statement
as a terminal `width` columns wide would show it:
```
 42% ▕████████▍           ▏ │ Join #2 [Build] │ cpu ⣿⣿⣶⣶⣤⣤⣿⣿ 3.9/4 │ 1.2M rows/s │ read 85.3 MB/s │ mem 1.5 GB │ 12.3s
```

Replayed for TPC-H Q9 at scale factor 10 on 4 threads, sampled every 50 ms:

![The progress line of TPC-H Q9, frame by frame](docs/images/progress-line.svg)

It shows the progress, the stage, a waveform of the CPU cores busy during the last 16 intervals between frames next to
the cores busy over the last second out of the threads of the query, the rows processed per second over the last
second, the file read rate and the spilled bytes when there are any, the buffer pool memory and the elapsed time. The
rates over the last second interpolate the counters at the start of the second between the frames around it, and are
also returned as the `cpu_cores`, `rows_per_second` and `file_read_bytes_per_second` columns. The rows processed come
from the progress bar, so they stay 0 unless `enable_progress_bar` is on. When the fields do not fit, the least
important are dropped first: the bar, the memory, the spill and read rates, the row rate, the elapsed time, the CPU, and
finally the stage is shortened.

With `query_flow_progress_bar` on when an observed query begins, its statements print this line live, in place of
DuckDB's progress bar, wherever DuckDB would print the bar: when `enable_progress_bar` and `enable_progress_bar_print`
are on, once the statement ran for `progress_bar_time` milliseconds. The line fits the terminal, is redrawn at most
every 100 ms from the latest frame, and is printed once more with the `Finished` stage when the statement ends. It is
colored unless the `NO_COLOR` environment variable is set, and nothing is printed when stdout is not a terminal.
Unobserved queries keep DuckDB's progress bar.

`query_flow_sparkline(values[, max])` draws the bars of the waveform for any list of numbers, two bars per Braille
character, from 0 to 4 dots high, with `max` (by default the largest value) as a full bar:
```sql
SELECT query_flow_sparkline(list(running_thread_count ORDER BY frame_index), 4) FROM query_flow_frames(42);
```

### Export
`query_flow_export_jsonl(path, [query_id], include_sql := false)` writes the queries of the history, or only one of
them, to a file as JSON Lines in the `duckdb-flow-v0` format, and returns the `query_count`, `line_count` and
`byte_count` it wrote. An existing file is overwritten. Every query is written as a `query` line followed by one
`frame` line per frame, oldest first:
- The `query` line holds the `format`, the metadata of `query_flow_history()`, its `frame_count`, and the `plans` of
  its statements, each with the `nodes` and `edges` of `query_flow_plan()` and `query_flow_plan_edges()`.
- A `frame` line holds the columns of `query_flow_frames()` and the `edges` of `query_flow_edge_frames()`.

Counters stay cumulative, as in the frames. The trace leaves out what may quote the SQL or the data unless
`include_sql` is set: the `query`, its `error` and the `details` of the plan operators. The `query_hash`, a 64-bit
FNV-1a hash of the query in hex, still tells which traces are of the same query.
```sql
CALL query_flow_export_jsonl('trace.jsonl', 42);
SELECT line->>'type', line->>'stage' FROM read_json_objects('trace.jsonl') t(line);
```

`query_flow_export_html(path, [query_id], include_sql := false)` writes the same trace into a standalone page that
replays it offline, and returns the `query_count` and `byte_count` it wrote. The page needs no server nor network:
- The plan is drawn as a DAG whose edges widen with their throughput, in bytes per second when bytes are tracked and
  rows per second otherwise, on a log scale. Build sides of joins and edges without a tap are told apart.
- The operator named by the current stage is highlighted, with the number of threads running in it.
- Charts below the plan share the time axis of the query: the buffer pool in use with the bytes spilled, the CPU
  cores spent on the query against its thread count, and a heatmap of the CPU of every thread. Each frame holds its
  values over the interval since the frame before it. Flatlines, stretches of at least five sample periods and 2% of
  the query where at most one thread is busy (half a core or more), are outlined. Sampling gaps, frames further apart
  than 1.5 sample periods, are hatched rather than interpolated. Clicking or dragging on the charts moves to the frame at that time.
- Play, pause, the speed and the slider move through the frames, as do space and the arrow keys. The side panel shows
  the frame, and the counters and ratios of the operator clicked.
- With several queries, a selector picks the one to replay.

The page embeds the trace as JSON Lines with `<` written `\u003c`, so the SQL or an error never ends the script
holding it, and renders the trace as text only.
```sql
CALL query_flow_export_html('flow.html', 42, include_sql := true);
```

![The page replaying TPC-H Q9 while join 8 builds its hash table](docs/images/replay.png)

### Profiling
The extension adds the `flow_html` format to DuckDB's profiling, which renders the profile of a query as the page of
`query_flow_export_html()`. A query profiled in this format is observed in `tap` mode even if `query_flow_mode` is
`off`, and its page is saved to `profiling_output`, whose extension DuckDB requires to be `.flow_html` (or `.txt`):
```sql
PRAGMA enable_profiling = 'flow_html';
PRAGMA profiling_output = 'report.flow_html';
SELECT ...;
```
DuckDB renders the profile before the query ends, so the page is first written from the query as observed so far,
then written again with the finished query once it ends. Without `profiling_output`, the profile is printed as a hint
to set it rather than as the page.

`EXPLAIN ANALYZE (FORMAT flow_html)` returns the page as its `analyzed_plan`, with the query still `RUNNING` since it
is rendered while the query runs. The query must be observed, so `query_flow_mode` must be set unless profiling is
enabled in the `flow_html` format; in `tap` mode, its plan is tapped like any other. `EXPLAIN` without `ANALYZE`
runs nothing, so it has no page.

The page leaves out the SQL unless `include_sql` is set in the renderer settings:
```sql
SET profiling_renderer_settings = MAP {'include_sql': true};
```

### Live dashboard
`start_query_flow_ui(port := 4214, include_sql := false)` serves the queries of the database over HTTP on
`127.0.0.1` only, and returns its `url` and `port`. Port 0 picks a free port. A database runs at most one server, so
starting a second one fails until `stop_query_flow_ui()` stops it; that returns whether a server was running. The
server also stops when the database closes.
```sql
CALL start_query_flow_ui();
-- http://127.0.0.1:4214/
CALL stop_query_flow_ui();
```

It serves:
- `GET /`: the page of `query_flow_export_html()` over the history, which goes live when the dashboard serves it:
  - Queries show up as they start, and the page follows the newest one unless another is picked.
  - A running query grows frame by frame, and the view stays on its latest frame unless moved back. Once the query
    ends, its trace is reloaded with every frame sampled.
  - A Cancel button interrupts the running query on display.
  - The page reconnects once the server is back, and lists the queries that ended meanwhile.

  Saved to a file, the page stays a replay of its trace, while served live it looks like the screenshot at the top.
- `GET /api/queries`: a JSON array of the observed queries still running, newest first, then those of the history,
  newest first. Each has its `query_id`, `connection_id`, `query_hash`, `mode`, `status`, `duration_ms`,
  `frame_count` and `stage`, and its `query` with `include_sql`.
- `GET /api/queries/:id`: the trace of one query in the `duckdb-flow-v0` JSON Lines of `query_flow_export_jsonl()`.
  A query still running is `RUNNING`, with the frames sampled so far.
- `POST /api/queries/:id/cancel`: interrupts a running query, which ends `CANCELLED`. It answers 202, 409 if the
  query already ended, and 404 if it is unknown.
- `GET /api/events`: a stream of server-sent events, checked every 100 ms, for the queries the sampler observes:
  - `query`, when a query is first seen or plans a new statement: its `query` line of the trace.
  - `frame`, when a frame is sampled: its `frame` line of the trace. A slow client skips to the latest frame.
  - `end`, once a query ends: its `query_id`, `status`, `duration_ms` and `frame_count`, and its `error` with
    `include_sql`.

  A client that reconnects is announced the running queries again. At most 8 streams are open at once, and further
  ones are answered 503.

`include_sql` hides the same as in the export. As other sites can make the browser send requests to the loopback,
the server answers 403 unless the `Host` header names it as `127.0.0.1` or `localhost` with its port, and unless the
`Origin` header, if any, is the server itself. The page is served with a Content Security Policy that allows no
network access but the server itself.

### Overhead
On TPC-H SF10, `observe` and `tap` add up to about 2.5% to the wall and CPU time, and `query_flow_track_bytes` about
10%, while the peak RSS stays within noise. [`benchmark/README.md`](benchmark/README.md) has the full results and how
to reproduce them with `benchmark/tpch.sh`.

## Running the tests
Different tests can be created for DuckDB extensions. The primary way of testing DuckDB extensions should be the SQL tests in `./test/sql`. These SQL tests can be run using:
```sh
make test
```

Among them, `test/sql/query_flow_tpch.test` checks that the 22 TPC-H queries return the reference answers in
`observe` and `tap` mode, with and without `query_flow_track_bytes`, that the tapped edges conserve rows, and that the
history stays within `query_flow_max_memory` under a stream of queries.

The endpoints of the live dashboard are tested with curl against a shell built with the extension:
```sh
test/http/query_flow_ui.sh build/release/duckdb
```

## Setting up CLion

### Opening project
Configuring CLion with this extension requires a little work. Firstly, make sure that the DuckDB submodule is available.
Then make sure to open `./duckdb/CMakeLists.txt` (so not the top level `CMakeLists.txt` file from this repo) as a project in CLion.
Now to fix your project path go to `tools->CMake->Change Project Root`([docs](https://www.jetbrains.com/help/clion/change-project-root-directory.html)) to set the project root to the root dir of this repo.

### Debugging
To set up debugging in CLion, there are two simple steps required. Firstly, in `CLion -> Settings / Preferences -> Build, Execution, Deploy -> CMake` you will need to add the desired builds (e.g. Debug, Release, RelDebug, etc). There's different ways to configure this, but the easiest is to leave all empty, except the `build path`, which needs to be set to `../build/{build type}`, and CMake Options to which the following flag should be added, with the path to the extension CMakeList:

```
-DDUCKDB_EXTENSION_CONFIGS=<path_to_the_exentension_CMakeLists.txt>
```

The second step is to configure the unittest runner as a run/debug configuration. To do this, go to `Run -> Edit Configurations` and click `+ -> Cmake Application`. The target and executable should be `unittest`. This will run all the DuckDB tests. To specify only running the extension specific tests, add `--test-dir ../../.. [sql]` to the `Program Arguments`. Note that it is recommended to use the `unittest` executable for testing/development within CLion. The actual DuckDB CLI currently does not reliably work as a run target in CLion.
