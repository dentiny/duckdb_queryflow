# DuckDB Query Flow

Watch a DuckDB query while it runs: the operator it is in, the rows flowing between operators, its threads, CPU and
memory. A pure extension, with no patches to DuckDB.

Inspired by [Giving a query a heart monitor](https://goosedb.org/blog/2026/query-heart-monitor), which shows why
`EXPLAIN ANALYZE` totals hide what sampling a running query over time reveals.

![The live dashboard following a running four-way join on TPC-H SF10](docs/images/live-dashboard.png)

## Getting started: TPC-H Q9, step by step

**1. Load the extension and some data.** `tap` mode counts the rows on every edge of the plan.
```sql
FORCE INSTALL duckdb_query_flow FROM community;
LOAD duckdb_query_flow;
INSTALL tpch; LOAD tpch;
CALL dbgen(sf = 10);              -- about 10 s and 3 GB; sf = 1 works too, just faster

SET threads = 4;                  -- fewer threads, so each stage lasts long enough to see
SET query_flow_mode = 'tap';
SET query_flow_sample_ms = 50;    -- one frame every 50 ms (default 100)
SET progress_bar_time = 0;        -- show the live line at once; by default only queries running over 2 s get it
```

**2. Run a query with five joins.** While it runs, the CLI redraws one line in place of DuckDB's progress bar:
```sql
PRAGMA tpch(9);
```
```
 47% ▕█████████▍          ▏ │ Join #8 [Build] │ cpu ⠀⠀⠀⠀⠀⠀⣶⣶ 3.0/4 │ 113.7M rows/s │ read 1.2 GB/s │ mem 649.1 MB │ 0.4s
 83% ▕████████████████▊   ▏ │ Join #8 [Probe] │ cpu ⠀⠀⠀⠀⢰⣶⣶⣶ 3.1/4 │ 113.1M rows/s │ read 1.2 GB/s │ mem 1.1 GB │ 0.7s
100% ▕████████████████████▏ │ Finished │ cpu ⠀⠀⠀⠀⣶⣶⣶⣶ 3.1/4 │ 116.5M rows/s │ read 1.2 GB/s │ mem 1.2 GB │ 0.8s
```

| Field | Meaning |
|---|---|
| `47% ▕█████████▍ ▏` | DuckDB's own progress estimate |
| `Join #8 [Build]` | Stage: the operator most threads work for, its node id in the plan, and the phase (`Build`, `Probe`, `Scan`, ...) |
| `cpu ⠀⠀⣶⣶ 3.0/4` | CPU cores busy over the last 16 samples, then over the last second, out of the query's threads |
| `113.7M rows/s` | Rows processed per second, over the last second |
| `read 1.2 GB/s` | File read rate; `spill 3.0 GB`, the bytes spilled to disk, follows once the query spills |
| `mem 649.1 MB` | Buffer pool memory in use |
| `0.4s` | Elapsed time |

Once it ends, it is in `query_flow_history()`:
```sql
SELECT query_id, status, round(duration_ms) AS ms, left(query, 30) AS query FROM query_flow_history();
SET VARIABLE q = (SELECT max(query_id) FROM query_flow_history() WHERE query LIKE '%sum_profit%');
```
```
┌──────────┬───────────┬────────┬──────────────────────────────────┐
│ query_id │  status   │   ms   │              query               │
├──────────┼───────────┼────────┼──────────────────────────────────┤
│        … │ …         │      … │ …                                │
│        7 │ SUCCEEDED │  612.0 │ SELECT\n    nation,\n    o_year, │
└──────────┴───────────┴────────┴──────────────────────────────────┘
```

**3. See what it did over time.** One row per frame:
```sql
SELECT frame_index, round(elapsed_ms) AS ms, stage, running_thread_count AS threads,
       format_bytes(buffer_pool_used_bytes::BIGINT) AS memory
FROM query_flow_frames(getvariable('q'));
```
```
┌─────────────┬────────┬───────────────────────────────────────┬─────────┬────────────┐
│ frame_index │   ms   │                 stage                 │ threads │   memory   │
├─────────────┼────────┼───────────────────────────────────────┼─────────┼────────────┤
│           0 │    0.0 │ Planning                              │       0 │ 1.2 MiB    │
│           1 │  102.0 │ Join #8 [Build], I/O Read 1101.8 MB/s │       4 │ 180.4 MiB  │
│           2 │  157.0 │ Join #8 [Build], I/O Read 1880.5 MB/s │       4 │ 305.6 MiB  │
│           … │      … │ Join #8 [Build], I/O Read …           │       4 │ …          │
│           8 │  481.0 │ Join #8 [Build], I/O Read 1905.5 MB/s │       4 │ 1022.2 MiB │
│           9 │  536.0 │ Join #8 [Probe], I/O Read 900.2 MB/s  │       4 │ 1.1 GiB    │
│          10 │  586.0 │ Join #8 [Probe], I/O Read 623.4 MB/s  │       4 │ 1.1 GiB    │
│          11 │  612.0 │ Finished                              │       0 │ 895.0 MiB  │
└─────────────┴────────┴───────────────────────────────────────┴─────────┴────────────┘
```
Expect most of the query to be one stage: building the hash table of join #8, reading about 1.9 GB/s while memory
climbs to 1 GiB. Probing it then takes under 100 ms.

**4. See where the rows went.** The rows that entered each side of each join:
```sql
SELECT e.consumer_node_id AS join_id, e.join_side, max(f.row_count) AS rows_in
FROM query_flow_edge_frames(getvariable('q')) f
JOIN query_flow_plan_edges(getvariable('q')) e USING (query_id, statement_index, edge_id)
WHERE e.join_side IS NOT NULL
GROUP BY ALL ORDER BY join_id, join_side DESC;
```
```
┌─────────┬───────────┬──────────┐
│ join_id │ join_side │ rows_in  │
├─────────┼───────────┼──────────┤
│       8 │ probe     │  2930317 │
│       8 │ build     │  3261613 │
│      12 │ probe     │ 59986052 │
│      12 │ build     │   435128 │
│      14 │ probe     │   435128 │
│      14 │ build     │   100000 │
│       … │ …         │        … │
└─────────┴───────────┴──────────┘
```
That explains step 3: all 60M `lineitem` rows go through join #12, and the 3.3M that survive become the build side of
join #8.

**5. Replay it in a browser,** as in the [screenshot below](#one-file-html-replay):
```sql
CALL query_flow_export_html('q9.html', getvariable('q'));
```

**6. Watch a longer query live.** This self-join produces 1.9 billion rows and runs about 6 s on 4 threads:
```sql
CALL start_query_flow_ui();       -- optional: open http://127.0.0.1:4214/ to watch it as a graph too

SELECT count(*), sum(l1.l_quantity * l2.l_discount)
FROM lineitem l1 JOIN lineitem l2 USING (l_partkey);
```
```
  2% ▕▌                   ▏ │ Join #2 [Build] │ cpu ⠀⠀⠀⠀⠀⠀⢰⣤ 2.1/4 │ 170.2M rows/s │ mem 2.0 GB │ 0.3s   ← hashing l2
  3% ▕▋                   ▏ │ Join #2 [Probe] │ cpu ⠀⠀⢰⣤⣤⣿⣿⣿ 3.4/4 │ 13.3M rows/s │ mem 3.5 GB │ 1.3s   ← table built
  4% ▕▉                   ▏ │ Join #2 [Probe] │ cpu ⣿⣿⣿⣿⣿⣿⣿⣿ 4.0/4 │ 12.1M rows/s │ mem 3.5 GB │ 4.2s   ← 4 cores busy
100% ▕████████████████████▏ │ Finished │ cpu ⣿⣿⣿⣿⣿⣿⣿⣿ 4.0/4 │ 12.3M rows/s │ mem 3.5 GB │ 6.2s
```
Building the hash table of `l2` takes under a second and 3.5 GB. The remaining 5 s are all probing: the CPU waveform
fills up to all 4 cores, while the rows read per second drop 14×, since each `l1` row now matches about 30 `l2` rows.
DuckDB's own progress estimate stays at a few percent through the probe, then jumps to 100%.

Your numbers will differ with the machine. Every setting and function, plus Python usage, is in
[`docs/reference.md`](docs/reference.md).

## Features

### Live dashboard
```sql
CALL start_query_flow_ui();  -- open http://127.0.0.1:4214/, then run queries from any connection
```
![The dashboard following a self-join of lineitem on SF10 live, from 1.7 s until it ends at 11.6 s](docs/images/live-dashboard.gif)

The page renders as the query runs, pushed over server-sent events:
- A query shows up as soon as it starts, and the page follows the newest one.
- Every sample (100 ms by default) adds a frame: the rows/s on each edge, the stage badge on the operator, and the
  memory, CPU and thread charts grow.
- When the query ends, the page reloads its full trace and becomes a replay you can scrub or play.
- `Cancel` interrupts the running query.

### Progress line in the CLI
![The progress line of TPC-H Q9 on SF10](docs/images/progress-line.svg)

It replaces DuckDB's progress bar.

### Every query as SQL tables
![query_flow_frames of TPC-H Q9 in the DuckDB CLI](docs/images/frames.svg)

`query_flow_history()`, `query_flow_frames()`, `query_flow_active()`, `query_flow_plan()`, `query_flow_edge_frames()`
and more.

### One-file HTML replay
```sql
CALL query_flow_export_html('flow.html', 42);
```
![The replay of TPC-H Q9 on SF10, stopped while join #8 builds its hash table](docs/images/replay.png)

Also available as JSON Lines (`query_flow_export_jsonl`).

### DuckDB profiling output
```sql
PRAGMA enable_profiling = 'flow_html';
PRAGMA profiling_output = 'report.flow_html';
SELECT ...;  -- report.flow_html is the replay page above
```
No `query_flow_mode` needed: the profiled query is observed on its own. `EXPLAIN ANALYZE (FORMAT flow_html)` returns the
same page.

## Architecture
```mermaid
flowchart LR
    subgraph DuckDB["DuckDB hooks"]
        CB["ExtensionCallback +<br/>ClientContextState<br/>query, statement, task events"]
        OPT["OptimizerExtension<br/>taps on plan edges"]
        PB["ProgressBarDisplay"]
        PROF["Profiler renderer"]
    end
    subgraph Core["duckdb_query_flow"]
        PLAN["FlowPlan<br/>edge counters"]
        THR["FlowThreadTracker<br/>CPU per thread"]
        SMP["FlowSampler<br/>frames + stage"]
        HIST[("FlowHistoryStore")]
    end
    subgraph Out["Outputs"]
        SQL["SQL table functions"]
        LINE["Terminal progress line"]
        FILE["HTML / JSONL export"]
        UI["HTTP + SSE dashboard"]
    end
    OPT --> PLAN
    CB --> THR
    CB --> SMP
    PLAN --> SMP
    THR --> SMP
    SMP --> HIST
    PB --> LINE
    SMP --> LINE
    PROF --> FILE
    SMP --> UI
    HIST --> SQL
    HIST --> FILE
    HIST --> UI
```
A background sampler reads the running query every `query_flow_sample_ms` (100 ms by default) and stores each sample
as a frame. Finished queries stay in a bounded history.
