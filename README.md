# DuckDB Query Flow

Watch a DuckDB query while it runs: the operator it is in, the rows flowing between operators, its threads, CPU and
memory. A pure extension, with no patches to DuckDB.

![The live dashboard following a running four-way join on TPC-H SF10](docs/images/live-dashboard.png)

## Features

### Live dashboard
```sql
CALL start_query_flow_ui();  -- open http://127.0.0.1:4214/
```
The plan as a graph with rows/s on every edge, plus the current stage, threads, CPU and memory, as in the screenshot
above.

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

Also available as JSON Lines (`query_flow_export_jsonl`) and as a profiling format
(`EXPLAIN ANALYZE (FORMAT flow_html)`).

## Quick start
```sql
LOAD 'build/release/extension/duckdb_query_flow/duckdb_query_flow.duckdb_extension';
SET query_flow_mode = 'tap';

-- run any query, then
SELECT query_id, status, duration_ms, left(query, 40) AS query FROM query_flow_history();
```
Every setting and function, plus Python usage, is in [`docs/reference.md`](docs/reference.md).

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

## Build and test
```sh
make        # build/release/duckdb has the extension loaded
make test
```
On TPC-H SF10 the overhead is about 2.5% ([benchmark](benchmark/README.md)).
