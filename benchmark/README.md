# Benchmarks

## TPC-H overhead
`benchmark/tpch.sh` measures what query flow costs the queries it watches. It runs the 22 TPC-H queries under each
configuration below and compares the wall time, the CPU time and the peak RSS to `query_flow_mode = 'off'`:

| configuration | settings |
|---|---|
| `off` | `query_flow_mode = 'off'` |
| `observe` | `query_flow_mode = 'observe'`, sampling every 100ms |
| `tap` | `query_flow_mode = 'tap'`, sampling every 100ms |
| `tap_50ms` | `query_flow_mode = 'tap'`, `query_flow_sample_ms = 50` |
| `tap_bytes` | `query_flow_mode = 'tap'`, `query_flow_track_bytes = true` |

```sh
benchmark/tpch.sh [duckdb shell] [scale factor] [rounds]
benchmark/tpch.sh build/release/duckdb 10 10
```

The shell needs the `tpch` extension, which `extension_config.cmake` builds into it. The database is generated once
into `benchmark/data/tpch_sf<scale factor>.duckdb`, or into `$DATA_DIR`, and opened read-only afterwards; at scale
factor 10 it takes 2.6GB. The results are printed as Markdown tables.

### Method
- Every round starts a fresh shell per configuration, which runs the 22 queries once to warm up and once more with
  `.timer on`. The order of the configurations rotates from round to round, so that any drift of the machine is spread
  over all of them.
- Wall time is the sum over the queries of the median over the rounds of each query. CPU time is the user and system
  time of the 22 timed queries, as the median over the rounds. Peak RSS is the maximum resident set size of the whole
  shell from `/usr/bin/time`, as the median over the rounds.
- The progress bar is disabled and the results are discarded (`.mode trash`), so that neither rendering nor printing
  is measured.

### Results
TPC-H SF10, 10 rounds, Apple M5 Pro (18 threads), 24GB, macOS 26.7, DuckDB v2.0.1, release build of the extension:

| configuration | wall time (s) | overhead | CPU time (s) | overhead | peak RSS (MiB) | overhead |
|---|---:|---:|---:|---:|---:|---:|
| off | 1.15 | | 15.56 | | 3013 | |
| observe | 1.17 | +1.7% | 15.68 | +0.8% | 2967 | -1.5% |
| tap | 1.18 | +2.5% | 15.81 | +1.6% | 3020 | +0.2% |
| tap_50ms | 1.17 | +1.3% | 15.95 | +2.5% | 2971 | -1.4% |
| tap_bytes | 1.26 | +9.6% | 16.88 | +8.4% | 3035 | +0.7% |

Wall time per query, in seconds:

| query | off | observe | tap | tap_50ms | tap_bytes |
|---|---:|---:|---:|---:|---:|
| Q01 | 0.065 | 0.064 | 0.067 | 0.066 | 0.115 |
| Q02 | 0.011 | 0.012 | 0.012 | 0.011 | 0.013 |
| Q03 | 0.040 | 0.039 | 0.040 | 0.040 | 0.042 |
| Q04 | 0.042 | 0.042 | 0.043 | 0.042 | 0.045 |
| Q05 | 0.043 | 0.042 | 0.043 | 0.043 | 0.045 |
| Q06 | 0.017 | 0.017 | 0.016 | 0.016 | 0.017 |
| Q07 | 0.040 | 0.040 | 0.039 | 0.040 | 0.040 |
| Q08 | 0.041 | 0.041 | 0.043 | 0.042 | 0.045 |
| Q09 | 0.139 | 0.138 | 0.149 | 0.145 | 0.146 |
| Q10 | 0.065 | 0.065 | 0.067 | 0.068 | 0.072 |
| Q11 | 0.008 | 0.008 | 0.009 | 0.009 | 0.010 |
| Q12 | 0.044 | 0.045 | 0.046 | 0.046 | 0.050 |
| Q13 | 0.141 | 0.142 | 0.146 | 0.141 | 0.146 |
| Q14 | 0.036 | 0.036 | 0.037 | 0.036 | 0.040 |
| Q15 | 0.026 | 0.026 | 0.028 | 0.027 | 0.029 |
| Q16 | 0.036 | 0.036 | 0.036 | 0.035 | 0.041 |
| Q17 | 0.038 | 0.039 | 0.040 | 0.041 | 0.043 |
| Q18 | 0.133 | 0.151 | 0.128 | 0.125 | 0.123 |
| Q19 | 0.032 | 0.032 | 0.033 | 0.031 | 0.032 |
| Q20 | 0.040 | 0.041 | 0.042 | 0.041 | 0.044 |
| Q21 | 0.091 | 0.091 | 0.093 | 0.095 | 0.098 |
| Q22 | 0.025 | 0.024 | 0.026 | 0.026 | 0.028 |

- `observe` and `tap` cost up to about 2.5% of the wall and CPU time, around 1ms per query, and halving the sampling
  interval does not measurably add to that.
- Counting bytes is the expensive part: the taps then go over every value of every chunk, which costs about 10%
  overall and most on scans of many rows with strings, such as the 60 million rows of `lineitem` that Q01 aggregates.
- Peak RSS stays within the noise of ±1.5% between rounds: the history is small next to the data, and capped by
  `query_flow_max_memory`, 64MiB by default.
- At this scale factor, most queries finish within a single 100ms sampling interval on this machine, so they are
  sampled only a few times. A larger scale factor, or a machine with fewer cores, makes the queries run long enough to
  be sampled many times.
