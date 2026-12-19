#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class ClientContext;

//! Metrics of a running query at one point in time. Counters are cumulative and never converted into rates here:
//! consumers derive rates from the difference between consecutive frames, so a dropped frame loses no data
struct FlowFrame {
	//! Milliseconds since the query began, on the FlowMonotonicNanos time base
	double t_ms = 0;

	//! Progress as computed by DuckDB's progress bar. Only maintained while enable_progress_bar is on, otherwise the
	//! percentage stays at -1 and the row counts at 0
	double progress_percentage = -1;
	uint64_t rows_processed = 0;
	uint64_t total_rows_to_process = 0;

	//! Live query metrics, cumulative since the current statement of the query began
	uint64_t bytes_read = 0;
	uint64_t bytes_written = 0;
	uint64_t read_operations = 0;
	uint64_t write_operations = 0;
	double read_time_s = 0;
	double write_time_s = 0;
	uint64_t bytes_spilled = 0;
	uint64_t memory_allocated = 0;

	//! Database-wide gauges, shared by all queries running concurrently
	uint64_t buffer_pool_memory = 0;
	uint64_t temp_storage_bytes = 0;
};

class FlowSnapshotCollector {
public:
	//! Captures a frame of the query running on the context. Safe to call from any thread while the query runs, as
	//! long as the caller keeps the context alive
	static FlowFrame Capture(ClientContext &context, int64_t query_start_ns);
};

} // namespace duckdb
