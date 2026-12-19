#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_idx.hpp"

namespace duckdb {

class ClientContext;

//! One OS thread that executed tasks of a query
struct FlowThreadFrame {
	//! OS thread id, 0 if the platform has none
	uint64_t os_thread_id = 0;
	//! CPU time the thread spent executing tasks of the query, cumulative since the query began
	uint64_t cpu_time_ns = 0;
	//! Whether the thread was executing a task of the query when the frame was taken
	bool running = false;
	//! Tapped edge of the current statement the running thread last passed a chunk along in its current task step,
	//! invalid if it has not passed any yet, or is not running. The thread is then executing the consumer of that edge
	//! or an operator after it in the pipeline, up to the next tapped edge, or it is fetching the next chunk from the
	//! source of the pipeline
	optional_idx active_edge_id;
};

//! Rows, chunks and bytes that went through one tapped edge of a plan
struct FlowEdgeFrame {
	//! Edge of the FlowPlan of the statement the frame was taken in
	idx_t edge_id = 0;
	uint64_t rows = 0;
	uint64_t chunks = 0;
	//! Invalid unless the tap counted bytes, see FlowChunkBytes
	optional_idx bytes;
};

//! Metrics of a running query at one point in time. Counters are cumulative and never converted into rates here:
//! consumers derive rates from the difference between consecutive frames, so a dropped frame loses no data
struct FlowFrame {
	//! Time since the query began, on the FlowMonotonicNanos time base
	double elapsed_ms = 0;
	//! 0-based statement of the query the frame was taken in. The cumulative counters restart at every statement,
	//! so only frames of the same statement can be differenced
	idx_t statement_index = 0;
	//! What the statement was doing, see FlowStage
	string stage;

	//! Progress as computed by DuckDB's progress bar. Only maintained while enable_progress_bar is on, otherwise the
	//! percentage stays at -1 and the row counts at 0
	double progress_percentage = -1;
	uint64_t progress_rows_processed = 0;
	uint64_t progress_rows_total = 0;

	//! File system reads and writes issued by the query, cumulative since its current statement began. The seconds
	//! are the time spent inside read and write calls summed over all threads, so they can exceed the elapsed time
	uint64_t file_read_bytes = 0;
	uint64_t file_read_calls = 0;
	double file_read_seconds = 0;
	uint64_t file_write_bytes = 0;
	uint64_t file_write_calls = 0;
	double file_write_seconds = 0;

	//! Memory of the query, cumulative since its current statement began
	uint64_t spilled_bytes = 0;
	uint64_t allocated_bytes = 0;

	//! Database-wide gauges, shared by all queries running concurrently
	uint64_t buffer_pool_used_bytes = 0;
	uint64_t temp_storage_used_bytes = 0;

	//! CPU time spent executing tasks of the query, summed over its threads. Unlike the counters above it is
	//! cumulative since the query began, not since the current statement, and always 0 on unsupported platforms
	uint64_t cpu_time_ns = 0;
	//! Threads executing a task of the query when the frame was taken
	idx_t running_thread_count = 0;
	//! Every thread that executed a task of the query so far, in the order they first did
	vector<FlowThreadFrame> threads;
	//! Every tapped edge of the plan of the current statement, cumulative since the statement began, empty until the
	//! statement is optimized. Each thread publishes what went through a tap every few chunks and when its pipeline
	//! ends, so the edges of a frame taken while the statement runs may lag behind, but those of its final frame are
	//! exact
	vector<FlowEdgeFrame> edges;
};

class FlowSnapshotCollector {
public:
	//! Captures a frame of the query running on the context. Safe to call from any thread while the query runs, as
	//! long as the caller keeps the context alive
	static FlowFrame Capture(ClientContext &context, int64_t query_start_ns);
	//! The frame of a query that is just beginning: zero counters and unknown progress, since the live metrics and
	//! the progress may still hold the values of the previous query, plus the current database-wide gauges
	static FlowFrame CaptureBaseline(ClientContext &context);
};

} // namespace duckdb
