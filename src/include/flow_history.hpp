#pragma once

#include "flow_config.hpp"
#include "flow_plan.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/thread_annotation.hpp"
#include "duckdb/common/time_point.hpp"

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
	//! Invalid unless the tap counted bytes (query_flow_track_bytes)
	optional_idx bytes;
};

//! Metrics of a running query at one point in time. Counters are cumulative and never converted into rates here:
//! consumers derive rates from the difference between consecutive frames, so a dropped frame loses no data
struct FlowFrame {
	//! Time since the query began, on the TimePoint monotonic clock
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
	static FlowFrame Capture(ClientContext &context, const TimePoint &query_start);
	//! The frame of a query that is just beginning: zero counters and unknown progress, since the live metrics and
	//! the progress may still hold the values of the previous query, plus the current database-wide gauges
	static FlowFrame CaptureBaseline(ClientContext &context);
};

enum class FlowQueryStatus : uint8_t { RUNNING, SUCCEEDED, FAILED, CANCELLED };

string FlowQueryStatusToString(FlowQueryStatus status);

struct FlowQueryRecord {
	//! DuckDB query number of the first statement, unique within the database
	idx_t query_id = DConstants::INVALID_INDEX;
	connection_t connection_id = DConstants::INVALID_INDEX;
	string query;
	//! Query flow mode in effect when the query began
	FlowMode mode = FlowMode::OFF;
	FlowQueryStatus status = FlowQueryStatus::RUNNING;
	//! Error message of a failed or cancelled query, empty otherwise
	string error;
	//! Number of statements the query expanded into
	idx_t statement_count = 0;
	//! Monotonic begin and end timestamps
	TimePoint start_time;
	TimePoint end_time;
	//! Interval between the frames of the query, in milliseconds: query_flow_sample_ms when it began, doubled every
	//! time its frames were thinned out. It is sampled more often while a query asking for a shorter interval runs
	idx_t sample_ms = 0;
	//! Sampled frames, oldest first: a baseline frame when the query began, the periodic samples, and a final frame
	//! when it ended
	vector<FlowFrame> frames;
	//! Optimized plan of every statement that was optimized, in statement order
	vector<shared_ptr<const FlowPlan>> plans;

	double DurationMs() const {
		return TimePoint::ElapsedSeconds(start_time, end_time) * 1e3;
	}
	//! Estimated bytes the record takes in memory, dominated by its frames
	idx_t MemoryUsage() const;
};

//! In-memory history of finished queries, shared by all connections of a database and lost when it is closed.
//! Bounded by query_flow_max_history and query_flow_max_memory: the oldest queries are evicted first, and the newest
//! query is always kept
class FlowHistoryStore {
public:
	//! Prepares a finished query for the history: drops the spare capacity of its frames, and thins them out until it
	//! fits in max_memory on its own, as the sampler does for a long running query. Its baseline and final frames are
	//! always kept
	static void Fit(FlowQueryRecord &record, idx_t max_memory);

	void Push(shared_ptr<const FlowQueryRecord> record, idx_t max_history, idx_t max_memory) DUCKDB_EXCLUDES(lock);
	//! The retained queries, oldest first
	vector<shared_ptr<const FlowQueryRecord>> Snapshot() const DUCKDB_EXCLUDES(lock);

private:
	struct Entry {
		shared_ptr<const FlowQueryRecord> record;
		idx_t memory_usage;
	};

	mutable annotated_mutex lock;
	deque<Entry> records DUCKDB_GUARDED_BY(lock);
	//! Sum of the memory usage of the records
	idx_t memory_usage DUCKDB_GUARDED_BY(lock) = 0;
};

} // namespace duckdb
