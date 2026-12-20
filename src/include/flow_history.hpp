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

struct FlowThreadFrame {
	uint64_t os_thread_id = 0;
	uint64_t cpu_time_ns = 0;
	bool running = false;
	optional_idx active_edge_id;
};

struct FlowEdgeFrame {
	idx_t edge_id = 0;
	uint64_t rows = 0;
	uint64_t chunks = 0;
	optional_idx bytes;
};

//! Point-in-time cumulative metrics of a running query
struct FlowFrame {
	double elapsed_ms = 0;
	idx_t statement_index = 0;
	string stage;

	double progress_percentage = -1;
	uint64_t progress_rows_processed = 0;
	uint64_t progress_rows_total = 0;

	uint64_t file_read_bytes = 0;
	uint64_t file_read_calls = 0;
	double file_read_seconds = 0;
	uint64_t file_write_bytes = 0;
	uint64_t file_write_calls = 0;
	double file_write_seconds = 0;

	uint64_t spilled_bytes = 0;
	uint64_t allocated_bytes = 0;

	uint64_t buffer_pool_used_bytes = 0;
	uint64_t temp_storage_used_bytes = 0;

	uint64_t cpu_time_ns = 0;
	idx_t running_thread_count = 0;
	vector<FlowThreadFrame> threads;
	vector<FlowEdgeFrame> edges;
};

class FlowSnapshotCollector {
public:
	static FlowFrame Capture(ClientContext &context, const TimePoint &query_start);
	static FlowFrame CaptureBaseline(ClientContext &context);
};

enum class FlowQueryStatus : uint8_t { RUNNING, SUCCEEDED, FAILED, CANCELLED };

string FlowQueryStatusToString(FlowQueryStatus status);

struct FlowQueryRecord {
	idx_t query_id = DConstants::INVALID_INDEX;
	connection_t connection_id = DConstants::INVALID_INDEX;
	string query;
	FlowMode mode = FlowMode::OFF;
	FlowQueryStatus status = FlowQueryStatus::RUNNING;
	string error;
	idx_t statement_count = 0;
	TimePoint start_time;
	TimePoint end_time;
	idx_t sample_ms = 0;
	vector<FlowFrame> frames;
	vector<shared_ptr<const FlowPlan>> plans;

	double DurationMs() const {
		return TimePoint::ElapsedSeconds(start_time, end_time) * 1e3;
	}
};

//! In-memory ring history of finished queries, shared across all connections of a database
class FlowHistoryStore {
public:
	void Push(shared_ptr<const FlowQueryRecord> record, idx_t max_history) DUCKDB_EXCLUDES(lock);
	vector<shared_ptr<const FlowQueryRecord>> Snapshot() const DUCKDB_EXCLUDES(lock);

private:
	mutable annotated_mutex lock;
	deque<shared_ptr<const FlowQueryRecord>> records DUCKDB_GUARDED_BY(lock);
};

} // namespace duckdb
