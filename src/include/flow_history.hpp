#pragma once

#include "flow_config.hpp"
#include "flow_plan.hpp"
#include "flow_snapshot.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/thread_annotation.hpp"

namespace duckdb {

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
	//! Monotonic begin and end, see FlowMonotonicNanos
	int64_t start_ns = 0;
	int64_t end_ns = 0;
	//! Interval between the frames of the query, in milliseconds: query_flow_sample_ms when it began, doubled every
	//! time its frames were thinned out. It is sampled more often while a query asking for a shorter interval runs
	idx_t sample_ms = 0;
	//! Sampled frames, oldest first: a baseline frame when the query began, the periodic samples, and a final frame
	//! when it ended
	vector<FlowFrame> frames;
	//! Optimized plan of every statement that was optimized, in statement order
	vector<shared_ptr<const FlowPlan>> plans;
};

//! In-memory history of finished queries, shared by all connections of a database and lost when it is closed.
//! Bounded by query_flow_max_history: the oldest query is evicted first
class FlowHistoryStore {
public:
	void Push(shared_ptr<const FlowQueryRecord> record, idx_t max_history) DUCKDB_EXCLUDES(lock);
	//! The retained queries, oldest first
	vector<shared_ptr<const FlowQueryRecord>> Snapshot() const DUCKDB_EXCLUDES(lock);

private:
	mutable annotated_mutex lock;
	deque<shared_ptr<const FlowQueryRecord>> records DUCKDB_GUARDED_BY(lock);
};

} // namespace duckdb
