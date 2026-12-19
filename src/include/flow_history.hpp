#pragma once

#include "flow_config.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/timestamp_base.hpp"

namespace duckdb {

enum class FlowQueryStatus : uint8_t { RUNNING, SUCCEEDED, FAILED, CANCELLED };

string FlowQueryStatusToString(FlowQueryStatus status);

//! Monotonic clock in nanoseconds, the time base shared by query records and their samples
int64_t FlowMonotonicNanos();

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
	//! Wall-clock begin and end, for display only
	timestamp_t start_time = timestamp_t::epoch();
	timestamp_t end_time = timestamp_t::epoch();
	//! Monotonic begin and end, see FlowMonotonicNanos
	int64_t start_ns = 0;
	int64_t end_ns = 0;
};

//! In-memory history of finished queries, shared by all connections of a database and lost when it is closed.
//! Bounded by query_flow_max_history: the oldest query is evicted first
class FlowHistoryStore {
public:
	void Push(FlowQueryRecord record, idx_t max_history);
	//! Copy of the retained queries, oldest first
	vector<FlowQueryRecord> Snapshot() const;

private:
	mutable mutex lock;
	deque<FlowQueryRecord> records;
};

} // namespace duckdb
