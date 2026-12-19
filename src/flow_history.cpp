#include "flow_history.hpp"

#include "duckdb/common/exception.hpp"

#include <chrono>

namespace duckdb {

string FlowQueryStatusToString(FlowQueryStatus status) {
	switch (status) {
	case FlowQueryStatus::RUNNING:
		return "RUNNING";
	case FlowQueryStatus::SUCCEEDED:
		return "SUCCEEDED";
	case FlowQueryStatus::FAILED:
		return "FAILED";
	case FlowQueryStatus::CANCELLED:
		return "CANCELLED";
	}
	throw InternalException("Unknown FlowQueryStatus");
}

int64_t FlowMonotonicNanos() {
	auto now = std::chrono::steady_clock::now().time_since_epoch();
	return std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
}

void FlowHistoryStore::Push(FlowQueryRecord record, idx_t max_history) {
	D_ASSERT(max_history > 0);
	lock_guard<mutex> guard(lock);
	records.push_back(std::move(record));
	while (records.size() > max_history) {
		records.pop_front();
	}
}

vector<FlowQueryRecord> FlowHistoryStore::Snapshot() const {
	lock_guard<mutex> guard(lock);
	return vector<FlowQueryRecord>(records.begin(), records.end());
}

} // namespace duckdb
