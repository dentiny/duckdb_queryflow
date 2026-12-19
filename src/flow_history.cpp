#include "flow_history.hpp"

#include "duckdb/common/exception.hpp"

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

void FlowHistoryStore::Push(shared_ptr<const FlowQueryRecord> record, idx_t max_history) {
	D_ASSERT(max_history > 0);
	annotated_lock_guard<annotated_mutex> guard(lock);
	records.push_back(std::move(record));
	while (records.size() > max_history) {
		records.pop_front();
	}
}

vector<shared_ptr<const FlowQueryRecord>> FlowHistoryStore::Snapshot() const {
	annotated_lock_guard<annotated_mutex> guard(lock);
	return vector<shared_ptr<const FlowQueryRecord>>(records.begin(), records.end());
}

} // namespace duckdb
