#include "flow_history.hpp"

#include "duckdb/common/enums/metric_type.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/progress_bar/progress_bar.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/profiler/metrics.hpp"
#include "duckdb/storage/buffer/buffer_pool.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

namespace {

template <class METRIC>
typename METRIC::METRIC_TYPE ReadMetric(const profiler_metrics_t &metrics) {
	auto entry = metrics.find(METRIC::Name);
	if (entry == metrics.end() || entry->second.IsNull()) {
		return {};
	}
	return entry->second.template GetValue<typename METRIC::METRIC_TYPE>();
}

void CaptureDatabaseGauges(ClientContext &context, FlowFrame &frame) {
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	// Without flushing the per-thread caches the reading is off by at most 2 MiB, but takes a single atomic load
	frame.buffer_pool_used_bytes = buffer_manager.GetBufferPool().GetUsedMemory(false);
	frame.temp_storage_used_bytes = buffer_manager.GetUsedSwap();
}

} // namespace

FlowFrame FlowSnapshotCollector::Capture(ClientContext &context, const TimePoint &query_start) {
	FlowFrame frame;
	frame.elapsed_ms = query_start.ElapsedSeconds() * 1e3;

	auto progress = context.GetQueryProgress();
	frame.progress_percentage = progress.GetPercentage();
	frame.progress_rows_processed = progress.GetRowsProcessed();
	frame.progress_rows_total = progress.GetTotalRowsToProcess();

	auto metrics = context.GetLiveQueryMetrics();
	frame.file_read_bytes = ReadMetric<MetricIOTotalBytesRead>(metrics);
	frame.file_read_calls = ReadMetric<MetricIOTotalReadOperations>(metrics);
	frame.file_read_seconds = ReadMetric<MetricIOTotalReadTime>(metrics);
	frame.file_write_bytes = ReadMetric<MetricIOTotalBytesWritten>(metrics);
	frame.file_write_calls = ReadMetric<MetricIOTotalWriteOperations>(metrics);
	frame.file_write_seconds = ReadMetric<MetricIOTotalWriteTime>(metrics);
	frame.spilled_bytes = ReadMetric<MetricSystemTotalBytesSpilled>(metrics);
	frame.allocated_bytes = ReadMetric<MetricSystemTotalMemoryAllocated>(metrics);

	CaptureDatabaseGauges(context, frame);
	return frame;
}

FlowFrame FlowSnapshotCollector::CaptureBaseline(ClientContext &context) {
	FlowFrame frame;
	CaptureDatabaseGauges(context, frame);
	return frame;
}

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
