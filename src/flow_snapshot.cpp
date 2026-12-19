#include "flow_snapshot.hpp"

#include "time_utils.hpp"

#include "duckdb/common/enums/metric_type.hpp"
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

FlowFrame FlowSnapshotCollector::Capture(ClientContext &context, int64_t query_start_ns) {
	FlowFrame frame;
	frame.elapsed_ms = static_cast<double>(FlowMonotonicNanos() - query_start_ns) / 1e6;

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

} // namespace duckdb
