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

} // namespace

FlowFrame FlowSnapshotCollector::Capture(ClientContext &context, int64_t query_start_ns) {
	FlowFrame frame;
	frame.t_ms = static_cast<double>(FlowMonotonicNanos() - query_start_ns) / 1e6;

	auto progress = context.GetQueryProgress();
	frame.progress_percentage = progress.GetPercentage();
	frame.rows_processed = progress.GetRowsProcessed();
	frame.total_rows_to_process = progress.GetTotalRowsToProcess();

	auto metrics = context.GetLiveQueryMetrics();
	frame.bytes_read = ReadMetric<MetricIOTotalBytesRead>(metrics);
	frame.bytes_written = ReadMetric<MetricIOTotalBytesWritten>(metrics);
	frame.read_operations = ReadMetric<MetricIOTotalReadOperations>(metrics);
	frame.write_operations = ReadMetric<MetricIOTotalWriteOperations>(metrics);
	frame.read_time_s = ReadMetric<MetricIOTotalReadTime>(metrics);
	frame.write_time_s = ReadMetric<MetricIOTotalWriteTime>(metrics);
	frame.bytes_spilled = ReadMetric<MetricSystemTotalBytesSpilled>(metrics);
	frame.memory_allocated = ReadMetric<MetricSystemTotalMemoryAllocated>(metrics);

	auto &buffer_manager = BufferManager::GetBufferManager(context);
	// Without flushing the per-thread caches the reading is off by at most 2 MiB, but takes a single atomic load
	frame.buffer_pool_memory = buffer_manager.GetBufferPool().GetUsedMemory(false);
	frame.temp_storage_bytes = buffer_manager.GetUsedSwap();
	return frame;
}

} // namespace duckdb
