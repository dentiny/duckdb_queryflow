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

//! Heap memory of a frame, beyond the FlowFrame itself
idx_t FrameMemory(const FlowFrame &frame) {
	return frame.stage.size() + frame.threads.capacity() * sizeof(FlowThreadFrame) +
	       frame.edges.capacity() * sizeof(FlowEdgeFrame);
}

idx_t PlanMemory(const FlowPlan &plan) {
	idx_t memory = sizeof(FlowPlan) + plan.nodes.capacity() * sizeof(FlowPlanNode) +
	               plan.edges.capacity() * sizeof(FlowPlanEdge) + plan.tapped_edge_ids.capacity() * sizeof(idx_t);
	for (auto &node : plan.nodes) {
		memory += node.operator_name.size();
		for (auto &detail : node.details) {
			// The map keeps each entry in a vector and its key in an index
			memory += sizeof(detail) + sizeof(string) + 2 * detail.first.size() + detail.second.size();
		}
	}
	for (auto &edge : plan.edges) {
		if (edge.counters) {
			memory += sizeof(FlowEdgeCounters);
		}
	}
	return memory;
}

//! Keeps the baseline frame, every other frame after it, and the final frame
void ThinFrames(FlowQueryRecord &record) {
	auto &frames = record.frames;
	D_ASSERT(frames.size() > 2);
	idx_t kept = 1;
	for (idx_t i = 2; i + 1 < frames.size(); i += 2) {
		frames[kept++] = std::move(frames[i]);
	}
	frames[kept++] = std::move(frames.back());
	frames.resize(kept);
	frames.shrink_to_fit();
	record.sample_ms *= 2;
}

} // namespace

idx_t FlowQueryRecord::MemoryUsage() const {
	idx_t memory = sizeof(FlowQueryRecord) + query.size() + error.size() + frames.capacity() * sizeof(FlowFrame) +
	               plans.capacity() * sizeof(shared_ptr<const FlowPlan>);
	for (auto &frame : frames) {
		memory += FrameMemory(frame);
	}
	for (auto &plan : plans) {
		memory += PlanMemory(*plan);
	}
	return memory;
}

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

void FlowHistoryStore::Fit(FlowQueryRecord &record, idx_t max_memory) {
	record.frames.shrink_to_fit();
	while (record.frames.size() > 2 && record.MemoryUsage() > max_memory) {
		ThinFrames(record);
	}
}

void FlowHistoryStore::Push(shared_ptr<const FlowQueryRecord> record, idx_t max_history, idx_t max_memory) {
	D_ASSERT(max_history > 0);
	auto record_memory = record->MemoryUsage();
	annotated_lock_guard<annotated_mutex> guard(lock);
	records.push_back(Entry {std::move(record), record_memory});
	memory_usage += record_memory;
	while (records.size() > max_history || (records.size() > 1 && memory_usage > max_memory)) {
		memory_usage -= records.front().memory_usage;
		records.pop_front();
	}
}

vector<shared_ptr<const FlowQueryRecord>> FlowHistoryStore::Snapshot() const {
	annotated_lock_guard<annotated_mutex> guard(lock);
	vector<shared_ptr<const FlowQueryRecord>> result;
	result.reserve(records.size());
	for (auto &entry : records) {
		result.push_back(entry.record);
	}
	return result;
}

} // namespace duckdb
