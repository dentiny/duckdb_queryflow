#pragma once

#include "flow_history.hpp"
#include "flow_thread_tracker.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/condition_variable.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/thread_annotation.hpp"
#include "duckdb/common/time_point.hpp"

namespace duckdb {

class ClientContext;

struct FlowActiveQuery {
	idx_t query_id = DConstants::INVALID_INDEX;
	connection_t connection_id = DConstants::INVALID_INDEX;
	string query;
	FlowMode mode = FlowMode::OFF;
	idx_t statement_index = 0;
	TimePoint start_time;
	idx_t frame_count = 0;
	FlowFrame latest_frame;
	unique_ptr<FlowFrame> previous_frame;
};

//! Periodically samples all observed queries on a background thread
class FlowSampler {
public:
	static constexpr idx_t MAX_FRAMES_PER_QUERY = 4096;

	FlowSampler() = default;
	~FlowSampler();

	void Begin(ClientContext &context, unique_ptr<FlowQueryRecord> record, shared_ptr<FlowThreadTracker> thread_tracker,
	           idx_t sample_ms) DUCKDB_EXCLUDES(lock);
	void StatementBegin(ClientContext &context) DUCKDB_EXCLUDES(lock);
	void SetStatementPlan(ClientContext &context, unique_ptr<FlowPlan> plan) DUCKDB_EXCLUDES(lock);
	unique_ptr<FlowQueryRecord> End(ClientContext &context) DUCKDB_EXCLUDES(lock);
	vector<FlowActiveQuery> Active() DUCKDB_EXCLUDES(lock);
	unique_ptr<FlowFrame> Latest(ClientContext &context) DUCKDB_EXCLUDES(lock);
	unique_ptr<FlowQueryRecord> Snapshot(ClientContext &context) DUCKDB_EXCLUDES(lock);

	static idx_t CurrentStatementIndex(const FlowQueryRecord &record);
	static void CaptureEdges(const FlowQueryRecord &record, FlowFrame &frame);
	static void ClassifyStage(const FlowQueryRecord &record, FlowFrame &frame);

private:
	struct ObservedQuery {
		unique_ptr<FlowQueryRecord> record;
		shared_ptr<FlowThreadTracker> thread_tracker;
		idx_t sample_ms = 0;
		idx_t stride = 1;
		idx_t ticks = 0;
	};

	void Run() DUCKDB_EXCLUDES(lock);
	void SampleAll() DUCKDB_REQUIRES(lock);
	idx_t NextIntervalMs() const DUCKDB_REQUIRES(lock);
	static void AppendFrame(ObservedQuery &query, FlowFrame frame);

	annotated_mutex lock;
	condition_variable wakeup;
	bool shutdown DUCKDB_GUARDED_BY(lock) = false;
	reference_map_t<ClientContext, ObservedQuery> queries DUCKDB_GUARDED_BY(lock);
	unique_ptr<thread> sampler_thread DUCKDB_GUARDED_BY(lock);
};

} // namespace duckdb
