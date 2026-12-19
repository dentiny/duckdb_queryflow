#pragma once

#include "flow_history.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/condition_variable.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/thread.hpp"

namespace duckdb {

class ClientContext;

//! Periodically captures a frame of every observed query on a background thread, which starts with the first
//! observed query and sleeps while none is running.
//! A query is observed between Begin and End, both called by the connection running it. The sampler only touches a
//! ClientContext while holding its lock and while the query is observed, so End also waits for an in-flight capture
//! and the sampler never needs to own a connection
class FlowSampler {
public:
	//! Frames kept per query. When reached, every other frame is dropped and the query is sampled half as often
	static constexpr idx_t MAX_FRAMES_PER_QUERY = 4096;

	FlowSampler() = default;
	~FlowSampler();

	void Begin(ClientContext &context, unique_ptr<FlowQueryRecord> record, idx_t sample_ms);
	void StatementBegin(ClientContext &context);
	//! Stops observing the query of the context and returns its record, or null if it is not observed
	unique_ptr<FlowQueryRecord> End(ClientContext &context);

	static idx_t CurrentStatementIndex(const FlowQueryRecord &record);

private:
	struct ObservedQuery {
		unique_ptr<FlowQueryRecord> record;
		idx_t sample_ms = 0;
		//! Only every stride-th tick samples the query, doubled every time its frames are thinned out
		idx_t stride = 1;
		idx_t ticks = 0;
	};

	void Run();
	void SampleAll();
	idx_t NextIntervalMs() const;
	static void AppendFrame(ObservedQuery &query, FlowFrame frame);

	mutex lock;
	condition_variable wakeup;
	bool shutdown = false;
	reference_map_t<ClientContext, ObservedQuery> queries;
	unique_ptr<thread> sampler_thread;
};

} // namespace duckdb
