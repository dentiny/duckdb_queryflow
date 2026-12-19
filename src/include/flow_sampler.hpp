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

	//! Body of the sampler thread: sleeps until a query is observed, then calls SampleAll every NextIntervalMs until
	//! shutdown. Holds the lock except while waiting
	void Run();
	//! Captures one frame of every observed query that is due on this tick. Called with the lock held
	void SampleAll();
	//! The smallest sample_ms of the observed queries, so each of them is sampled at least as often as it asked for.
	//! Called with the lock held and at least one query observed
	idx_t NextIntervalMs() const;
	//! Appends a frame to the query, first thinning out its frames and doubling its stride if MAX_FRAMES_PER_QUERY is
	//! reached
	static void AppendFrame(ObservedQuery &query, FlowFrame frame);

	mutex lock;
	condition_variable wakeup;
	bool shutdown = false;
	reference_map_t<ClientContext, ObservedQuery> queries;
	unique_ptr<thread> sampler_thread;
};

} // namespace duckdb
