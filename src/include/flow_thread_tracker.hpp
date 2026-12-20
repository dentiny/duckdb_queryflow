#pragma once

#include "flow_history.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/thread_annotation.hpp"

namespace duckdb {

//! Tracks OS threads executing tasks of one connection's query, attributing CPU time and active tapped edge
class FlowThreadTracker {
public:
	void Begin() DUCKDB_EXCLUDES(lock);
	void End() DUCKDB_EXCLUDES(lock);

	void TaskStart() DUCKDB_EXCLUDES(lock);
	void TaskStop() DUCKDB_EXCLUDES(lock);
	void SetActiveEdge(idx_t edge_id) DUCKDB_EXCLUDES(lock);

	void Capture(FlowFrame &frame) const DUCKDB_EXCLUDES(lock);

private:
	using ActiveEdgeSlot = atomic<idx_t>;

	struct CpuClock {
		bool supported = false;
		uint64_t os_thread_id = 0;
		int64_t native_clock = 0;

		static const CpuClock &Current();
		bool TryReadCpuNanos(uint64_t &cpu_ns) const;
	};

	struct TrackedThread {
		thread_id id;
		CpuClock clock;
		shared_ptr<ActiveEdgeSlot> active_edge;
		uint64_t finished_cpu_ns = 0;
		uint64_t step_start_cpu_ns = 0;
		bool step_start_cpu_known = false;
		idx_t step_depth = 0;
	};

	optional_ptr<TrackedThread> Find(thread_id id) DUCKDB_REQUIRES(lock);
	void CacheActiveEdgeSlot(optional_ptr<TrackedThread> thread) DUCKDB_REQUIRES(lock);

	atomic<bool> tracking {false};
	atomic<uint64_t> generation {0};
	mutable annotated_mutex lock;
	vector<TrackedThread> threads DUCKDB_GUARDED_BY(lock);
};

} // namespace duckdb
