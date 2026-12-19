#pragma once

#include "flow_snapshot.hpp"
#include "flow_thread_cpu.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/thread_annotation.hpp"

#include <thread>

namespace duckdb {

//! Tracks the OS threads executing tasks of the query running on one connection, and the CPU time they spend on it.
//! DuckDB's worker threads are pooled and interleave tasks of all queries, so only the CPU time between TaskStart and
//! TaskStop, which the worker calls around every task step of the query, is attributed to the query
class FlowThreadTracker {
public:
	//! Starts tracking a new query, forgetting the threads of the previous one
	void Begin() DUCKDB_EXCLUDES(lock);
	//! Stops tracking. The tracked threads are kept for Capture until the next Begin
	void End() DUCKDB_EXCLUDES(lock);

	//! Called on the worker thread when it starts and stops a task step of the query. No-op while not tracking
	void TaskStart() DUCKDB_EXCLUDES(lock);
	void TaskStop() DUCKDB_EXCLUDES(lock);
	//! Called on the worker thread by a tap of the query for every chunk going through it, to record the edge as the
	//! last one the thread passed a chunk along. Only takes the lock the first time a thread calls it for a query
	void SetActiveEdge(idx_t edge_id) DUCKDB_EXCLUDES(lock);

	//! Fills the CPU and thread fields of the frame
	void Capture(FlowFrame &frame) const DUCKDB_EXCLUDES(lock);

private:
	//! Last edge the thread passed a chunk along during its current task step, INVALID_INDEX if none yet. Shared with
	//! the cache of the thread, which can outlive the tracked thread
	using ActiveEdgeSlot = atomic<idx_t>;

	struct TrackedThread {
		std::thread::id thread_id;
		FlowThreadCpuClock clock;
		shared_ptr<ActiveEdgeSlot> active_edge;
		//! CPU time of the task steps the thread finished
		uint64_t finished_cpu_ns = 0;
		//! CPU clock of the thread when its current task step started, if it could be read
		uint64_t step_start_cpu_ns = 0;
		bool step_start_cpu_known = false;
		//! Nesting depth of the task steps the thread is executing for the query, 0 while it is idle or busy with
		//! another query
		idx_t step_depth = 0;
	};

	optional_ptr<TrackedThread> Find(std::thread::id thread_id) DUCKDB_REQUIRES(lock);
	//! Caches the slot of the calling thread for the current query, null if the thread is not tracked
	void CacheActiveEdgeSlot(optional_ptr<TrackedThread> thread) DUCKDB_REQUIRES(lock);

	//! Lets the task hooks of unobserved queries return without taking the lock. Only written under the lock
	atomic<bool> tracking {false};
	//! Unique among the queries tracked by all trackers, so that a thread can tell its cached slot belongs to another
	//! query. Only written under the lock
	atomic<uint64_t> generation {0};
	mutable annotated_mutex lock;
	vector<TrackedThread> threads DUCKDB_GUARDED_BY(lock);
};

} // namespace duckdb
