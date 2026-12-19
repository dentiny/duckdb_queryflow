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

	//! Fills the CPU and thread fields of the frame
	void Capture(FlowFrame &frame) const DUCKDB_EXCLUDES(lock);

private:
	struct TrackedThread {
		std::thread::id thread_id;
		FlowThreadCpuClock clock;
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

	//! Lets the task hooks of unobserved queries return without taking the lock. Only written under the lock
	atomic<bool> tracking {false};
	mutable annotated_mutex lock;
	vector<TrackedThread> threads DUCKDB_GUARDED_BY(lock);
};

} // namespace duckdb
