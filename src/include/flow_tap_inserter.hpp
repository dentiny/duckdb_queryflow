#pragma once

#include "flow_plan.hpp"

namespace duckdb {

class FlowThreadTracker;
class LogicalOperator;

//! Places a LogicalFlowTap on every child edge of the optimized plan that can be tapped without changing how DuckDB
//! plans and executes the query, and hands the counters of each tap to its edge of flow_plan, which must have been
//! extracted from this plan. Edges are left untapped wherever a tap could change the physical plan, the output of
//! EXPLAIN, or a plan kept beyond the query. With track_bytes, the taps also count the bytes of the rows. The taps
//! tell thread_tracker which edge each thread last passed a chunk along
void InsertFlowTaps(LogicalOperator &root, FlowPlan &flow_plan, bool track_bytes,
                    shared_ptr<FlowThreadTracker> thread_tracker);

} // namespace duckdb
