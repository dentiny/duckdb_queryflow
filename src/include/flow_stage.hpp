#pragma once

#include "flow_history.hpp"
#include "flow_plan.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {

struct FlowStage {
	static constexpr const char *PLANNING = "Planning";
	static constexpr const char *EXECUTING = "Executing";
	static constexpr const char *IDLE = "Idle";
	static constexpr const char *FINISHED = "Finished";

	static string Classify(optional_ptr<const FlowPlan> plan, const FlowFrame &frame,
	                       optional_ptr<const FlowFrame> previous);
};

} // namespace duckdb
