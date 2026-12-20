#pragma once

#include "flow_history.hpp"

#include "duckdb/common/common.hpp"

namespace duckdb {

class ExtensionLoader;

//! Registers query_flow_sparkline(), which draws a list of numbers as Braille bars, and query_flow_progress_lines(),
//! which replays the progress line of every frame of the queries in the history
void RegisterFlowProgressFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history);

} // namespace duckdb
