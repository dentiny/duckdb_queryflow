#pragma once

#include "flow_history.hpp"

namespace duckdb {

class ExtensionLoader;

//! Registers the functions that read the history, oldest query first, each optionally restricted to one query_id:
//! query_flow_history() lists the queries and query_flow_frames() their sampled frames
void RegisterFlowHistoryFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history);

} // namespace duckdb
