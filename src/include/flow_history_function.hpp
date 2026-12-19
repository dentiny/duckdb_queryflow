#pragma once

#include "flow_history.hpp"

#include "duckdb.hpp"

namespace duckdb {

class ExtensionLoader;

//! Registers query_flow_history(), which lists the queries retained in the history, oldest first
void RegisterFlowHistoryFunction(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history);

} // namespace duckdb
