#pragma once

#include "flow_history.hpp"

#include "duckdb/common/common.hpp"

namespace duckdb {

class ExtensionLoader;

//! Registers query_flow_export_jsonl, which writes the queries of the history to a file, see FlowJsonlWriter
void RegisterFlowExportFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history);

} // namespace duckdb
