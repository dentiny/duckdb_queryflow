#pragma once

#include "flow_history.hpp"

#include "duckdb/common/common.hpp"

namespace duckdb {

class ExtensionLoader;

//! Registers query_flow_export_jsonl and query_flow_export_html, which write the queries of the history to a file,
//! see FlowJsonlWriter and FlowHtmlExporter
void RegisterFlowExportFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history);

} // namespace duckdb
