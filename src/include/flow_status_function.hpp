#pragma once

namespace duckdb {

class ExtensionLoader;

//! Registers query_flow_status(), which reports the effective configuration of the extension
void RegisterFlowStatusFunction(ExtensionLoader &loader);

} // namespace duckdb
