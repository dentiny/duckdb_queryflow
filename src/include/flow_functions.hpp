#pragma once

#include "flow_history.hpp"
#include "flow_sampler.hpp"

namespace duckdb {

class ExtensionLoader;

//! Registers all query_flow_* SQL table and scalar functions
void RegisterFlowFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history,
                           shared_ptr<FlowSampler> sampler);

} // namespace duckdb
