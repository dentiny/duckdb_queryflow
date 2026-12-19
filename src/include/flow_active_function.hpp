#pragma once

#include "flow_sampler.hpp"

namespace duckdb {

class ExtensionLoader;

//! Registers query_flow_active(), which reports the observed queries running on any connection, including the query
//! calling it, with the metrics of their latest frame and the rates since the frame before
void RegisterFlowActiveFunction(ExtensionLoader &loader, shared_ptr<FlowSampler> sampler);

} // namespace duckdb
