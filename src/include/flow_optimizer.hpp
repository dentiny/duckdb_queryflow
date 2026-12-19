#pragma once

namespace duckdb {

struct DBConfig;

//! Registers the optimizer extension that hands the optimized plan of every statement to the FlowClientState of the
//! connection. It runs after all of DuckDB's own optimizers, so it sees the plan that is executed
void RegisterFlowOptimizer(DBConfig &config);

} // namespace duckdb
