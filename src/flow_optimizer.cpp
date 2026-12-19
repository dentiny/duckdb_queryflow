#include "flow_optimizer.hpp"

#include "flow_client_state.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"

namespace duckdb {

namespace {

void FlowOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	if (!plan) {
		return;
	}
	auto state = input.context.registered_state->Get<FlowClientState>(FlowClientState::STATE_KEY);
	if (state) {
		state->PlanOptimized(input.context, *plan);
	}
}

} // namespace

void RegisterFlowOptimizer(DBConfig &config) {
	OptimizerExtension extension;
	extension.optimize_function = FlowOptimize;
	OptimizerExtension::Register(config, std::move(extension));
}

} // namespace duckdb
