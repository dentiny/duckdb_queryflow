#include "flow_status_function.hpp"

#include "flow_config.hpp"

#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {

struct FlowStatusState : public GlobalTableFunctionState {
	bool finished = false;
};

unique_ptr<FunctionData> FlowStatusBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 6;
	names.reserve(COLUMN_COUNT);
	return_types.reserve(COLUMN_COUNT);

	names.emplace_back("mode");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("enabled");
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("sample_ms");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("max_history");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("track_bytes");
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("progress_bar");
	return_types.emplace_back(LogicalType::BOOLEAN);
	return nullptr;
}

unique_ptr<GlobalTableFunctionState> FlowStatusInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<FlowStatusState>();
}

void FlowStatusFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowStatusState>();
	if (state.finished) {
		return;
	}
	state.finished = true;

	auto config = FlowConfig::Get(context);
	output.data[0].Append(Value(FlowModeToString(config.mode)));
	output.data[1].Append(Value::BOOLEAN(config.Enabled()));
	output.data[2].Append(Value::BIGINT(config.sample_ms));
	output.data[3].Append(Value::BIGINT(config.max_history));
	output.data[4].Append(Value::BOOLEAN(config.track_bytes));
	output.data[5].Append(Value::BOOLEAN(config.progress_bar));
}

} // namespace

void RegisterFlowStatusFunction(ExtensionLoader &loader) {
	TableFunction status_function("query_flow_status", {}, FlowStatusFunction, FlowStatusBind, FlowStatusInit);
	loader.RegisterFunction(status_function);
}

} // namespace duckdb
