#include "flow_history_function.hpp"

#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {

struct FlowHistoryFunctionInfo : public TableFunctionInfo {
	explicit FlowHistoryFunctionInfo(shared_ptr<FlowHistoryStore> history_p) : history(std::move(history_p)) {
	}

	shared_ptr<FlowHistoryStore> history;
};

struct FlowHistoryBindData : public TableFunctionData {
	explicit FlowHistoryBindData(shared_ptr<FlowHistoryStore> history_p) : history(std::move(history_p)) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FlowHistoryBindData>(history);
	}
	bool Equals(const FunctionData &other) const override {
		return history == other.Cast<FlowHistoryBindData>().history;
	}

	shared_ptr<FlowHistoryStore> history;
};

struct FlowHistoryState : public GlobalTableFunctionState {
	vector<FlowQueryRecord> records;
	idx_t offset = 0;
};

unique_ptr<FunctionData> FlowHistoryBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 10;
	names.reserve(COLUMN_COUNT);
	return_types.reserve(COLUMN_COUNT);

	names.emplace_back("query_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("connection_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("status");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("mode");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("query");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("error");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("statement_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("start_time");
	return_types.emplace_back(LogicalType::TIMESTAMP_TZ);
	names.emplace_back("end_time");
	return_types.emplace_back(LogicalType::TIMESTAMP_TZ);
	names.emplace_back("duration_ms");
	return_types.emplace_back(LogicalType::DOUBLE);

	auto &info = input.info->Cast<FlowHistoryFunctionInfo>();
	return make_uniq<FlowHistoryBindData>(info.history);
}

unique_ptr<GlobalTableFunctionState> FlowHistoryInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<FlowHistoryBindData>();
	auto state = make_uniq<FlowHistoryState>();
	state->records = bind_data.history->Snapshot();
	return std::move(state);
}

Value NullableId(idx_t id) {
	return id == DConstants::INVALID_INDEX ? Value(LogicalType::UBIGINT) : Value::UBIGINT(id);
}

void FlowHistoryFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	idx_t count = 0;
	while (state.offset < state.records.size() && count < STANDARD_VECTOR_SIZE) {
		auto &record = state.records[state.offset];
		output.data[0].Append(NullableId(record.query_id));
		output.data[1].Append(NullableId(record.connection_id));
		output.data[2].Append(Value(FlowQueryStatusToString(record.status)));
		output.data[3].Append(Value(FlowModeToString(record.mode)));
		output.data[4].Append(Value(record.query));
		output.data[5].Append(record.error.empty() ? Value(LogicalType::VARCHAR) : Value(record.error));
		output.data[6].Append(Value::UBIGINT(record.statement_count));
		output.data[7].Append(Value::TIMESTAMPTZ(timestamp_tz_t(record.start_time)));
		output.data[8].Append(Value::TIMESTAMPTZ(timestamp_tz_t(record.end_time)));
		output.data[9].Append(Value::DOUBLE(static_cast<double>(record.end_ns - record.start_ns) / 1e6));
		state.offset++;
		count++;
	}
}

} // namespace

void RegisterFlowHistoryFunction(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history) {
	TableFunction history_function("query_flow_history", {}, FlowHistoryFunction, FlowHistoryBind, FlowHistoryInit);
	history_function.function_info = make_shared_ptr<FlowHistoryFunctionInfo>(std::move(history));
	loader.RegisterFunction(history_function);
}

} // namespace duckdb
