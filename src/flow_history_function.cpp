#include "flow_history_function.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional_idx.hpp"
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
	FlowHistoryBindData(shared_ptr<FlowHistoryStore> history_p, optional_idx query_id_p)
	    : history(std::move(history_p)), query_id(query_id_p) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FlowHistoryBindData>(history, query_id);
	}
	bool Equals(const FunctionData &other) const override {
		auto &other_data = other.Cast<FlowHistoryBindData>();
		return history == other_data.history && query_id == other_data.query_id;
	}

	shared_ptr<FlowHistoryStore> history;
	//! Only report this query, all queries if invalid
	optional_idx query_id;
};

struct FlowHistoryState : public GlobalTableFunctionState {
	vector<shared_ptr<const FlowQueryRecord>> records;
	idx_t record_offset = 0;
	idx_t frame_offset = 0;
};

//! Binds the optional query_id argument shared by the history functions
unique_ptr<FunctionData> BindHistoryData(TableFunctionBindInput &input) {
	auto &info = input.info->Cast<FlowHistoryFunctionInfo>();
	optional_idx query_id;
	if (!input.inputs.empty()) {
		if (input.inputs[0].IsNull()) {
			throw InvalidInputException("query_id cannot be NULL");
		}
		query_id = input.inputs[0].GetValue<idx_t>();
	}
	return make_uniq<FlowHistoryBindData>(info.history, query_id);
}

unique_ptr<GlobalTableFunctionState> FlowHistoryInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<FlowHistoryBindData>();
	auto state = make_uniq<FlowHistoryState>();
	for (auto &record : bind_data.history->Snapshot()) {
		if (!bind_data.query_id.IsValid() || record->query_id == bind_data.query_id.GetIndex()) {
			state->records.push_back(record);
		}
	}
	return std::move(state);
}

Value NullableId(idx_t id) {
	return id == DConstants::INVALID_INDEX ? Value(LogicalType::UBIGINT) : Value::UBIGINT(id);
}

LogicalType ThreadFrameType() {
	child_list_t<LogicalType> children;
	children.emplace_back("os_thread_id", LogicalType::UBIGINT);
	children.emplace_back("cpu_time_ns", LogicalType::UBIGINT);
	children.emplace_back("running", LogicalType::BOOLEAN);
	return LogicalType::STRUCT(std::move(children));
}

Value ThreadFramesValue(const vector<FlowThreadFrame> &threads) {
	vector<Value> values;
	values.reserve(threads.size());
	for (auto &thread : threads) {
		child_list_t<Value> children;
		children.emplace_back("os_thread_id", thread.os_thread_id == 0 ? Value(LogicalType::UBIGINT)
		                                                               : Value::UBIGINT(thread.os_thread_id));
		children.emplace_back("cpu_time_ns", Value::UBIGINT(thread.cpu_time_ns));
		children.emplace_back("running", Value::BOOLEAN(thread.running));
		values.push_back(Value::STRUCT(std::move(children)));
	}
	return Value::LIST(ThreadFrameType(), std::move(values));
}

unique_ptr<FunctionData> FlowHistoryBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 8;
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
	names.emplace_back("duration_ms");
	return_types.emplace_back(LogicalType::DOUBLE);

	return BindHistoryData(input);
}

void FlowHistoryFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	idx_t count = 0;
	while (state.record_offset < state.records.size() && count < STANDARD_VECTOR_SIZE) {
		auto &record = *state.records[state.record_offset];
		output.data[0].Append(NullableId(record.query_id));
		output.data[1].Append(NullableId(record.connection_id));
		output.data[2].Append(Value(FlowQueryStatusToString(record.status)));
		output.data[3].Append(Value(FlowModeToString(record.mode)));
		output.data[4].Append(Value(record.query));
		output.data[5].Append(record.error.empty() ? Value(LogicalType::VARCHAR) : Value(record.error));
		output.data[6].Append(Value::UBIGINT(record.statement_count));
		output.data[7].Append(Value::DOUBLE(static_cast<double>(record.end_ns - record.start_ns) / 1e6));
		state.record_offset++;
		count++;
	}
}

unique_ptr<FunctionData> FlowFramesBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 20;
	names.reserve(COLUMN_COUNT);
	return_types.reserve(COLUMN_COUNT);

	names.emplace_back("query_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("frame_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("statement_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("elapsed_ms");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("progress_percentage");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("progress_rows_processed");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("progress_rows_total");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("file_read_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("file_read_calls");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("file_read_seconds");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("file_write_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("file_write_calls");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("file_write_seconds");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("spilled_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("allocated_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("buffer_pool_used_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("temp_storage_used_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("cpu_time_ns");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("running_thread_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("threads");
	return_types.emplace_back(LogicalType::LIST(ThreadFrameType()));

	return BindHistoryData(input);
}

void FlowFramesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	idx_t count = 0;
	while (state.record_offset < state.records.size() && count < STANDARD_VECTOR_SIZE) {
		auto &record = *state.records[state.record_offset];
		if (state.frame_offset >= record.frames.size()) {
			state.record_offset++;
			state.frame_offset = 0;
			continue;
		}
		auto &frame = record.frames[state.frame_offset];
		output.data[0].Append(NullableId(record.query_id));
		output.data[1].Append(Value::UBIGINT(state.frame_offset));
		output.data[2].Append(Value::UBIGINT(frame.statement_index));
		output.data[3].Append(Value::DOUBLE(frame.elapsed_ms));
		output.data[4].Append(frame.progress_percentage < 0 ? Value(LogicalType::DOUBLE)
		                                                    : Value::DOUBLE(frame.progress_percentage));
		output.data[5].Append(Value::UBIGINT(frame.progress_rows_processed));
		output.data[6].Append(Value::UBIGINT(frame.progress_rows_total));
		output.data[7].Append(Value::UBIGINT(frame.file_read_bytes));
		output.data[8].Append(Value::UBIGINT(frame.file_read_calls));
		output.data[9].Append(Value::DOUBLE(frame.file_read_seconds));
		output.data[10].Append(Value::UBIGINT(frame.file_write_bytes));
		output.data[11].Append(Value::UBIGINT(frame.file_write_calls));
		output.data[12].Append(Value::DOUBLE(frame.file_write_seconds));
		output.data[13].Append(Value::UBIGINT(frame.spilled_bytes));
		output.data[14].Append(Value::UBIGINT(frame.allocated_bytes));
		output.data[15].Append(Value::UBIGINT(frame.buffer_pool_used_bytes));
		output.data[16].Append(Value::UBIGINT(frame.temp_storage_used_bytes));
		output.data[17].Append(Value::UBIGINT(frame.cpu_time_ns));
		output.data[18].Append(Value::UBIGINT(frame.running_thread_count));
		output.data[19].Append(ThreadFramesValue(frame.threads));
		state.frame_offset++;
		count++;
	}
}

TableFunctionSet CreateFunctionSet(const char *name, table_function_t function, table_function_bind_t bind,
                                   const shared_ptr<FlowHistoryStore> &history) {
	TableFunctionSet set(name);
	TableFunction all_queries({}, function, bind, FlowHistoryInit);
	TableFunction one_query({LogicalType::UBIGINT}, function, bind, FlowHistoryInit);
	all_queries.function_info = make_shared_ptr<FlowHistoryFunctionInfo>(history);
	one_query.function_info = all_queries.function_info;
	set.AddFunction(std::move(all_queries));
	set.AddFunction(std::move(one_query));
	return set;
}

} // namespace

void RegisterFlowHistoryFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history) {
	loader.RegisterFunction(CreateFunctionSet("query_flow_history", FlowHistoryFunction, FlowHistoryBind, history));
	loader.RegisterFunction(CreateFunctionSet("query_flow_frames", FlowFramesFunction, FlowFramesBind, history));
}

} // namespace duckdb
