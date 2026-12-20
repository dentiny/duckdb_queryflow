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

//! Scan position over the retained queries, resumed by every call of the table function
struct FlowHistoryState : public GlobalTableFunctionState {
	vector<shared_ptr<const FlowQueryRecord>> records;
	idx_t record_offset = 0;
	//! Plan or frame of the current record, for the functions listing the nodes or edges of plans or frames
	idx_t group_offset = 0;
	//! Frame of the current record, or node or edge of the current plan or frame
	idx_t item_offset = 0;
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
	children.emplace_back("active_edge_id", LogicalType::UBIGINT);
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
		children.emplace_back("active_edge_id", thread.active_edge_id.IsValid()
		                                            ? Value::UBIGINT(thread.active_edge_id.GetIndex())
		                                            : Value(LogicalType::UBIGINT));
		values.push_back(Value::STRUCT(std::move(children)));
	}
	return Value::LIST(ThreadFrameType(), std::move(values));
}

unique_ptr<FunctionData> FlowHistoryBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 9;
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
	names.emplace_back("sample_ms");
	return_types.emplace_back(LogicalType::UBIGINT);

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
		output.data[8].Append(Value::UBIGINT(record.sample_ms));
		state.record_offset++;
		count++;
	}
}

unique_ptr<FunctionData> FlowFramesBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 21;
	names.reserve(COLUMN_COUNT);
	return_types.reserve(COLUMN_COUNT);

	names.emplace_back("query_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("frame_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("statement_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("stage");
	return_types.emplace_back(LogicalType::VARCHAR);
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
		if (state.item_offset >= record.frames.size()) {
			state.record_offset++;
			state.item_offset = 0;
			continue;
		}
		auto &frame = record.frames[state.item_offset];
		output.data[0].Append(NullableId(record.query_id));
		output.data[1].Append(Value::UBIGINT(state.item_offset));
		output.data[2].Append(Value::UBIGINT(frame.statement_index));
		output.data[3].Append(Value(frame.stage));
		output.data[4].Append(Value::DOUBLE(frame.elapsed_ms));
		output.data[5].Append(frame.progress_percentage < 0 ? Value(LogicalType::DOUBLE)
		                                                    : Value::DOUBLE(frame.progress_percentage));
		output.data[6].Append(Value::UBIGINT(frame.progress_rows_processed));
		output.data[7].Append(Value::UBIGINT(frame.progress_rows_total));
		output.data[8].Append(Value::UBIGINT(frame.file_read_bytes));
		output.data[9].Append(Value::UBIGINT(frame.file_read_calls));
		output.data[10].Append(Value::DOUBLE(frame.file_read_seconds));
		output.data[11].Append(Value::UBIGINT(frame.file_write_bytes));
		output.data[12].Append(Value::UBIGINT(frame.file_write_calls));
		output.data[13].Append(Value::DOUBLE(frame.file_write_seconds));
		output.data[14].Append(Value::UBIGINT(frame.spilled_bytes));
		output.data[15].Append(Value::UBIGINT(frame.allocated_bytes));
		output.data[16].Append(Value::UBIGINT(frame.buffer_pool_used_bytes));
		output.data[17].Append(Value::UBIGINT(frame.temp_storage_used_bytes));
		output.data[18].Append(Value::UBIGINT(frame.cpu_time_ns));
		output.data[19].Append(Value::UBIGINT(frame.running_thread_count));
		output.data[20].Append(ThreadFramesValue(frame.threads));
		state.item_offset++;
		count++;
	}
}

//! Emits a row per item of every group of the retained queries, where GET_GROUPS returns the groups of a record (its
//! plans or frames), GET_ITEMS the items of a group (nodes or edges) and EMIT_ROW appends one item to the output
template <class GET_GROUPS, class GET_ITEMS, class EMIT_ROW>
void ScanNestedItems(FlowHistoryState &state, GET_GROUPS get_groups, GET_ITEMS get_items, EMIT_ROW emit_row) {
	idx_t count = 0;
	while (state.record_offset < state.records.size() && count < STANDARD_VECTOR_SIZE) {
		auto &record = *state.records[state.record_offset];
		auto &groups = get_groups(record);
		if (state.group_offset >= groups.size()) {
			state.record_offset++;
			state.group_offset = 0;
			state.item_offset = 0;
			continue;
		}
		auto &group = groups[state.group_offset];
		auto &items = get_items(group);
		if (state.item_offset >= items.size()) {
			state.group_offset++;
			state.item_offset = 0;
			continue;
		}
		emit_row(record, state.group_offset, group, state.item_offset, items[state.item_offset]);
		state.item_offset++;
		count++;
	}
}

const vector<shared_ptr<const FlowPlan>> &GetPlans(const FlowQueryRecord &record) {
	return record.plans;
}

unique_ptr<FunctionData> FlowPlanBind(ClientContext &context, TableFunctionBindInput &input,
                                      vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 7;
	names.reserve(COLUMN_COUNT);
	return_types.reserve(COLUMN_COUNT);

	names.emplace_back("query_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("statement_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("node_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("operator_type");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("operator_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("estimated_cardinality");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("details");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	return BindHistoryData(input);
}

void FlowPlanFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	ScanNestedItems(
	    state, GetPlans,
	    [](const shared_ptr<const FlowPlan> &plan) -> const vector<FlowPlanNode> & { return plan->nodes; },
	    [&](const FlowQueryRecord &record, idx_t, const shared_ptr<const FlowPlan> &plan_p, idx_t node_id,
	        const FlowPlanNode &node) {
		    auto &plan = *plan_p;
		    output.data[0].Append(NullableId(record.query_id));
		    output.data[1].Append(Value::UBIGINT(plan.statement_index));
		    output.data[2].Append(Value::UBIGINT(node_id));
		    output.data[3].Append(Value(LogicalOperatorToString(node.operator_type)));
		    output.data[4].Append(Value(node.operator_name));
		    output.data[5].Append(node.estimated_cardinality.IsValid()
		                              ? Value::UBIGINT(node.estimated_cardinality.GetIndex())
		                              : Value(LogicalType::UBIGINT));
		    output.data[6].Append(Value::MAP(node.details));
	    });
}

unique_ptr<FunctionData> FlowPlanEdgesBind(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 9;
	names.reserve(COLUMN_COUNT);
	return_types.reserve(COLUMN_COUNT);

	names.emplace_back("query_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("statement_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("edge_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("producer_node_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("consumer_node_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("child_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("kind");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("join_side");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("tapped");
	return_types.emplace_back(LogicalType::BOOLEAN);

	return BindHistoryData(input);
}

void FlowPlanEdgesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	ScanNestedItems(
	    state, GetPlans,
	    [](const shared_ptr<const FlowPlan> &plan) -> const vector<FlowPlanEdge> & { return plan->edges; },
	    [&](const FlowQueryRecord &record, idx_t, const shared_ptr<const FlowPlan> &plan_p, idx_t edge_id,
	        const FlowPlanEdge &edge) {
		    auto &plan = *plan_p;
		    output.data[0].Append(NullableId(record.query_id));
		    output.data[1].Append(Value::UBIGINT(plan.statement_index));
		    output.data[2].Append(Value::UBIGINT(edge_id));
		    output.data[3].Append(Value::UBIGINT(edge.producer_node_id));
		    output.data[4].Append(Value::UBIGINT(edge.consumer_node_id));
		    output.data[5].Append(edge.child_index.IsValid() ? Value::UBIGINT(edge.child_index.GetIndex())
		                                                     : Value(LogicalType::UBIGINT));
		    output.data[6].Append(Value(FlowPlanEdgeKindToString(edge.kind)));
		    output.data[7].Append(edge.join_side == FlowJoinSide::NONE ? Value(LogicalType::VARCHAR)
		                                                               : Value(FlowJoinSideToString(edge.join_side)));
		    output.data[8].Append(Value::BOOLEAN(edge.counters != nullptr));
	    });
}

unique_ptr<FunctionData> FlowEdgeFramesBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 7;
	names.reserve(COLUMN_COUNT);
	return_types.reserve(COLUMN_COUNT);

	names.emplace_back("query_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("frame_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("statement_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("edge_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("row_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("chunk_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("byte_count");
	return_types.emplace_back(LogicalType::UBIGINT);

	return BindHistoryData(input);
}

void FlowEdgeFramesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	ScanNestedItems(
	    state, [](const FlowQueryRecord &record) -> const vector<FlowFrame> & { return record.frames; },
	    [](const FlowFrame &frame) -> const vector<FlowEdgeFrame> & { return frame.edges; },
	    [&](const FlowQueryRecord &record, idx_t frame_index, const FlowFrame &frame, idx_t,
	        const FlowEdgeFrame &edge) {
		    output.data[0].Append(NullableId(record.query_id));
		    output.data[1].Append(Value::UBIGINT(frame_index));
		    output.data[2].Append(Value::UBIGINT(frame.statement_index));
		    output.data[3].Append(Value::UBIGINT(edge.edge_id));
		    output.data[4].Append(Value::UBIGINT(edge.rows));
		    output.data[5].Append(Value::UBIGINT(edge.chunks));
		    output.data[6].Append(edge.bytes.IsValid() ? Value::UBIGINT(edge.bytes.GetIndex())
		                                               : Value(LogicalType::UBIGINT));
	    });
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
	loader.RegisterFunction(CreateFunctionSet("query_flow_plan", FlowPlanFunction, FlowPlanBind, history));
	loader.RegisterFunction(
	    CreateFunctionSet("query_flow_plan_edges", FlowPlanEdgesFunction, FlowPlanEdgesBind, history));
	loader.RegisterFunction(
	    CreateFunctionSet("query_flow_edge_frames", FlowEdgeFramesFunction, FlowEdgeFramesBind, history));
}

} // namespace duckdb
