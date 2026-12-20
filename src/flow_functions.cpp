#include "flow_functions.hpp"

#include "flow_config.hpp"
#include "flow_export.hpp"
#include "flow_progress.hpp"
#include "flow_ui.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {

//===--------------------------------------------------------------------===//
// Shared helpers
//===--------------------------------------------------------------------===//

void AddColumns(vector<Identifier> &names, vector<LogicalType> &return_types,
                std::initializer_list<pair<const char *, LogicalType>> cols) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	names.reserve(cols.size());
	return_types.reserve(cols.size());
	for (auto &col : cols) {
		names.emplace_back(col.first);
		return_types.emplace_back(col.second);
	}
}

Value NullableId(idx_t id) {
	return id == DConstants::INVALID_INDEX ? Value(LogicalType::UBIGINT) : Value::UBIGINT(id);
}

Value NullableOptIdx(optional_idx val) {
	return val.IsValid() ? Value::UBIGINT(val.GetIndex()) : Value(LogicalType::UBIGINT);
}

optional_idx ParseOptionalQueryId(const TableFunctionBindInput &input, idx_t arg_index = 0) {
	if (input.inputs.size() <= arg_index) {
		return optional_idx();
	}
	if (input.inputs[arg_index].IsNull()) {
		throw InvalidInputException("query_id cannot be NULL");
	}
	return input.inputs[arg_index].GetValue<idx_t>();
}

vector<shared_ptr<const FlowQueryRecord>> FilterRecords(const FlowHistoryStore &history, optional_idx query_id) {
	vector<shared_ptr<const FlowQueryRecord>> result;
	for (auto &record : history.Snapshot()) {
		if (!query_id.IsValid() || record->query_id == query_id.GetIndex()) {
			result.push_back(record);
		}
	}
	return result;
}

struct FlowFunctionInfo : public TableFunctionInfo {
	FlowFunctionInfo(shared_ptr<FlowHistoryStore> history_p, shared_ptr<FlowSampler> sampler_p,
	                 const char *function_name_p = nullptr)
	    : history(std::move(history_p)), sampler(std::move(sampler_p)), function_name(function_name_p) {
	}

	shared_ptr<FlowHistoryStore> history;
	shared_ptr<FlowSampler> sampler;
	const char *function_name;
};

struct FlowOneShotState : public GlobalTableFunctionState {
	bool done = false;
};

//===--------------------------------------------------------------------===//
// query_flow_status()
//===--------------------------------------------------------------------===//

unique_ptr<FunctionData> StatusBind(ClientContext &context, TableFunctionBindInput &input,
                                    vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types,
	           {{"mode", LogicalType::VARCHAR},
	            {"enabled", LogicalType::BOOLEAN},
	            {"sample_ms", LogicalType::BIGINT},
	            {"max_history", LogicalType::BIGINT},
	            {"max_memory", LogicalType::VARCHAR},
	            {"track_bytes", LogicalType::BOOLEAN},
	            {"progress_bar", LogicalType::BOOLEAN}});
	return nullptr;
}

unique_ptr<GlobalTableFunctionState> OneShotInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<FlowOneShotState>();
}

void StatusFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowOneShotState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto config = FlowConfig::Get(context);
	output.data[0].Append(Value(FlowModeToString(config.mode)));
	output.data[1].Append(Value::BOOLEAN(config.Enabled()));
	output.data[2].Append(Value::BIGINT(config.sample_ms));
	output.data[3].Append(Value::BIGINT(config.max_history));
	output.data[4].Append(Value(StringUtil::BytesToHumanReadableString(config.max_memory)));
	output.data[5].Append(Value::BOOLEAN(config.track_bytes));
	output.data[6].Append(Value::BOOLEAN(config.progress_bar));
}

//===--------------------------------------------------------------------===//
// History table functions: history, frames, plan, plan_edges, edge_frames
//===--------------------------------------------------------------------===//

struct FlowBindData : public TableFunctionData {
	shared_ptr<FlowHistoryStore> history;
	shared_ptr<FlowSampler> sampler;
	//! Prefix of the error messages for export functions
	const char *function_name = nullptr;
	//! Only report or export this query, all queries if invalid
	optional_idx query_id;
	//! Columns of the terminal the progress lines are rendered for
	idx_t width = 80;
	string path;
	bool include_sql = false;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FlowBindData>(*this);
	}
	bool Equals(const FunctionData &other) const override {
		auto &o = other.Cast<FlowBindData>();
		return history == o.history && sampler == o.sampler && function_name == o.function_name &&
		       query_id == o.query_id && width == o.width && path == o.path && include_sql == o.include_sql;
	}
};

//! Scan position over the retained queries, resumed by every call of the table function
struct FlowHistoryState : public GlobalTableFunctionState {
	vector<shared_ptr<const FlowQueryRecord>> records;
	idx_t record_offset = 0;
	//! Plan or frame of the current record, for the functions listing the nodes or edges of plans or frames
	idx_t group_offset = 0;
	//! Frame of the current record, or node or edge of the current plan or frame
	idx_t item_offset = 0;
	//! The frames of the current record up to the current one, for query_flow_progress_lines
	FlowProgressWindow window;
};

//! Binds the optional query_id argument shared by the history functions
unique_ptr<FunctionData> BindHistoryData(TableFunctionBindInput &input) {
	auto bind = make_uniq<FlowBindData>();
	bind->history = input.info->Cast<FlowFunctionInfo>().history;
	bind->query_id = ParseOptionalQueryId(input);
	return std::move(bind);
}

unique_ptr<GlobalTableFunctionState> HistoryInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<FlowBindData>();
	auto state = make_uniq<FlowHistoryState>();
	state->records = FilterRecords(*bind_data.history, bind_data.query_id);
	return std::move(state);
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
		children.emplace_back("active_edge_id", NullableOptIdx(thread.active_edge_id));
		values.push_back(Value::STRUCT(std::move(children)));
	}
	return Value::LIST(ThreadFrameType(), std::move(values));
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

unique_ptr<FunctionData> HistoryBind(ClientContext &context, TableFunctionBindInput &input,
                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types,
	           {{"query_id", LogicalType::UBIGINT},
	            {"connection_id", LogicalType::UBIGINT},
	            {"status", LogicalType::VARCHAR},
	            {"mode", LogicalType::VARCHAR},
	            {"query", LogicalType::VARCHAR},
	            {"error", LogicalType::VARCHAR},
	            {"statement_count", LogicalType::UBIGINT},
	            {"duration_ms", LogicalType::DOUBLE},
	            {"sample_ms", LogicalType::UBIGINT},
	            {"memory_bytes", LogicalType::UBIGINT}});
	return BindHistoryData(input);
}

void HistoryFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	idx_t count = 0;
	while (state.record_offset < state.records.size() && count < STANDARD_VECTOR_SIZE) {
		auto &record = *state.records[state.record_offset++];
		output.data[0].Append(NullableId(record.query_id));
		output.data[1].Append(NullableId(record.connection_id));
		output.data[2].Append(Value(FlowQueryStatusToString(record.status)));
		output.data[3].Append(Value(FlowModeToString(record.mode)));
		output.data[4].Append(Value(record.query));
		output.data[5].Append(record.error.empty() ? Value(LogicalType::VARCHAR) : Value(record.error));
		output.data[6].Append(Value::UBIGINT(record.statement_count));
		output.data[7].Append(Value::DOUBLE(record.DurationMs()));
		output.data[8].Append(Value::UBIGINT(record.sample_ms));
		output.data[9].Append(Value::UBIGINT(record.MemoryUsage()));
		count++;
	}
}

unique_ptr<FunctionData> FramesBind(ClientContext &context, TableFunctionBindInput &input,
                                    vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types,
	           {{"query_id", LogicalType::UBIGINT},
	            {"frame_index", LogicalType::UBIGINT},
	            {"statement_index", LogicalType::UBIGINT},
	            {"stage", LogicalType::VARCHAR},
	            {"elapsed_ms", LogicalType::DOUBLE},
	            {"progress_percentage", LogicalType::DOUBLE},
	            {"progress_rows_processed", LogicalType::UBIGINT},
	            {"progress_rows_total", LogicalType::UBIGINT},
	            {"file_read_bytes", LogicalType::UBIGINT},
	            {"file_read_calls", LogicalType::UBIGINT},
	            {"file_read_seconds", LogicalType::DOUBLE},
	            {"file_write_bytes", LogicalType::UBIGINT},
	            {"file_write_calls", LogicalType::UBIGINT},
	            {"file_write_seconds", LogicalType::DOUBLE},
	            {"spilled_bytes", LogicalType::UBIGINT},
	            {"allocated_bytes", LogicalType::UBIGINT},
	            {"buffer_pool_used_bytes", LogicalType::UBIGINT},
	            {"temp_storage_used_bytes", LogicalType::UBIGINT},
	            {"cpu_time_ns", LogicalType::UBIGINT},
	            {"running_thread_count", LogicalType::UBIGINT},
	            {"threads", LogicalType::LIST(ThreadFrameType())}});
	return BindHistoryData(input);
}

void FramesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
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

unique_ptr<FunctionData> PlanBind(ClientContext &context, TableFunctionBindInput &input,
                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types,
	           {{"query_id", LogicalType::UBIGINT},
	            {"statement_index", LogicalType::UBIGINT},
	            {"node_id", LogicalType::UBIGINT},
	            {"operator_type", LogicalType::VARCHAR},
	            {"operator_name", LogicalType::VARCHAR},
	            {"estimated_cardinality", LogicalType::UBIGINT},
	            {"details", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)}});
	return BindHistoryData(input);
}

void PlanFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	ScanNestedItems(
	    state, GetPlans,
	    [](const shared_ptr<const FlowPlan> &plan) -> const vector<FlowPlanNode> & { return plan->nodes; },
	    [&](const FlowQueryRecord &record, idx_t, const shared_ptr<const FlowPlan> &plan, idx_t node_id,
	        const FlowPlanNode &node) {
		    output.data[0].Append(NullableId(record.query_id));
		    output.data[1].Append(Value::UBIGINT(plan->statement_index));
		    output.data[2].Append(Value::UBIGINT(node_id));
		    output.data[3].Append(Value(LogicalOperatorToString(node.operator_type)));
		    output.data[4].Append(Value(node.operator_name));
		    output.data[5].Append(NullableOptIdx(node.estimated_cardinality));
		    output.data[6].Append(Value::MAP(node.details));
	    });
}

unique_ptr<FunctionData> PlanEdgesBind(ClientContext &context, TableFunctionBindInput &input,
                                       vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types,
	           {{"query_id", LogicalType::UBIGINT},
	            {"statement_index", LogicalType::UBIGINT},
	            {"edge_id", LogicalType::UBIGINT},
	            {"producer_node_id", LogicalType::UBIGINT},
	            {"consumer_node_id", LogicalType::UBIGINT},
	            {"child_index", LogicalType::UBIGINT},
	            {"kind", LogicalType::VARCHAR},
	            {"join_side", LogicalType::VARCHAR},
	            {"tapped", LogicalType::BOOLEAN}});
	return BindHistoryData(input);
}

void PlanEdgesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	ScanNestedItems(
	    state, GetPlans,
	    [](const shared_ptr<const FlowPlan> &plan) -> const vector<FlowPlanEdge> & { return plan->edges; },
	    [&](const FlowQueryRecord &record, idx_t, const shared_ptr<const FlowPlan> &plan, idx_t edge_id,
	        const FlowPlanEdge &edge) {
		    output.data[0].Append(NullableId(record.query_id));
		    output.data[1].Append(Value::UBIGINT(plan->statement_index));
		    output.data[2].Append(Value::UBIGINT(edge_id));
		    output.data[3].Append(Value::UBIGINT(edge.producer_node_id));
		    output.data[4].Append(Value::UBIGINT(edge.consumer_node_id));
		    output.data[5].Append(NullableOptIdx(edge.child_index));
		    output.data[6].Append(Value(FlowPlanEdgeKindToString(edge.kind)));
		    output.data[7].Append(edge.join_side == FlowJoinSide::NONE ? Value(LogicalType::VARCHAR)
		                                                               : Value(FlowJoinSideToString(edge.join_side)));
		    output.data[8].Append(Value::BOOLEAN(edge.counters != nullptr));
	    });
}

unique_ptr<FunctionData> EdgeFramesBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types,
	           {{"query_id", LogicalType::UBIGINT},
	            {"frame_index", LogicalType::UBIGINT},
	            {"statement_index", LogicalType::UBIGINT},
	            {"edge_id", LogicalType::UBIGINT},
	            {"row_count", LogicalType::UBIGINT},
	            {"chunk_count", LogicalType::UBIGINT},
	            {"byte_count", LogicalType::UBIGINT}});
	return BindHistoryData(input);
}

void EdgeFramesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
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
		    output.data[6].Append(NullableOptIdx(edge.bytes));
	    });
}

//===--------------------------------------------------------------------===//
// query_flow_active()
//===--------------------------------------------------------------------===//

struct FlowActiveState : public GlobalTableFunctionState {
	vector<FlowActiveQuery> queries;
	//! When the queries were listed, on the TimePoint monotonic clock
	TimePoint now;
	idx_t offset = 0;
};

//! Growth of a cumulative counter per second between two frames, NULL if it cannot be computed
Value RatePerSecond(uint64_t latest, uint64_t previous, double seconds) {
	if (seconds <= 0 || latest < previous) {
		return Value(LogicalType::DOUBLE);
	}
	return Value::DOUBLE(static_cast<double>(latest - previous) / seconds);
}

unique_ptr<FunctionData> ActiveBind(ClientContext &context, TableFunctionBindInput &input,
                                    vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types,
	           {{"query_id", LogicalType::UBIGINT},
	            {"connection_id", LogicalType::UBIGINT},
	            {"mode", LogicalType::VARCHAR},
	            {"query", LogicalType::VARCHAR},
	            {"statement_index", LogicalType::UBIGINT},
	            {"stage", LogicalType::VARCHAR},
	            {"elapsed_ms", LogicalType::DOUBLE},
	            {"frame_count", LogicalType::UBIGINT},
	            {"frame_elapsed_ms", LogicalType::DOUBLE},
	            {"progress_percentage", LogicalType::DOUBLE},
	            {"cpu_time_ns", LogicalType::UBIGINT},
	            {"running_thread_count", LogicalType::UBIGINT},
	            {"cpu_cores", LogicalType::DOUBLE},
	            {"file_read_bytes", LogicalType::UBIGINT},
	            {"file_read_bytes_per_second", LogicalType::DOUBLE},
	            {"spilled_bytes", LogicalType::UBIGINT},
	            {"spilled_bytes_per_second", LogicalType::DOUBLE},
	            {"buffer_pool_used_bytes", LogicalType::UBIGINT}});
	auto bind = make_uniq<FlowBindData>();
	bind->sampler = input.info->Cast<FlowFunctionInfo>().sampler;
	return std::move(bind);
}

unique_ptr<GlobalTableFunctionState> ActiveInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<FlowBindData>();
	auto state = make_uniq<FlowActiveState>();
	state->queries = bind_data.sampler->Active();
	state->now = TimePoint::Tick();
	std::sort(state->queries.begin(), state->queries.end(),
	          [](const FlowActiveQuery &a, const FlowActiveQuery &b) { return a.query_id < b.query_id; });
	return std::move(state);
}

void ActiveFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowActiveState>();
	idx_t count = 0;
	while (state.offset < state.queries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &query = state.queries[state.offset++];
		auto &latest = query.latest_frame;
		Value cpu_cores(LogicalType::DOUBLE);
		Value file_read_rate(LogicalType::DOUBLE);
		Value spill_rate(LogicalType::DOUBLE);
		if (query.previous_frame) {
			auto &previous = *query.previous_frame;
			auto seconds = (latest.elapsed_ms - previous.elapsed_ms) / 1e3;
			auto cpu_ns_per_sec = RatePerSecond(latest.cpu_time_ns, previous.cpu_time_ns, seconds);
			if (!cpu_ns_per_sec.IsNull()) {
				cpu_cores = Value::DOUBLE(cpu_ns_per_sec.GetValue<double>() / 1e9);
			}
			file_read_rate = RatePerSecond(latest.file_read_bytes, previous.file_read_bytes, seconds);
			spill_rate = RatePerSecond(latest.spilled_bytes, previous.spilled_bytes, seconds);
		}
		output.data[0].Append(NullableId(query.query_id));
		output.data[1].Append(NullableId(query.connection_id));
		output.data[2].Append(Value(FlowModeToString(query.mode)));
		output.data[3].Append(Value(query.query));
		output.data[4].Append(Value::UBIGINT(query.statement_index));
		output.data[5].Append(Value(latest.stage));
		output.data[6].Append(Value::DOUBLE(TimePoint::ElapsedSeconds(query.start_time, state.now) * 1e3));
		output.data[7].Append(Value::UBIGINT(query.frame_count));
		output.data[8].Append(Value::DOUBLE(latest.elapsed_ms));
		output.data[9].Append(latest.progress_percentage < 0 ? Value(LogicalType::DOUBLE)
		                                                     : Value::DOUBLE(latest.progress_percentage));
		output.data[10].Append(Value::UBIGINT(latest.cpu_time_ns));
		output.data[11].Append(Value::UBIGINT(latest.running_thread_count));
		output.data[12].Append(cpu_cores);
		output.data[13].Append(Value::UBIGINT(latest.file_read_bytes));
		output.data[14].Append(file_read_rate);
		output.data[15].Append(Value::UBIGINT(latest.spilled_bytes));
		output.data[16].Append(spill_rate);
		output.data[17].Append(Value::UBIGINT(latest.buffer_pool_used_bytes));
		count++;
	}
}

//===--------------------------------------------------------------------===//
// query_flow_sparkline() & query_flow_progress_lines()
//===--------------------------------------------------------------------===//

//! Scales the bars to the largest value of each list, or to the max argument
void SparklineFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto lists = args.data[0].Values<VectorListType<double>>();
	auto has_max = args.ColumnCount() > 1;
	auto writer = FlatVector::Writer<string_t>(result, args.size());
	vector<double> values;
	auto write_row = [&](idx_t row, optional_ptr<const double> max) {
		auto list = lists[row];
		if (!list.IsValid()) {
			writer.WriteNull();
			return;
		}
		values.clear();
		double largest = 0;
		for (auto child : list.GetChildValues()) {
			auto value = child.IsValid() ? child.GetValue() : 0.0;
			values.push_back(value);
			largest = MaxValue(largest, value);
		}
		writer.WriteValue(string_t(FlowProgressLine::Sparkline(values, max ? *max : largest)));
	};
	if (!has_max) {
		for (idx_t row = 0; row < args.size(); row++) {
			write_row(row, nullptr);
		}
		return;
	}
	auto maxes = args.data[1].Values<double>();
	for (idx_t row = 0; row < args.size(); row++) {
		auto max = maxes[row];
		if (!max.IsValid()) {
			writer.WriteNull();
			continue;
		}
		auto max_value = max.GetValue();
		if (!(max_value > 0)) {
			throw InvalidInputException("query_flow_sparkline: max must be positive, got %f", max_value);
		}
		write_row(row, &max_value);
	}
}

unique_ptr<FunctionData> ProgressLinesBind(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types,
	           {{"query_id", LogicalType::UBIGINT},
	            {"frame_index", LogicalType::UBIGINT},
	            {"statement_index", LogicalType::UBIGINT},
	            {"elapsed_ms", LogicalType::DOUBLE},
	            {"cpu_cores", LogicalType::DOUBLE},
	            {"rows_per_second", LogicalType::DOUBLE},
	            {"file_read_bytes_per_second", LogicalType::DOUBLE},
	            {"line", LogicalType::VARCHAR}});
	auto bind = make_uniq<FlowBindData>();
	bind->history = input.info->Cast<FlowFunctionInfo>().history;
	bind->query_id = ParseOptionalQueryId(input);
	auto width_entry = input.named_parameters.find("width");
	if (width_entry != input.named_parameters.end()) {
		if (width_entry->second.IsNull() || width_entry->second.GetValue<int64_t>() < 1) {
			throw InvalidInputException("query_flow_progress_lines: width must be at least 1");
		}
		bind->width = width_entry->second.GetValue<idx_t>();
	}
	return std::move(bind);
}

Value NullableRate(const FlowProgressWindow &window, uint64_t FlowProgressSample::*counter, double scale = 1) {
	double rate;
	return window.TryRate(counter, rate) ? Value::DOUBLE(rate * scale) : Value(LogicalType::DOUBLE);
}

void ProgressLinesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<FlowBindData>();
	auto &state = data_p.global_state->Cast<FlowHistoryState>();
	idx_t count = 0;
	while (state.record_offset < state.records.size() && count < STANDARD_VECTOR_SIZE) {
		auto &record = *state.records[state.record_offset];
		if (state.item_offset >= record.frames.size()) {
			state.record_offset++;
			state.item_offset = 0;
			state.window = FlowProgressWindow();
			continue;
		}
		auto &frame = record.frames[state.item_offset];
		state.window.Add(FlowProgressSample::FromFrame(frame));
		// The threads that executed tasks of the query so far, the waveform of the live line uses the thread count
		auto line = FlowProgressLine::Render(frame.progress_percentage, frame.elapsed_ms, state.window,
		                                     frame.threads.size(), bind_data.width, false);
		output.data[0].Append(NullableId(record.query_id));
		output.data[1].Append(Value::UBIGINT(state.item_offset));
		output.data[2].Append(Value::UBIGINT(frame.statement_index));
		output.data[3].Append(Value::DOUBLE(frame.elapsed_ms));
		output.data[4].Append(NullableRate(state.window, &FlowProgressSample::cpu_time_ns, 1e-9));
		output.data[5].Append(NullableRate(state.window, &FlowProgressSample::rows_processed));
		output.data[6].Append(NullableRate(state.window, &FlowProgressSample::file_read_bytes));
		output.data[7].Append(Value(line));
		state.item_offset++;
		count++;
	}
}

//===--------------------------------------------------------------------===//
// query_flow_export_jsonl() & query_flow_export_html()
//===--------------------------------------------------------------------===//

//! Binds the arguments shared by the export functions: the path, the optional query_id and include_sql
unique_ptr<FunctionData> BindExportData(TableFunctionBindInput &input) {
	auto &info = input.info->Cast<FlowFunctionInfo>();
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("%s: path cannot be NULL", info.function_name);
	}
	auto bind = make_uniq<FlowBindData>();
	bind->history = info.history;
	bind->function_name = info.function_name;
	bind->path = input.inputs[0].GetValue<string>();
	bind->query_id = ParseOptionalQueryId(input, 1);
	auto entry = input.named_parameters.find("include_sql");
	if (entry != input.named_parameters.end()) {
		if (entry->second.IsNull()) {
			throw InvalidInputException("%s: include_sql cannot be NULL", info.function_name);
		}
		bind->include_sql = entry->second.GetValue<bool>();
	}
	return std::move(bind);
}

//! The queries to export, oldest first. Throws if the requested query is not in the history, before the file is
//! opened, which truncates it
vector<shared_ptr<const FlowQueryRecord>> SelectExportRecords(const FlowBindData &bind_data) {
	auto records = FilterRecords(*bind_data.history, bind_data.query_id);
	if (bind_data.query_id.IsValid() && records.empty()) {
		throw InvalidInputException("%s: query %llu is not in the history", bind_data.function_name,
		                            bind_data.query_id.GetIndex());
	}
	return records;
}

unique_ptr<FunctionData> ExportJsonlBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types,
	           {{"query_count", LogicalType::UBIGINT},
	            {"line_count", LogicalType::UBIGINT},
	            {"byte_count", LogicalType::UBIGINT}});
	return BindExportData(input);
}

void ExportJsonlFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<FlowBindData>();
	auto &state = data_p.global_state->Cast<FlowOneShotState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto records = SelectExportRecords(bind_data);
	auto &fs = FileSystem::GetFileSystem(context);
	BufferedFileWriter file(fs, bind_data.path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW,
	                        context);
	FlowJsonlWriter writer(file, bind_data.include_sql);
	for (auto &record : records) {
		writer.WriteQuery(*record);
	}
	file.Close();
	output.data[0].Append(Value::UBIGINT(records.size()));
	output.data[1].Append(Value::UBIGINT(writer.LineCount()));
	output.data[2].Append(Value::UBIGINT(file.GetTotalWritten()));
}

unique_ptr<FunctionData> ExportHtmlBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types, {{"query_count", LogicalType::UBIGINT}, {"byte_count", LogicalType::UBIGINT}});
	return BindExportData(input);
}

void ExportHtmlFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<FlowBindData>();
	auto &state = data_p.global_state->Cast<FlowOneShotState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto records = SelectExportRecords(bind_data);
	auto byte_count = FlowHtmlExporter::WriteFile(context, bind_data.path, records, bind_data.include_sql);
	output.data[0].Append(Value::UBIGINT(records.size()));
	output.data[1].Append(Value::UBIGINT(byte_count));
}

//===--------------------------------------------------------------------===//
// start_query_flow_ui() & stop_query_flow_ui()
//===--------------------------------------------------------------------===//

struct FlowUiFunctionInfo : public TableFunctionInfo {
	explicit FlowUiFunctionInfo(shared_ptr<FlowUi> ui_p) : ui(std::move(ui_p)) {
	}

	shared_ptr<FlowUi> ui;
};

struct FlowUiBindData : public TableFunctionData {
	shared_ptr<FlowUi> ui;
	int port = FlowUi::DEFAULT_PORT;
	bool include_sql = false;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FlowUiBindData>(*this);
	}
	bool Equals(const FunctionData &other) const override {
		auto &o = other.Cast<FlowUiBindData>();
		return ui == o.ui && port == o.port && include_sql == o.include_sql;
	}
};

unique_ptr<FunctionData> StartUiBind(ClientContext &context, TableFunctionBindInput &input,
                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types, {{"url", LogicalType::VARCHAR}, {"port", LogicalType::INTEGER}});
	auto bind = make_uniq<FlowUiBindData>();
	bind->ui = input.info->Cast<FlowUiFunctionInfo>().ui;
	auto port = input.named_parameters.find("port");
	if (port != input.named_parameters.end()) {
		if (port->second.IsNull()) {
			throw InvalidInputException("start_query_flow_ui: port cannot be NULL");
		}
		auto value = port->second.GetValue<int64_t>();
		if (value < 0 || value > 65535) {
			throw InvalidInputException("start_query_flow_ui: port must be between 0 and 65535, got %lld", value);
		}
		bind->port = NumericCast<int>(value);
	}
	auto include_sql = input.named_parameters.find("include_sql");
	if (include_sql != input.named_parameters.end()) {
		if (include_sql->second.IsNull()) {
			throw InvalidInputException("start_query_flow_ui: include_sql cannot be NULL");
		}
		bind->include_sql = include_sql->second.GetValue<bool>();
	}
	return std::move(bind);
}

void StartUiFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<FlowUiBindData>();
	auto &state = data_p.global_state->Cast<FlowOneShotState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto port = bind_data.ui->Start(bind_data.port, bind_data.include_sql);
	output.data[0].Append(Value(FlowUi::Url(port)));
	output.data[1].Append(Value::INTEGER(port));
}

unique_ptr<FunctionData> StopUiBind(ClientContext &context, TableFunctionBindInput &input,
                                    vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumns(names, return_types, {{"stopped", LogicalType::BOOLEAN}});
	auto bind = make_uniq<FlowUiBindData>();
	bind->ui = input.info->Cast<FlowUiFunctionInfo>().ui;
	return std::move(bind);
}

void StopUiFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<FlowUiBindData>();
	auto &state = data_p.global_state->Cast<FlowOneShotState>();
	if (state.done) {
		return;
	}
	state.done = true;
	output.data[0].Append(Value::BOOLEAN(bind_data.ui->Stop()));
}

//===--------------------------------------------------------------------===//
// Registration helpers
//===--------------------------------------------------------------------===//

void RegisterHistorySet(ExtensionLoader &loader, const char *name, table_function_t fn, table_function_bind_t bind,
                        const shared_ptr<FlowFunctionInfo> &info) {
	TableFunctionSet set(name);
	for (auto args : {vector<LogicalType>(), vector<LogicalType> {LogicalType::UBIGINT}}) {
		TableFunction f(std::move(args), fn, bind, HistoryInit);
		f.function_info = info;
		set.AddFunction(std::move(f));
	}
	loader.RegisterFunction(set);
}

void RegisterExportSet(ExtensionLoader &loader, const char *name, table_function_t fn, table_function_bind_t bind,
                       const shared_ptr<FlowHistoryStore> &history) {
	TableFunctionSet set(name);
	auto info = make_shared_ptr<FlowFunctionInfo>(history, nullptr, name);
	for (auto args : {vector<LogicalType> {LogicalType::VARCHAR},
	                  vector<LogicalType> {LogicalType::VARCHAR, LogicalType::UBIGINT}}) {
		TableFunction f(std::move(args), fn, bind, OneShotInit);
		f.GetSignature().WithTypedKwargs(
		    "options", [](TypedKwargs &options) { options.Add("include_sql", LogicalType::BOOLEAN); });
		f.function_info = info;
		set.AddFunction(std::move(f));
	}
	loader.RegisterFunction(set);
}

} // namespace

void RegisterFlowFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history,
                           shared_ptr<FlowSampler> sampler) {
	loader.RegisterFunction(TableFunction("query_flow_status", {}, StatusFunction, StatusBind, OneShotInit));

	auto history_info = make_shared_ptr<FlowFunctionInfo>(history, nullptr);
	RegisterHistorySet(loader, "query_flow_history", HistoryFunction, HistoryBind, history_info);
	RegisterHistorySet(loader, "query_flow_frames", FramesFunction, FramesBind, history_info);
	RegisterHistorySet(loader, "query_flow_plan", PlanFunction, PlanBind, history_info);
	RegisterHistorySet(loader, "query_flow_plan_edges", PlanEdgesFunction, PlanEdgesBind, history_info);
	RegisterHistorySet(loader, "query_flow_edge_frames", EdgeFramesFunction, EdgeFramesBind, history_info);

	TableFunction active_fn("query_flow_active", {}, ActiveFunction, ActiveBind, ActiveInit);
	active_fn.function_info = make_shared_ptr<FlowFunctionInfo>(nullptr, sampler);
	loader.RegisterFunction(active_fn);

	ScalarFunctionSet sparkline("query_flow_sparkline");
	sparkline.AddFunction(
	    ScalarFunction({LogicalType::LIST(LogicalType::DOUBLE)}, LogicalType::VARCHAR, SparklineFunction));
	ScalarFunction sparkline_with_max({LogicalType::LIST(LogicalType::DOUBLE), LogicalType::DOUBLE},
	                                  LogicalType::VARCHAR, SparklineFunction);
	sparkline_with_max.SetFallible();
	sparkline.AddFunction(std::move(sparkline_with_max));
	loader.RegisterFunction(sparkline);

	TableFunctionSet progress_lines("query_flow_progress_lines");
	for (auto args : {vector<LogicalType>(), vector<LogicalType> {LogicalType::UBIGINT}}) {
		TableFunction f(std::move(args), ProgressLinesFunction, ProgressLinesBind, HistoryInit);
		f.GetSignature().WithTypedKwargs("options",
		                                 [](TypedKwargs &options) { options.Add("width", LogicalType::BIGINT); });
		f.function_info = history_info;
		progress_lines.AddFunction(std::move(f));
	}
	loader.RegisterFunction(progress_lines);

	RegisterExportSet(loader, "query_flow_export_jsonl", ExportJsonlFunction, ExportJsonlBind, history);
	RegisterExportSet(loader, "query_flow_export_html", ExportHtmlFunction, ExportHtmlBind, history);

	auto ui_info = make_shared_ptr<FlowUiFunctionInfo>(make_shared_ptr<FlowUi>(history, sampler));
	TableFunction start_ui("start_query_flow_ui", {}, StartUiFunction, StartUiBind, OneShotInit);
	start_ui.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("port", LogicalType::BIGINT);
		options.Add("include_sql", LogicalType::BOOLEAN);
	});
	start_ui.function_info = ui_info;
	loader.RegisterFunction(start_ui);
	TableFunction stop_ui("stop_query_flow_ui", {}, StopUiFunction, StopUiBind, OneShotInit);
	stop_ui.function_info = ui_info;
	loader.RegisterFunction(stop_ui);
}

} // namespace duckdb
