#include "flow_active_function.hpp"

#include "time_utils.hpp"

#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <algorithm>

namespace duckdb {

namespace {

struct FlowActiveFunctionInfo : public TableFunctionInfo {
	explicit FlowActiveFunctionInfo(shared_ptr<FlowSampler> sampler_p) : sampler(std::move(sampler_p)) {
	}

	shared_ptr<FlowSampler> sampler;
};

struct FlowActiveBindData : public TableFunctionData {
	explicit FlowActiveBindData(shared_ptr<FlowSampler> sampler_p) : sampler(std::move(sampler_p)) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FlowActiveBindData>(sampler);
	}
	bool Equals(const FunctionData &other) const override {
		return sampler == other.Cast<FlowActiveBindData>().sampler;
	}

	shared_ptr<FlowSampler> sampler;
};

struct FlowActiveState : public GlobalTableFunctionState {
	vector<FlowActiveQuery> queries;
	//! When the queries were listed, on the FlowMonotonicNanos time base
	int64_t now_ns = 0;
	idx_t offset = 0;
};

Value NullableId(idx_t id) {
	return id == DConstants::INVALID_INDEX ? Value(LogicalType::UBIGINT) : Value::UBIGINT(id);
}

//! Growth of a cumulative counter per second between two frames, NULL if it cannot be computed
Value RatePerSecond(uint64_t latest, uint64_t previous, double seconds) {
	if (seconds <= 0 || latest < previous) {
		return Value(LogicalType::DOUBLE);
	}
	return Value::DOUBLE(static_cast<double>(latest - previous) / seconds);
}

unique_ptr<FunctionData> FlowActiveBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 18;
	names.reserve(COLUMN_COUNT);
	return_types.reserve(COLUMN_COUNT);

	names.emplace_back("query_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("connection_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("mode");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("query");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("statement_index");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("stage");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("elapsed_ms");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("frame_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("frame_elapsed_ms");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("progress_percentage");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("cpu_time_ns");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("running_thread_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("cpu_cores");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("file_read_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("file_read_bytes_per_second");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("spilled_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("spilled_bytes_per_second");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("buffer_pool_used_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);

	return make_uniq<FlowActiveBindData>(input.info->Cast<FlowActiveFunctionInfo>().sampler);
}

unique_ptr<GlobalTableFunctionState> FlowActiveInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<FlowActiveBindData>();
	auto state = make_uniq<FlowActiveState>();
	state->queries = bind_data.sampler->Active();
	state->now_ns = FlowMonotonicNanos();
	std::sort(state->queries.begin(), state->queries.end(),
	          [](const FlowActiveQuery &a, const FlowActiveQuery &b) { return a.query_id < b.query_id; });
	return std::move(state);
}

void FlowActiveFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FlowActiveState>();
	idx_t count = 0;
	while (state.offset < state.queries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &query = state.queries[state.offset];
		auto &latest = query.latest_frame;
		Value cpu_cores(LogicalType::DOUBLE);
		Value file_read_rate(LogicalType::DOUBLE);
		Value spill_rate(LogicalType::DOUBLE);
		if (query.previous_frame) {
			auto &previous = *query.previous_frame;
			auto seconds = (latest.elapsed_ms - previous.elapsed_ms) / 1e3;
			auto cpu_ns_per_second = RatePerSecond(latest.cpu_time_ns, previous.cpu_time_ns, seconds);
			if (!cpu_ns_per_second.IsNull()) {
				cpu_cores = Value::DOUBLE(cpu_ns_per_second.GetValue<double>() / 1e9);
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
		output.data[6].Append(Value::DOUBLE(static_cast<double>(state.now_ns - query.start_ns) / 1e6));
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
		state.offset++;
		count++;
	}
}

} // namespace

void RegisterFlowActiveFunction(ExtensionLoader &loader, shared_ptr<FlowSampler> sampler) {
	TableFunction active_function("query_flow_active", {}, FlowActiveFunction, FlowActiveBind, FlowActiveInit);
	active_function.function_info = make_shared_ptr<FlowActiveFunctionInfo>(std::move(sampler));
	loader.RegisterFunction(active_function);
}

} // namespace duckdb
