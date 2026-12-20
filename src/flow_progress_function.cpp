#include "flow_progress_function.hpp"

#include "flow_progress_line.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {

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

struct FlowProgressLinesFunctionInfo : public TableFunctionInfo {
	explicit FlowProgressLinesFunctionInfo(shared_ptr<FlowHistoryStore> history_p) : history(std::move(history_p)) {
	}

	shared_ptr<FlowHistoryStore> history;
};

struct FlowProgressLinesBindData : public TableFunctionData {
	FlowProgressLinesBindData(shared_ptr<FlowHistoryStore> history_p, optional_idx query_id_p, idx_t width_p)
	    : history(std::move(history_p)), query_id(query_id_p), width(width_p) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FlowProgressLinesBindData>(history, query_id, width);
	}
	bool Equals(const FunctionData &other) const override {
		auto &other_data = other.Cast<FlowProgressLinesBindData>();
		return history == other_data.history && query_id == other_data.query_id && width == other_data.width;
	}

	shared_ptr<FlowHistoryStore> history;
	//! Only replay this query, all queries if invalid
	optional_idx query_id;
	//! Columns of the terminal the lines are rendered for
	idx_t width;
};

struct FlowProgressLinesState : public GlobalTableFunctionState {
	vector<shared_ptr<const FlowQueryRecord>> records;
	idx_t record_offset = 0;
	idx_t frame_offset = 0;
	//! The frames of the current record up to the current one
	FlowProgressWindow window;
};

constexpr idx_t DEFAULT_WIDTH = 80;

unique_ptr<FunctionData> FlowProgressLinesBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 8;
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
	names.emplace_back("cpu_cores");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("rows_per_second");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("file_read_bytes_per_second");
	return_types.emplace_back(LogicalType::DOUBLE);
	names.emplace_back("line");
	return_types.emplace_back(LogicalType::VARCHAR);

	optional_idx query_id;
	if (!input.inputs.empty()) {
		if (input.inputs[0].IsNull()) {
			throw InvalidInputException("query_id cannot be NULL");
		}
		query_id = input.inputs[0].GetValue<idx_t>();
	}
	idx_t width = DEFAULT_WIDTH;
	auto width_entry = input.named_parameters.find("width");
	if (width_entry != input.named_parameters.end()) {
		if (width_entry->second.IsNull() || width_entry->second.GetValue<int64_t>() < 1) {
			throw InvalidInputException("query_flow_progress_lines: width must be at least 1");
		}
		width = width_entry->second.GetValue<idx_t>();
	}
	auto &info = input.info->Cast<FlowProgressLinesFunctionInfo>();
	return make_uniq<FlowProgressLinesBindData>(info.history, query_id, width);
}

unique_ptr<GlobalTableFunctionState> FlowProgressLinesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<FlowProgressLinesBindData>();
	auto state = make_uniq<FlowProgressLinesState>();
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

Value NullableRate(const FlowProgressWindow &window, uint64_t FlowProgressSample::*counter, double scale = 1) {
	double rate;
	return window.TryRate(counter, rate) ? Value::DOUBLE(rate * scale) : Value(LogicalType::DOUBLE);
}

void FlowProgressLinesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<FlowProgressLinesBindData>();
	auto &state = data_p.global_state->Cast<FlowProgressLinesState>();
	idx_t count = 0;
	while (state.record_offset < state.records.size() && count < STANDARD_VECTOR_SIZE) {
		auto &record = *state.records[state.record_offset];
		if (state.frame_offset >= record.frames.size()) {
			state.record_offset++;
			state.frame_offset = 0;
			state.window = FlowProgressWindow();
			continue;
		}
		auto &frame = record.frames[state.frame_offset];
		state.window.Add(FlowProgressSample::FromFrame(frame));
		// The threads that executed tasks of the query so far, the waveform of the live line uses the thread count
		auto line = FlowProgressLine::Render(frame.progress_percentage, frame.elapsed_ms, state.window,
		                                     frame.threads.size(), bind_data.width, false);
		output.data[0].Append(NullableId(record.query_id));
		output.data[1].Append(Value::UBIGINT(state.frame_offset));
		output.data[2].Append(Value::UBIGINT(frame.statement_index));
		output.data[3].Append(Value::DOUBLE(frame.elapsed_ms));
		output.data[4].Append(NullableRate(state.window, &FlowProgressSample::cpu_time_ns, 1e-9));
		output.data[5].Append(NullableRate(state.window, &FlowProgressSample::rows_processed));
		output.data[6].Append(NullableRate(state.window, &FlowProgressSample::file_read_bytes));
		output.data[7].Append(Value(line));
		state.frame_offset++;
		count++;
	}
}

} // namespace

void RegisterFlowProgressFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history) {
	ScalarFunctionSet sparkline("query_flow_sparkline");
	sparkline.AddFunction(
	    ScalarFunction({LogicalType::LIST(LogicalType::DOUBLE)}, LogicalType::VARCHAR, SparklineFunction));
	sparkline.AddFunction(ScalarFunction({LogicalType::LIST(LogicalType::DOUBLE), LogicalType::DOUBLE},
	                                     LogicalType::VARCHAR, SparklineFunction));
	loader.RegisterFunction(sparkline);

	TableFunctionSet progress_lines("query_flow_progress_lines");
	auto info = make_shared_ptr<FlowProgressLinesFunctionInfo>(std::move(history));
	for (auto arguments : {vector<LogicalType>(), vector<LogicalType> {LogicalType::UBIGINT}}) {
		TableFunction function(std::move(arguments), FlowProgressLinesFunction, FlowProgressLinesBind,
		                       FlowProgressLinesInit);
		function.GetSignature().WithTypedKwargs(
		    "options", [](TypedKwargs &options) { options.Add("width", LogicalType::BIGINT); });
		function.function_info = info;
		progress_lines.AddFunction(std::move(function));
	}
	loader.RegisterFunction(progress_lines);
}

} // namespace duckdb
