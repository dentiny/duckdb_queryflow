#include "flow_export_function.hpp"

#include "flow_jsonl_writer.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {

struct FlowExportFunctionInfo : public TableFunctionInfo {
	explicit FlowExportFunctionInfo(shared_ptr<FlowHistoryStore> history_p) : history(std::move(history_p)) {
	}

	shared_ptr<FlowHistoryStore> history;
};

struct FlowExportBindData : public TableFunctionData {
	FlowExportBindData(shared_ptr<FlowHistoryStore> history_p, string path_p, optional_idx query_id_p,
	                   bool include_sql_p)
	    : history(std::move(history_p)), path(std::move(path_p)), query_id(query_id_p), include_sql(include_sql_p) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FlowExportBindData>(history, path, query_id, include_sql);
	}
	bool Equals(const FunctionData &other) const override {
		auto &other_data = other.Cast<FlowExportBindData>();
		return history == other_data.history && path == other_data.path && query_id == other_data.query_id &&
		       include_sql == other_data.include_sql;
	}

	shared_ptr<FlowHistoryStore> history;
	string path;
	//! Only export this query, all queries if invalid
	optional_idx query_id;
	bool include_sql;
};

struct FlowExportState : public GlobalTableFunctionState {
	bool done = false;
};

unique_ptr<FunctionData> FlowExportJsonlBind(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names) {
	D_ASSERT(names.empty());
	D_ASSERT(return_types.empty());
	constexpr idx_t COLUMN_COUNT = 3;
	names.reserve(COLUMN_COUNT);
	return_types.reserve(COLUMN_COUNT);

	names.emplace_back("query_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("line_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("byte_count");
	return_types.emplace_back(LogicalType::UBIGINT);

	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("query_flow_export_jsonl: path cannot be NULL");
	}
	auto path = input.inputs[0].GetValue<string>();
	optional_idx query_id;
	if (input.inputs.size() > 1) {
		if (input.inputs[1].IsNull()) {
			throw InvalidInputException("query_id cannot be NULL");
		}
		query_id = input.inputs[1].GetValue<idx_t>();
	}
	bool include_sql = false;
	auto include_sql_entry = input.named_parameters.find("include_sql");
	if (include_sql_entry != input.named_parameters.end()) {
		if (include_sql_entry->second.IsNull()) {
			throw InvalidInputException("query_flow_export_jsonl: include_sql cannot be NULL");
		}
		include_sql = include_sql_entry->second.GetValue<bool>();
	}
	auto &info = input.info->Cast<FlowExportFunctionInfo>();
	return make_uniq<FlowExportBindData>(info.history, std::move(path), query_id, include_sql);
}

unique_ptr<GlobalTableFunctionState> FlowExportInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<FlowExportState>();
}

void FlowExportJsonlFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<FlowExportBindData>();
	auto &state = data_p.global_state->Cast<FlowExportState>();
	if (state.done) {
		return;
	}
	state.done = true;
	vector<shared_ptr<const FlowQueryRecord>> records;
	for (auto &record : bind_data.history->Snapshot()) {
		if (!bind_data.query_id.IsValid() || record->query_id == bind_data.query_id.GetIndex()) {
			records.push_back(record);
		}
	}
	// Checked before the file is opened, which truncates it
	if (bind_data.query_id.IsValid() && records.empty()) {
		throw InvalidInputException("query_flow_export_jsonl: query %llu is not in the history",
		                            bind_data.query_id.GetIndex());
	}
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

} // namespace

void RegisterFlowExportFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history) {
	TableFunctionSet export_jsonl("query_flow_export_jsonl");
	auto info = make_shared_ptr<FlowExportFunctionInfo>(std::move(history));
	for (auto arguments : {vector<LogicalType> {LogicalType::VARCHAR},
	                       vector<LogicalType> {LogicalType::VARCHAR, LogicalType::UBIGINT}}) {
		TableFunction function(std::move(arguments), FlowExportJsonlFunction, FlowExportJsonlBind, FlowExportInit);
		function.GetSignature().WithTypedKwargs(
		    "options", [](TypedKwargs &options) { options.Add("include_sql", LogicalType::BOOLEAN); });
		function.function_info = info;
		export_jsonl.AddFunction(std::move(function));
	}
	loader.RegisterFunction(export_jsonl);
}

} // namespace duckdb
