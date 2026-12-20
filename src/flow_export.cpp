#include "flow_export.hpp"

#include "duckdb/common/enums/logical_operator_type.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"
#include "duckdb/common/serializer/write_stream.hpp"
#include "duckdb/common/string_util.hpp"

#include <cmath>

namespace duckdb {

namespace {

void AddOptUInt(JSONWriter &w, JSONMutableValue &obj, const char *key, optional_idx value) {
	obj.Add(key, value.IsValid() ? w.CreateUnsignedInteger(value.GetIndex()) : w.CreateNull());
}

void AddId(JSONWriter &w, JSONMutableValue &obj, const char *key, idx_t id) {
	obj.Add(key, id == DConstants::INVALID_INDEX ? w.CreateNull() : w.CreateUnsignedInteger(id));
}

void AddOptString(JSONWriter &w, JSONMutableValue &obj, const char *key, const string &value) {
	obj.Add(key, value.empty() ? w.CreateNull() : w.CreateString(value));
}

//! JSON has no NaN or infinity, which are written as null
void AddFiniteDouble(JSONWriter &w, JSONMutableValue &obj, const char *key, double value) {
	obj.Add(key, std::isfinite(value) ? w.CreateDouble(value) : w.CreateNull());
}

} // namespace

FlowJsonlWriter::FlowJsonlWriter(WriteStream &out_p, bool include_sql_p, bool escape_script_p)
    : out(out_p), include_sql(include_sql_p), escape_script(escape_script_p) {
}

uint64_t FlowJsonlWriter::QueryHash(const string &query) {
	uint64_t hash = 14695981039346656037ULL;
	for (auto c : query) {
		hash ^= static_cast<uint8_t>(c);
		hash *= 1099511628211ULL;
	}
	return hash;
}

string FlowJsonlWriter::QueryHashString(const string &query) {
	return StringUtil::Format("%016llx", QueryHash(query));
}

void FlowJsonlWriter::WriteQuery(const FlowQueryRecord &record) {
	WriteHeader(record);
	for (idx_t frame_index = 0; frame_index < record.frames.size(); frame_index++) {
		WriteFrame(record, frame_index, record.frames[frame_index]);
	}
}

void FlowJsonlWriter::WriteHeader(const FlowQueryRecord &record) {
	JSONWriter w;
	auto obj = w.CreateObject();
	obj.AddString("type", "query");
	obj.AddString("format", FORMAT);
	AddId(w, obj, "query_id", record.query_id);
	AddId(w, obj, "connection_id", record.connection_id);
	obj.AddString("query_hash", QueryHashString(record.query));
	if (include_sql) {
		obj.AddString("query", record.query);
	}
	obj.AddString("mode", FlowModeToString(record.mode));
	obj.AddString("status", FlowQueryStatusToString(record.status));
	if (include_sql) {
		AddOptString(w, obj, "error", record.error);
	}
	obj.Add("statement_count", w.CreateUnsignedInteger(record.statement_count));
	AddFiniteDouble(w, obj, "duration_ms", record.DurationMs());
	obj.Add("sample_ms", w.CreateUnsignedInteger(record.sample_ms));
	obj.Add("frame_count", w.CreateUnsignedInteger(record.frames.size()));

	auto plans_arr = w.CreateArray();
	for (auto &plan : record.plans) {
		auto plan_obj = w.CreateObject();
		plan_obj.Add("statement_index", w.CreateUnsignedInteger(plan->statement_index));
		auto nodes_arr = w.CreateArray();
		for (idx_t node_id = 0; node_id < plan->nodes.size(); node_id++) {
			auto &node = plan->nodes[node_id];
			auto node_obj = w.CreateObject();
			node_obj.Add("node_id", w.CreateUnsignedInteger(node_id));
			node_obj.AddString("operator_type", LogicalOperatorToString(node.operator_type));
			node_obj.AddString("operator_name", node.operator_name);
			AddOptUInt(w, node_obj, "estimated_cardinality", node.estimated_cardinality);
			if (include_sql) {
				auto details_obj = w.CreateObject();
				for (auto &detail : node.details) {
					details_obj.AddString(detail.first, detail.second);
				}
				node_obj.Add("details", details_obj);
			}
			nodes_arr.Append(node_obj);
		}
		plan_obj.Add("nodes", nodes_arr);

		auto edges_arr = w.CreateArray();
		for (idx_t edge_id = 0; edge_id < plan->edges.size(); edge_id++) {
			auto &edge = plan->edges[edge_id];
			auto edge_obj = w.CreateObject();
			edge_obj.Add("edge_id", w.CreateUnsignedInteger(edge_id));
			edge_obj.Add("producer_node_id", w.CreateUnsignedInteger(edge.producer_node_id));
			edge_obj.Add("consumer_node_id", w.CreateUnsignedInteger(edge.consumer_node_id));
			AddOptUInt(w, edge_obj, "child_index", edge.child_index);
			edge_obj.AddString("kind", FlowPlanEdgeKindToString(edge.kind));
			AddOptString(w, edge_obj, "join_side", FlowJoinSideToString(edge.join_side));
			edge_obj.Add("tapped", w.CreateBoolean(edge.counters != nullptr));
			edges_arr.Append(edge_obj);
		}
		plan_obj.Add("edges", edges_arr);
		plans_arr.Append(plan_obj);
	}
	obj.Add("plans", plans_arr);
	w.SetRoot(obj);
	WriteLine(w.ToString(JSONWriteFlags::ALLOW_INVALID_UNICODE));
}

void FlowJsonlWriter::WriteFrame(const FlowQueryRecord &record, idx_t frame_index, const FlowFrame &frame) {
	JSONWriter w;
	auto obj = w.CreateObject();
	obj.AddString("type", "frame");
	AddId(w, obj, "query_id", record.query_id);
	obj.Add("frame_index", w.CreateUnsignedInteger(frame_index));
	obj.Add("statement_index", w.CreateUnsignedInteger(frame.statement_index));
	AddFiniteDouble(w, obj, "elapsed_ms", frame.elapsed_ms);
	obj.AddString("stage", frame.stage);
	if (frame.progress_percentage < 0) {
		obj.Add("progress_percentage", w.CreateNull());
	} else {
		AddFiniteDouble(w, obj, "progress_percentage", frame.progress_percentage);
	}
	obj.Add("progress_rows_processed", w.CreateUnsignedInteger(frame.progress_rows_processed));
	obj.Add("progress_rows_total", w.CreateUnsignedInteger(frame.progress_rows_total));
	obj.Add("file_read_bytes", w.CreateUnsignedInteger(frame.file_read_bytes));
	obj.Add("file_read_calls", w.CreateUnsignedInteger(frame.file_read_calls));
	AddFiniteDouble(w, obj, "file_read_seconds", frame.file_read_seconds);
	obj.Add("file_write_bytes", w.CreateUnsignedInteger(frame.file_write_bytes));
	obj.Add("file_write_calls", w.CreateUnsignedInteger(frame.file_write_calls));
	AddFiniteDouble(w, obj, "file_write_seconds", frame.file_write_seconds);
	obj.Add("spilled_bytes", w.CreateUnsignedInteger(frame.spilled_bytes));
	obj.Add("allocated_bytes", w.CreateUnsignedInteger(frame.allocated_bytes));
	obj.Add("buffer_pool_used_bytes", w.CreateUnsignedInteger(frame.buffer_pool_used_bytes));
	obj.Add("temp_storage_used_bytes", w.CreateUnsignedInteger(frame.temp_storage_used_bytes));
	obj.Add("cpu_time_ns", w.CreateUnsignedInteger(frame.cpu_time_ns));
	obj.Add("running_thread_count", w.CreateUnsignedInteger(frame.running_thread_count));

	auto threads_arr = w.CreateArray();
	for (auto &thread : frame.threads) {
		auto thread_obj = w.CreateObject();
		thread_obj.Add("os_thread_id",
		               thread.os_thread_id == 0 ? w.CreateNull() : w.CreateUnsignedInteger(thread.os_thread_id));
		thread_obj.Add("cpu_time_ns", w.CreateUnsignedInteger(thread.cpu_time_ns));
		thread_obj.Add("running", w.CreateBoolean(thread.running));
		AddOptUInt(w, thread_obj, "active_edge_id", thread.active_edge_id);
		threads_arr.Append(thread_obj);
	}
	obj.Add("threads", threads_arr);

	auto edges_arr = w.CreateArray();
	for (auto &edge : frame.edges) {
		auto edge_obj = w.CreateObject();
		edge_obj.Add("edge_id", w.CreateUnsignedInteger(edge.edge_id));
		edge_obj.Add("row_count", w.CreateUnsignedInteger(edge.rows));
		edge_obj.Add("chunk_count", w.CreateUnsignedInteger(edge.chunks));
		AddOptUInt(w, edge_obj, "byte_count", edge.bytes);
		edges_arr.Append(edge_obj);
	}
	obj.Add("edges", edges_arr);
	w.SetRoot(obj);
	WriteLine(w.ToString(JSONWriteFlags::ALLOW_INVALID_UNICODE));
}

void FlowJsonlWriter::WriteLine(string json) {
	if (escape_script) {
		// '<' only appears inside JSON strings, where \u003c is the same character, so escaping it keeps the data from
		// closing the script element, whatever the query or the plan quote
		json = StringUtil::Replace(std::move(json), "<", "\\u003c");
	}
	json += '\n';
	out.WriteData(const_data_ptr_cast(json.data()), json.size());
	line_count++;
}

void FlowHtmlExporter::Write(WriteStream &out, const vector<shared_ptr<const FlowQueryRecord>> &records,
                             bool include_sql) {
	FlowHtmlTemplate::WriteHead(out);
	FlowJsonlWriter writer(out, include_sql, true);
	for (auto &record : records) {
		writer.WriteQuery(*record);
	}
	FlowHtmlTemplate::WriteTail(out);
}

idx_t FlowHtmlExporter::WriteFile(ClientContext &context, const string &path,
                                  const vector<shared_ptr<const FlowQueryRecord>> &records, bool include_sql) {
	auto &fs = FileSystem::GetFileSystem(context);
	BufferedFileWriter file(fs, path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW, context);
	Write(file, records, include_sql);
	file.Close();
	return file.GetTotalWritten();
}

} // namespace duckdb
