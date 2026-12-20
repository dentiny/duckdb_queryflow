#include "flow_jsonl_writer.hpp"

#include "duckdb/common/enums/logical_operator_type.hpp"
#include "duckdb/common/serializer/write_stream.hpp"
#include "duckdb/common/types/value.hpp"

#include <cmath>
#include <cstdio>

namespace duckdb {

namespace {

//! Appends JSON tokens to a string, separating the members of objects and the elements of arrays with commas
class JsonBuilder {
public:
	explicit JsonBuilder(string &out_p) : out(out_p) {
	}

	void BeginObject() {
		Separate();
		out += '{';
		first = true;
	}
	void EndObject() {
		out += '}';
		first = false;
	}
	void BeginArray() {
		Separate();
		out += '[';
		first = true;
	}
	void EndArray() {
		out += ']';
		first = false;
	}
	JsonBuilder &Key(const char *key) {
		Separate();
		WriteString(key);
		out += ':';
		after_key = true;
		return *this;
	}

	void String(const string &value) {
		Separate();
		WriteString(value);
	}
	void UInt(uint64_t value) {
		Separate();
		out += std::to_string(value);
	}
	//! JSON has no NaN or infinity, which are written as null
	void Double(double value) {
		if (!std::isfinite(value)) {
			Null();
			return;
		}
		Separate();
		out += Value::DOUBLE(value).ToString();
	}
	void Bool(bool value) {
		Separate();
		out += value ? "true" : "false";
	}
	void Null() {
		Separate();
		out += "null";
	}
	void OptionalUInt(optional_idx value) {
		if (value.IsValid()) {
			UInt(value.GetIndex());
		} else {
			Null();
		}
	}
	void OptionalString(const string &value) {
		if (value.empty()) {
			Null();
		} else {
			String(value);
		}
	}

private:
	void Separate() {
		if (after_key) {
			after_key = false;
			return;
		}
		if (!first) {
			out += ',';
		}
		first = false;
	}

	void WriteString(const string &value) {
		out += '"';
		for (auto c : value) {
			switch (c) {
			case '"':
				out += "\\\"";
				break;
			case '\\':
				out += "\\\\";
				break;
			case '\n':
				out += "\\n";
				break;
			case '\r':
				out += "\\r";
				break;
			case '\t':
				out += "\\t";
				break;
			default:
				if (static_cast<uint8_t>(c) < 0x20) {
					char escaped[8];
					snprintf(escaped, sizeof(escaped), "\\u%04x", static_cast<unsigned>(static_cast<uint8_t>(c)));
					out += escaped;
				} else {
					out += c;
				}
			}
		}
		out += '"';
	}

	string &out;
	//! Whether the next token is the first member or element of the current object or array
	bool first = true;
	//! Whether the next token is the value of a key, which takes no comma
	bool after_key = false;
};

optional_idx OptionalId(idx_t id) {
	return id == DConstants::INVALID_INDEX ? optional_idx() : optional_idx(id);
}

} // namespace

FlowJsonlWriter::FlowJsonlWriter(WriteStream &out_p, bool include_sql_p) : out(out_p), include_sql(include_sql_p) {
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
	char hex[17];
	snprintf(hex, sizeof(hex), "%016llx", static_cast<unsigned long long>(QueryHash(query)));
	return hex;
}

void FlowJsonlWriter::WriteQuery(const FlowQueryRecord &record) {
	WriteHeader(record);
	for (idx_t frame_index = 0; frame_index < record.frames.size(); frame_index++) {
		WriteFrame(record, frame_index, record.frames[frame_index]);
	}
}

void FlowJsonlWriter::WriteHeader(const FlowQueryRecord &record) {
	JsonBuilder json(line);
	json.BeginObject();
	json.Key("type").String("query");
	json.Key("format").String(FORMAT);
	json.Key("query_id").OptionalUInt(OptionalId(record.query_id));
	json.Key("connection_id").OptionalUInt(OptionalId(record.connection_id));
	json.Key("query_hash").String(QueryHashString(record.query));
	if (include_sql) {
		json.Key("query").String(record.query);
	}
	json.Key("mode").String(FlowModeToString(record.mode));
	json.Key("status").String(FlowQueryStatusToString(record.status));
	if (include_sql) {
		json.Key("error").OptionalString(record.error);
	}
	json.Key("statement_count").UInt(record.statement_count);
	json.Key("duration_ms").Double(static_cast<double>(record.end_ns - record.start_ns) / 1e6);
	json.Key("sample_ms").UInt(record.sample_ms);
	json.Key("frame_count").UInt(record.frames.size());
	json.Key("plans").BeginArray();
	for (auto &plan : record.plans) {
		json.BeginObject();
		json.Key("statement_index").UInt(plan->statement_index);
		json.Key("nodes").BeginArray();
		for (idx_t node_id = 0; node_id < plan->nodes.size(); node_id++) {
			auto &node = plan->nodes[node_id];
			json.BeginObject();
			json.Key("node_id").UInt(node_id);
			json.Key("operator_type").String(LogicalOperatorToString(node.operator_type));
			json.Key("operator_name").String(node.operator_name);
			json.Key("estimated_cardinality").OptionalUInt(node.estimated_cardinality);
			if (include_sql) {
				json.Key("details").BeginObject();
				for (auto &detail : node.details) {
					json.Key(detail.first.c_str()).String(detail.second);
				}
				json.EndObject();
			}
			json.EndObject();
		}
		json.EndArray();
		json.Key("edges").BeginArray();
		for (idx_t edge_id = 0; edge_id < plan->edges.size(); edge_id++) {
			auto &edge = plan->edges[edge_id];
			json.BeginObject();
			json.Key("edge_id").UInt(edge_id);
			json.Key("producer_node_id").UInt(edge.producer_node_id);
			json.Key("consumer_node_id").UInt(edge.consumer_node_id);
			json.Key("child_index").OptionalUInt(edge.child_index);
			json.Key("kind").String(FlowPlanEdgeKindToString(edge.kind));
			json.Key("join_side").OptionalString(FlowJoinSideToString(edge.join_side));
			json.Key("tapped").Bool(edge.counters != nullptr);
			json.EndObject();
		}
		json.EndArray();
		json.EndObject();
	}
	json.EndArray();
	json.EndObject();
	EndLine();
}

void FlowJsonlWriter::WriteFrame(const FlowQueryRecord &record, idx_t frame_index, const FlowFrame &frame) {
	JsonBuilder json(line);
	json.BeginObject();
	json.Key("type").String("frame");
	json.Key("query_id").OptionalUInt(OptionalId(record.query_id));
	json.Key("frame_index").UInt(frame_index);
	json.Key("statement_index").UInt(frame.statement_index);
	json.Key("elapsed_ms").Double(frame.elapsed_ms);
	json.Key("stage").String(frame.stage);
	if (frame.progress_percentage < 0) {
		json.Key("progress_percentage").Null();
	} else {
		json.Key("progress_percentage").Double(frame.progress_percentage);
	}
	json.Key("progress_rows_processed").UInt(frame.progress_rows_processed);
	json.Key("progress_rows_total").UInt(frame.progress_rows_total);
	json.Key("file_read_bytes").UInt(frame.file_read_bytes);
	json.Key("file_read_calls").UInt(frame.file_read_calls);
	json.Key("file_read_seconds").Double(frame.file_read_seconds);
	json.Key("file_write_bytes").UInt(frame.file_write_bytes);
	json.Key("file_write_calls").UInt(frame.file_write_calls);
	json.Key("file_write_seconds").Double(frame.file_write_seconds);
	json.Key("spilled_bytes").UInt(frame.spilled_bytes);
	json.Key("allocated_bytes").UInt(frame.allocated_bytes);
	json.Key("buffer_pool_used_bytes").UInt(frame.buffer_pool_used_bytes);
	json.Key("temp_storage_used_bytes").UInt(frame.temp_storage_used_bytes);
	json.Key("cpu_time_ns").UInt(frame.cpu_time_ns);
	json.Key("running_thread_count").UInt(frame.running_thread_count);
	json.Key("threads").BeginArray();
	for (auto &thread : frame.threads) {
		json.BeginObject();
		if (thread.os_thread_id == 0) {
			json.Key("os_thread_id").Null();
		} else {
			json.Key("os_thread_id").UInt(thread.os_thread_id);
		}
		json.Key("cpu_time_ns").UInt(thread.cpu_time_ns);
		json.Key("running").Bool(thread.running);
		json.Key("active_edge_id").OptionalUInt(thread.active_edge_id);
		json.EndObject();
	}
	json.EndArray();
	json.Key("edges").BeginArray();
	for (auto &edge : frame.edges) {
		json.BeginObject();
		json.Key("edge_id").UInt(edge.edge_id);
		json.Key("row_count").UInt(edge.rows);
		json.Key("chunk_count").UInt(edge.chunks);
		json.Key("byte_count").OptionalUInt(edge.bytes);
		json.EndObject();
	}
	json.EndArray();
	json.EndObject();
	EndLine();
}

void FlowJsonlWriter::EndLine() {
	line += '\n';
	out.WriteData(const_data_ptr_cast(line.data()), line.size());
	line.clear();
	line_count++;
}

} // namespace duckdb
