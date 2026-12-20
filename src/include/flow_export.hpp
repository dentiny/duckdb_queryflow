#pragma once

#include "flow_history.hpp"

#include "duckdb/common/common.hpp"

namespace duckdb {

class ClientContext;
class WriteStream;

//! Writes query traces as duckdb-flow-v0 JSON Lines
class FlowJsonlWriter {
public:
	static constexpr const char *FORMAT = "duckdb-flow-v0";

	FlowJsonlWriter(WriteStream &out, bool include_sql, bool escape_script = false);

	void WriteQuery(const FlowQueryRecord &record);
	idx_t LineCount() const {
		return line_count;
	}

	static uint64_t QueryHash(const string &query);
	static string QueryHashString(const string &query);

private:
	void WriteHeader(const FlowQueryRecord &record);
	void WriteFrame(const FlowQueryRecord &record, idx_t frame_index, const FlowFrame &frame);
	void WriteLine(string json);

	WriteStream &out;
	const bool include_sql;
	const bool escape_script;
	idx_t line_count = 0;
};

//! Writes a self-contained HTML replay page embedding duckdb-flow-v0 JSON Lines
class FlowHtmlExporter {
public:
	static constexpr const char *TRACE_ELEMENT_ID = "query-flow-trace";

	static void Write(WriteStream &out, const vector<shared_ptr<const FlowQueryRecord>> &records, bool include_sql);
	static idx_t WriteFile(ClientContext &context, const string &path,
	                       const vector<shared_ptr<const FlowQueryRecord>> &records, bool include_sql);
};

struct FlowHtmlTemplate {
	static void WriteHead(WriteStream &out);
	static void WriteTail(WriteStream &out);
};

} // namespace duckdb
