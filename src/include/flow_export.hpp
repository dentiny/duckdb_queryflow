#pragma once

#include "flow_history.hpp"

#include "duckdb/common/common.hpp"

namespace duckdb {

class ClientContext;
class WriteStream;

//! Writes the traces of finished queries as JSON Lines in the duckdb-flow-v0 format. Every query is a "query" line,
//! with its metadata and the topology of the plans of its statements, followed by one "frame" line per frame, oldest
//! first, with the cumulative counters of the frame, its threads and its tapped edges.
//! Unless include_sql is set, what may quote the SQL or the data is left out: the text of the query, its error and
//! the details of the plan operators. The query_hash still tells whether two queries had the same text
class FlowJsonlWriter {
public:
	static constexpr const char *FORMAT = "duckdb-flow-v0";

	//! With escape_script, '<' is escaped as \u003c so the JSON lines can be embedded directly in an HTML <script>
	//! element without any string closing the element
	FlowJsonlWriter(WriteStream &out, bool include_sql, bool escape_script = false);

	//! Writes the lines of a query, one at a time
	void WriteQuery(const FlowQueryRecord &record);
	//! Writes the "query" line of a query alone
	void WriteHeader(const FlowQueryRecord &record);
	//! Writes the "frame" line of one frame of a query alone
	void WriteFrame(idx_t query_id, idx_t frame_index, const FlowFrame &frame);
	idx_t LineCount() const {
		return line_count;
	}

	//! 64-bit FNV-1a hash of the text of a query
	static uint64_t QueryHash(const string &query);
	//! QueryHash as 16 lowercase hex digits
	static string QueryHashString(const string &query);

private:
	void WriteLine(string json);

	WriteStream &out;
	const bool include_sql;
	const bool escape_script;
	idx_t line_count = 0;
};

//! Writes a self-contained HTML page replaying the traces of finished queries. The page embeds the duckdb-flow-v0
//! lines of FlowJsonlWriter and the script drawing them, and loads nothing else, so it can be opened offline and
//! shared as a single file
class FlowHtmlExporter {
public:
	//! Id of the script element holding the trace lines
	static constexpr const char *TRACE_ELEMENT_ID = "query-flow-trace";

	static void Write(WriteStream &out, const vector<shared_ptr<const FlowQueryRecord>> &records, bool include_sql);
	//! Writes the page to the file at path in the file system of the context, replacing the file if it exists.
	//! Returns the number of bytes written
	static idx_t WriteFile(ClientContext &context, const string &path,
	                       const vector<shared_ptr<const FlowQueryRecord>> &records, bool include_sql);
};

//! The page around the trace lines, see flow_html_template.cpp
struct FlowHtmlTemplate {
	//! The page up to and including the opening tag of the script element holding the trace lines
	static void WriteHead(WriteStream &out);
	//! The rest of the page, from the closing tag of that element
	static void WriteTail(WriteStream &out);
};

} // namespace duckdb
