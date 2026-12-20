#pragma once

#include "flow_history.hpp"

#include "duckdb/common/common.hpp"

namespace duckdb {

class ClientContext;
class WriteStream;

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
