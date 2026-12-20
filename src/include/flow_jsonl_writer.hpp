#pragma once

#include "flow_history.hpp"

#include "duckdb/common/common.hpp"

namespace duckdb {

class WriteStream;

//! Writes the traces of finished queries as JSON Lines in the duckdb-flow-v0 format. Every query is a "query" line,
//! with its metadata and the topology of the plans of its statements, followed by one "frame" line per frame, oldest
//! first, with the cumulative counters of the frame, its threads and its tapped edges.
//! Unless include_sql is set, what may quote the SQL or the data is left out: the text of the query, its error and
//! the details of the plan operators. The query_hash still tells whether two queries had the same text
class FlowJsonlWriter {
public:
	static constexpr const char *FORMAT = "duckdb-flow-v0";

	FlowJsonlWriter(WriteStream &out, bool include_sql);

	//! Writes the lines of a query, one at a time
	void WriteQuery(const FlowQueryRecord &record);
	idx_t LineCount() const {
		return line_count;
	}

	//! 64-bit FNV-1a hash of the text of a query
	static uint64_t QueryHash(const string &query);
	//! QueryHash as 16 lowercase hex digits
	static string QueryHashString(const string &query);

private:
	void WriteHeader(const FlowQueryRecord &record);
	void WriteFrame(const FlowQueryRecord &record, idx_t frame_index, const FlowFrame &frame);
	void EndLine();

	WriteStream &out;
	const bool include_sql;
	//! Line being built, reused so that writing a query takes no more memory than its longest line
	string line;
	idx_t line_count = 0;
};

} // namespace duckdb
