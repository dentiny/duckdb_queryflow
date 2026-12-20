#include "flow_export.hpp"

#include "duckdb/common/serializer/write_stream.hpp"

namespace duckdb {

namespace {

// Generated at build time from frontend/{index.html, styles.css, app.js} by cmake/embed_frontend.cmake.
// The trace lines go between HEAD and TAIL, inside the script element with id FlowHtmlExporter::TRACE_ELEMENT_ID.
#include "flow_html_template.inc"

} // namespace

void FlowHtmlTemplate::WriteHead(WriteStream &out) {
	out.WriteData(const_data_ptr_cast(HEAD), sizeof(HEAD));
}

void FlowHtmlTemplate::WriteTail(WriteStream &out) {
	out.WriteData(const_data_ptr_cast(TAIL), sizeof(TAIL));
}

} // namespace duckdb
