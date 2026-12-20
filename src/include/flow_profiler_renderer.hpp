#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/tree_renderer.hpp"

namespace duckdb {

class ClientContext;
struct DBConfig;

//! The flow_html profiler format: renders the profile of a query as the page of FlowHtmlExporter replaying its flow,
//! through EXPLAIN ANALYZE (FORMAT flow_html) or PRAGMA enable_profiling = 'flow_html'.
//! DuckDB renders a profile before the query ends, so the page shows the query as observed so far, closed by a frame
//! captured when rendering. When the profile is saved to profiling_output, the file is written again with the
//! finished query once it ends
class FlowProfilerRenderer : public TreeRenderer {
public:
	static constexpr const char *FORMAT_NAME = "flow_html";
	//! Key of profiling_renderer_settings that includes the SQL of the query in the page, false by default
	static constexpr const char *INCLUDE_SQL_SETTING = "include_sql";

	explicit FlowProfilerRenderer(ClientContext &context);

	static void Register(DBConfig &config);
	//! Whether the queries of the context are profiled in the flow_html format
	static bool ProfilesQueries(const ClientContext &context);

	void Configure(const unordered_map<string, Value> &settings) override;
	bool RendersSinglePlan() override;
	//! Throws: a plan that did not run has no flow
	void ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) override;
	unique_ptr<BaseTreeRenderer> GetPrintRenderer() override;
	void RenderProfiler(const QueryProfiler &profiler, BaseTreeRenderer &ss) override;

private:
	ClientContext &context;
	bool include_sql = false;
	//! Set once the profile is printed rather than rendered into a string
	bool printing = false;
};

} // namespace duckdb
