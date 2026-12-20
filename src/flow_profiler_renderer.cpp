#include "flow_profiler_renderer.hpp"

#include "flow_client_state.hpp"
#include "flow_html_exporter.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/profiler_extension.hpp"
#include "duckdb/main/query_profiler.hpp"

namespace duckdb {

FlowProfilerRenderer::FlowProfilerRenderer(ClientContext &context_p) : context(context_p) {
}

void FlowProfilerRenderer::Register(DBConfig &config) {
	auto extension = make_shared_ptr<ProfilerExtension>();
	extension->create_renderer = [](ClientContext &context) -> unique_ptr<TreeRenderer> {
		auto renderer = make_uniq<FlowProfilerRenderer>(context);
		renderer->Configure(ClientConfig::GetConfig(context).profiling_renderer_settings);
		return std::move(renderer);
	};
	ProfilerExtension::Register(config, FORMAT_NAME, std::move(extension));
}

bool FlowProfilerRenderer::ProfilesQueries(const ClientContext &context) {
	auto &config = ClientConfig::GetConfig(context);
	return config.enable_profiler && StringUtil::Lower(config.profiler_print_format) == FORMAT_NAME;
}

void FlowProfilerRenderer::Configure(const unordered_map<string, Value> &settings) {
	auto entry = settings.find(INCLUDE_SQL_SETTING);
	if (entry == settings.end()) {
		return;
	}
	auto value = entry->second.DefaultTryCastAs(LogicalType::BOOLEAN);
	if (!value) {
		throw InvalidInputException("profiling_renderer_settings: %s of the %s format must be a boolean, got '%s'",
		                            INCLUDE_SQL_SETTING, FORMAT_NAME, entry->second.ToString());
	}
	include_sql = value->GetValue<bool>();
}

bool FlowProfilerRenderer::RendersSinglePlan() {
	return true;
}

void FlowProfilerRenderer::ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) {
	throw InvalidInputException("The %s format replays a query that ran: use EXPLAIN ANALYZE (FORMAT %s) or PRAGMA "
	                            "enable_profiling = '%s'",
	                            FORMAT_NAME, FORMAT_NAME, FORMAT_NAME);
}

unique_ptr<BaseTreeRenderer> FlowProfilerRenderer::GetPrintRenderer() {
	printing = true;
	return TreeRenderer::GetPrintRenderer();
}

void FlowProfilerRenderer::RenderProfiler(const QueryProfiler &profiler, BaseTreeRenderer &ss) {
	if (printing) {
		ss << StringUtil::Format("The %s profile is an HTML page: set profiling_output to a '.%s' file to save it",
		                         FORMAT_NAME, FORMAT_NAME);
		return;
	}
	auto state = context.registered_state->Get<FlowClientState>(FlowClientState::STATE_KEY);
	vector<shared_ptr<const FlowQueryRecord>> records;
	// When the profile is saved, it is rendered as the query ends, which fails it if this throws
	try {
		auto record = state ? state->SnapshotObservedQuery(context) : nullptr;
		if (record) {
			records.push_back(std::move(record));
		}
	} catch (...) { // NOLINT
	}
	auto save_location = profiler.GetSaveLocation();
	if (save_location.empty()) {
		if (records.empty()) {
			throw InvalidInputException("The %s profile replays the query of the connection while it runs, and the "
			                            "query is not observed: SET query_flow_mode = 'tap' or 'observe' first",
			                            FORMAT_NAME);
		}
	} else if (!records.empty()) {
		state->WritePageOnQueryEnd(save_location, include_sql);
	}
	MemoryStream page;
	FlowHtmlExporter::Write(page, records, include_sql);
	ss << string(const_char_ptr_cast(page.GetData()), page.GetPosition());
}

} // namespace duckdb
