#define DUCKDB_EXTENSION_MAIN

#include "duckdb_query_flow_extension.hpp"

#include "flow_active_function.hpp"
#include "flow_client_state.hpp"
#include "flow_config.hpp"
#include "flow_export_function.hpp"
#include "flow_history.hpp"
#include "flow_history_function.hpp"
#include "flow_optimizer.hpp"
#include "flow_profiler_renderer.hpp"
#include "flow_progress_function.hpp"
#include "flow_sampler.hpp"
#include "flow_status_function.hpp"

#include "duckdb/main/config.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/extension_callback.hpp"

namespace duckdb {

namespace {

void LoadInternal(ExtensionLoader &loader) {
	auto &db = loader.GetDatabaseInstance();
	auto &config = DBConfig::GetConfig(db);
	FlowConfig::Register(config);

	auto history = make_shared_ptr<FlowHistoryStore>();
	auto sampler = make_shared_ptr<FlowSampler>();
	ExtensionCallback::Register(config, make_shared_ptr<FlowExtensionCallback>(history, sampler));
	// Connections opened before the extension was loaded, including the one loading it, get no OnConnectionOpened
	for (auto &connection : ConnectionManager::Get(db).GetConnectionList()) {
		FlowExtensionCallback::Attach(*connection, history, sampler);
	}
	RegisterFlowOptimizer(config);
	FlowProfilerRenderer::Register(config);

	RegisterFlowStatusFunction(loader);
	RegisterFlowHistoryFunctions(loader, history);
	RegisterFlowProgressFunctions(loader, history);
	RegisterFlowExportFunctions(loader, std::move(history));
	RegisterFlowActiveFunction(loader, std::move(sampler));
}

} // namespace

void DuckdbQueryFlowExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}
std::string DuckdbQueryFlowExtension::Name() {
	return "duckdb_query_flow";
}

std::string DuckdbQueryFlowExtension::Version() const {
#ifdef EXT_VERSION_DUCKDB_QUERY_FLOW
	return EXT_VERSION_DUCKDB_QUERY_FLOW;
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(duckdb_query_flow, loader) {
	duckdb::LoadInternal(loader);
}
}
