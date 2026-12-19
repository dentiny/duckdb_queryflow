#define DUCKDB_EXTENSION_MAIN

#include "duckdb_query_flow_extension.hpp"

#include "flow_config.hpp"
#include "flow_status_function.hpp"

#include "duckdb.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {

void LoadInternal(ExtensionLoader &loader) {
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	FlowConfig::Register(config);
	RegisterFlowStatusFunction(loader);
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
