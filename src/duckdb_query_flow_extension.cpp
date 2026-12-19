#define DUCKDB_EXTENSION_MAIN

#include "duckdb_query_flow_extension.hpp"
#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/function/scalar_function.hpp"
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>

// OpenSSL linked through vcpkg
#include <openssl/opensslv.h>

namespace duckdb {

inline void DuckdbQueryFlowScalarFun(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &name_vector = args.data[0];
	UnaryExecutor::Execute<string_t, string_t>(name_vector, result, args.size(), [&](string_t name) {
		return StringVector::AddString(result, "...........🦆 " + name.GetString());
	});
}

inline void DuckdbQueryFlowOpenSSLVersionScalarFun(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &name_vector = args.data[0];
	UnaryExecutor::Execute<string_t, string_t>(name_vector, result, args.size(), [&](string_t name) {
		return StringVector::AddString(result, "DuckdbQueryFlow " + name.GetString() +
		                                           ", my linked OpenSSL version is " + OPENSSL_VERSION_TEXT);
	});
}

static void LoadInternal(ExtensionLoader &loader) {
	// Register a scalar function
	auto duckdb_query_flow_scalar_function =
	    ScalarFunction("duckdb_query_flow", {LogicalType::VARCHAR}, LogicalType::VARCHAR, DuckdbQueryFlowScalarFun);

	loader.RegisterFunction(duckdb_query_flow_scalar_function);

	// Register another scalar function
	auto duckdb_query_flow_openssl_version_scalar_function =
	    ScalarFunction("duckdb_query_flow_openssl_version", {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                   DuckdbQueryFlowOpenSSLVersionScalarFun);
	loader.RegisterFunction(duckdb_query_flow_openssl_version_scalar_function);
}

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
