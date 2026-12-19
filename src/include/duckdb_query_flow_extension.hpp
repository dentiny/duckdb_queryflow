#pragma once

#include "duckdb/main/extension.hpp"

namespace duckdb {

class DuckdbQueryFlowExtension : public Extension {
public:
	void Load(ExtensionLoader &db) override;
	std::string Name() override;
	std::string Version() const override;
};

} // namespace duckdb
