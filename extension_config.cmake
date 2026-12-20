# This file is included by DuckDB's build system. It specifies which extension to load

# Extension from this repo
duckdb_extension_load(duckdb_query_flow
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
)

# Any extra extensions that should be built
# The tests read the exported traces back with the json extension
duckdb_extension_load(json)
# The TPC-H test and benchmark/tpch.sh generate and query TPC-H
duckdb_extension_load(tpch)