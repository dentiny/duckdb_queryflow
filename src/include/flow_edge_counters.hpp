#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"

namespace duckdb {

//! Cumulative counters of the rows flowing along one plan edge. Every thread executing the tap on the edge adds to
//! them and the sampler reads them, both with relaxed ordering: each counter is independent, and a reader only needs
//! to eventually see the additions
struct FlowEdgeCounters {
	atomic<uint64_t> rows {0};
	atomic<uint64_t> chunks {0};
};

} // namespace duckdb
