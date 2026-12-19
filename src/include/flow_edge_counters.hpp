#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"

namespace duckdb {

//! Cumulative counters of the rows flowing along one plan edge. Every thread executing the tap on the edge adds to
//! them and the sampler reads them, both with relaxed ordering: each counter is independent, and a reader only needs
//! to eventually see the additions
struct FlowEdgeCounters {
	explicit FlowEdgeCounters(bool track_bytes_p) : track_bytes(track_bytes_p) {
	}

	//! Whether the tap also counts bytes, see FlowChunkBytes
	const bool track_bytes;
	atomic<uint64_t> rows {0};
	atomic<uint64_t> chunks {0};
	//! Stays 0 unless track_bytes
	atomic<uint64_t> bytes {0};
};

} // namespace duckdb
