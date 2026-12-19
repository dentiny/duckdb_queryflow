#pragma once

#include <cstdint>

namespace duckdb {

//! Monotonic clock in nanoseconds, the time base shared by query records and their samples
int64_t FlowMonotonicNanos();

} // namespace duckdb
