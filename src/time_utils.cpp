#include "time_utils.hpp"

#include <chrono>

namespace duckdb {

int64_t FlowMonotonicNanos() {
	auto now = std::chrono::steady_clock::now().time_since_epoch();
	return std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
}

} // namespace duckdb
