#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

//! CPU clock of one OS thread, resolved on the thread itself and readable from any thread. Reading the clock of a
//! thread that has exited is undefined (its id may already belong to another thread), so a reader must know the
//! thread is still alive. Supported on Linux and macOS, elsewhere every read fails
class FlowThreadCpuClock {
public:
	//! The clock of the calling thread, resolved once per thread
	static const FlowThreadCpuClock &Current();

	//! OS thread id, e.g. the TID shown by top -H on Linux, 0 if unsupported
	uint64_t OsThreadId() const {
		return os_thread_id;
	}
	//! Reads the user plus system CPU time the thread consumed since it started, in nanoseconds
	bool TryReadCpuNanos(uint64_t &cpu_ns) const;

private:
	static FlowThreadCpuClock ResolveCallingThread();

	bool supported = false;
	uint64_t os_thread_id = 0;
	//! clockid_t on Linux, mach_port_t on macOS
	int64_t native_clock = 0;
};

} // namespace duckdb
