#include "flow_thread_cpu.hpp"

#if defined(__APPLE__)
#include <mach/mach.h>
#include <pthread.h>
#elif defined(__linux__)
#include <pthread.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
#endif

namespace duckdb {

FlowThreadCpuClock FlowThreadCpuClock::ResolveCallingThread() {
	FlowThreadCpuClock clock;
#if defined(__APPLE__)
	// Unlike mach_thread_self, pthread_mach_thread_np adds no reference to the port, so there is no port to release
	auto port = pthread_mach_thread_np(pthread_self());
	uint64_t thread_id = 0;
	if (port != MACH_PORT_NULL && pthread_threadid_np(nullptr, &thread_id) == 0) {
		clock.native_clock = static_cast<int64_t>(port);
		clock.os_thread_id = thread_id;
		clock.supported = true;
	}
#elif defined(__linux__)
	clockid_t clock_id;
	if (pthread_getcpuclockid(pthread_self(), &clock_id) == 0) {
		clock.native_clock = static_cast<int64_t>(clock_id);
		clock.os_thread_id = static_cast<uint64_t>(syscall(SYS_gettid));
		clock.supported = true;
	}
#endif
	return clock;
}

const FlowThreadCpuClock &FlowThreadCpuClock::Current() {
	thread_local const FlowThreadCpuClock clock = ResolveCallingThread();
	return clock;
}

bool FlowThreadCpuClock::TryReadCpuNanos(uint64_t &cpu_ns) const {
	if (!supported) {
		return false;
	}
#if defined(__APPLE__)
	thread_basic_info_data_t info;
	mach_msg_type_number_t count = THREAD_BASIC_INFO_COUNT;
	auto status = thread_info(static_cast<thread_act_t>(native_clock), THREAD_BASIC_INFO,
	                          reinterpret_cast<thread_info_t>(&info), &count);
	if (status != KERN_SUCCESS) {
		return false;
	}
	auto micros = [](const time_value_t &time) {
		return static_cast<uint64_t>(time.seconds) * 1000000 + static_cast<uint64_t>(time.microseconds);
	};
	cpu_ns = (micros(info.user_time) + micros(info.system_time)) * 1000;
	return true;
#elif defined(__linux__)
	timespec time;
	if (clock_gettime(static_cast<clockid_t>(native_clock), &time) != 0) {
		return false;
	}
	cpu_ns = static_cast<uint64_t>(time.tv_sec) * 1000000000 + static_cast<uint64_t>(time.tv_nsec);
	return true;
#else
	return false;
#endif
}

} // namespace duckdb
