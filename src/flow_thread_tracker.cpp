#include "flow_thread_tracker.hpp"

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

namespace {

//! Slot of the calling thread for the query it last looked it up for, see FlowThreadTracker::SetActiveEdge
struct ActiveEdgeCache {
	//! 0 until the thread looks up a slot, since generations start at 1
	uint64_t generation = 0;
	shared_ptr<atomic<idx_t>> slot;
};

thread_local ActiveEdgeCache active_edge_cache;
atomic<uint64_t> next_generation {1};

} // namespace

const FlowThreadTracker::CpuClock &FlowThreadTracker::CpuClock::Current() {
	thread_local const CpuClock clock = []() {
		CpuClock resolved;
#if defined(__APPLE__)
		// Unlike mach_thread_self, pthread_mach_thread_np adds no reference to the port, so there is no port to release
		auto port = pthread_mach_thread_np(pthread_self());
		uint64_t tid = 0;
		if (port != MACH_PORT_NULL && pthread_threadid_np(nullptr, &tid) == 0) {
			resolved.native_clock = static_cast<int64_t>(port);
			resolved.os_thread_id = tid;
			resolved.supported = true;
		}
#elif defined(__linux__)
		clockid_t clock_id;
		if (pthread_getcpuclockid(pthread_self(), &clock_id) == 0) {
			resolved.native_clock = static_cast<int64_t>(clock_id);
			resolved.os_thread_id = static_cast<uint64_t>(syscall(SYS_gettid));
			resolved.supported = true;
		}
#endif
		return resolved;
	}();
	return clock;
}

bool FlowThreadTracker::CpuClock::TryReadCpuNanos(uint64_t &cpu_ns) const {
	if (!supported) {
		return false;
	}
#if defined(__APPLE__)
	thread_basic_info_data_t info;
	mach_msg_type_number_t count = THREAD_BASIC_INFO_COUNT;
	if (thread_info(static_cast<thread_act_t>(native_clock), THREAD_BASIC_INFO, reinterpret_cast<thread_info_t>(&info),
	                &count) != KERN_SUCCESS) {
		return false;
	}
	auto micros = [](const time_value_t &t) {
		return static_cast<uint64_t>(t.seconds) * 1000000 + static_cast<uint64_t>(t.microseconds);
	};
	cpu_ns = (micros(info.user_time) + micros(info.system_time)) * 1000;
	return true;
#elif defined(__linux__)
	timespec ts;
	if (clock_gettime(static_cast<clockid_t>(native_clock), &ts) != 0) {
		return false;
	}
	cpu_ns = static_cast<uint64_t>(ts.tv_sec) * 1000000000 + static_cast<uint64_t>(ts.tv_nsec);
	return true;
#else
	return false;
#endif
}

void FlowThreadTracker::Begin() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	threads.clear();
	generation = next_generation.fetch_add(1);
	tracking = true;
}

void FlowThreadTracker::End() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	tracking = false;
	// Steps still running are left unaccounted: their threads may exit once untracked, so Capture must not read their
	// clocks anymore
	for (auto &thread : threads) {
		thread.step_depth = 0;
		thread.active_edge->store(DConstants::INVALID_INDEX, std::memory_order_relaxed);
	}
}

optional_ptr<FlowThreadTracker::TrackedThread> FlowThreadTracker::Find(thread_id id) {
	for (auto &thread : threads) {
		if (thread.id == id) {
			return thread;
		}
	}
	return nullptr;
}

void FlowThreadTracker::CacheActiveEdgeSlot(optional_ptr<TrackedThread> thread) {
	active_edge_cache.generation = generation;
	active_edge_cache.slot = thread ? thread->active_edge : nullptr;
}

void FlowThreadTracker::TaskStart() {
	if (!tracking.load(std::memory_order_relaxed)) {
		return;
	}
	// Read the clock before taking the lock, to keep the section that other workers wait on short
	auto &clock = CpuClock::Current();
	uint64_t now_cpu_ns = 0;
	auto now_cpu_known = clock.TryReadCpuNanos(now_cpu_ns);

	annotated_lock_guard<annotated_mutex> guard(lock);
	if (!tracking) {
		return;
	}
	auto id = ThreadUtil::GetThreadId();
	auto thread = Find(id);
	if (!thread) {
		TrackedThread new_thread;
		new_thread.id = id;
		new_thread.clock = clock;
		new_thread.active_edge = make_shared_ptr<ActiveEdgeSlot>(DConstants::INVALID_INDEX);
		threads.push_back(std::move(new_thread));
		thread = threads.back();
	}
	if (thread->step_depth++ == 0) {
		thread->step_start_cpu_ns = now_cpu_ns;
		thread->step_start_cpu_known = now_cpu_known;
		thread->active_edge->store(DConstants::INVALID_INDEX, std::memory_order_relaxed);
	}
	// The thread may have executed a step of another query since it last looked up its slot
	CacheActiveEdgeSlot(thread);
}

void FlowThreadTracker::TaskStop() {
	if (!tracking.load(std::memory_order_relaxed)) {
		return;
	}
	uint64_t now_cpu_ns = 0;
	auto now_cpu_known = CpuClock::Current().TryReadCpuNanos(now_cpu_ns);

	annotated_lock_guard<annotated_mutex> guard(lock);
	if (!tracking) {
		return;
	}
	auto thread = Find(ThreadUtil::GetThreadId());
	// The step may have started before tracking began
	if (!thread || thread->step_depth == 0 || --thread->step_depth > 0) {
		return;
	}
	if (thread->step_start_cpu_known && now_cpu_known && now_cpu_ns >= thread->step_start_cpu_ns) {
		thread->finished_cpu_ns += now_cpu_ns - thread->step_start_cpu_ns;
	}
	thread->active_edge->store(DConstants::INVALID_INDEX, std::memory_order_relaxed);
}

void FlowThreadTracker::SetActiveEdge(idx_t edge_id) {
	if (active_edge_cache.generation != generation.load(std::memory_order_relaxed)) {
		annotated_lock_guard<annotated_mutex> guard(lock);
		CacheActiveEdgeSlot(tracking ? Find(ThreadUtil::GetThreadId()) : nullptr);
	}
	if (active_edge_cache.slot) {
		active_edge_cache.slot->store(edge_id, std::memory_order_relaxed);
	}
}

void FlowThreadTracker::Capture(FlowFrame &frame) const {
	annotated_lock_guard<annotated_mutex> guard(lock);
	frame.cpu_time_ns = 0;
	frame.running_thread_count = 0;
	frame.threads.clear();
	frame.threads.reserve(threads.size());
	for (auto &thread : threads) {
		FlowThreadFrame thread_frame;
		thread_frame.os_thread_id = thread.clock.os_thread_id;
		thread_frame.cpu_time_ns = thread.finished_cpu_ns;
		thread_frame.running = thread.step_depth > 0;
		// A running thread needs the lock to finish its step, so it cannot exit while its clock is read here
		uint64_t now_cpu_ns = 0;
		if (thread_frame.running && thread.step_start_cpu_known && thread.clock.TryReadCpuNanos(now_cpu_ns) &&
		    now_cpu_ns >= thread.step_start_cpu_ns) {
			thread_frame.cpu_time_ns += now_cpu_ns - thread.step_start_cpu_ns;
		}
		if (thread_frame.running) {
			auto active_edge_id = thread.active_edge->load(std::memory_order_relaxed);
			if (active_edge_id != DConstants::INVALID_INDEX) {
				thread_frame.active_edge_id = active_edge_id;
			}
		}
		frame.cpu_time_ns += thread_frame.cpu_time_ns;
		frame.running_thread_count += thread_frame.running ? 1 : 0;
		frame.threads.push_back(thread_frame);
	}
}

} // namespace duckdb
