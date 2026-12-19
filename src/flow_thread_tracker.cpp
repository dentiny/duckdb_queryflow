#include "flow_thread_tracker.hpp"

namespace duckdb {

void FlowThreadTracker::Begin() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	threads.clear();
	tracking = true;
}

void FlowThreadTracker::End() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	tracking = false;
	// Steps still running are left unaccounted: their threads may exit once untracked, so Capture must not read their
	// clocks anymore
	for (auto &thread : threads) {
		thread.step_depth = 0;
	}
}

optional_ptr<FlowThreadTracker::TrackedThread> FlowThreadTracker::Find(std::thread::id thread_id) {
	for (auto &thread : threads) {
		if (thread.thread_id == thread_id) {
			return thread;
		}
	}
	return nullptr;
}

void FlowThreadTracker::TaskStart() {
	if (!tracking.load(std::memory_order_relaxed)) {
		return;
	}
	// Read the clock before taking the lock, to keep the section that other workers wait on short
	auto &clock = FlowThreadCpuClock::Current();
	uint64_t now_cpu_ns = 0;
	auto now_cpu_known = clock.TryReadCpuNanos(now_cpu_ns);

	annotated_lock_guard<annotated_mutex> guard(lock);
	if (!tracking) {
		return;
	}
	auto thread_id = std::this_thread::get_id();
	auto thread = Find(thread_id);
	if (!thread) {
		TrackedThread new_thread;
		new_thread.thread_id = thread_id;
		new_thread.clock = clock;
		threads.push_back(new_thread);
		thread = threads.back();
	}
	if (thread->step_depth++ == 0) {
		thread->step_start_cpu_ns = now_cpu_ns;
		thread->step_start_cpu_known = now_cpu_known;
	}
}

void FlowThreadTracker::TaskStop() {
	if (!tracking.load(std::memory_order_relaxed)) {
		return;
	}
	uint64_t now_cpu_ns = 0;
	auto now_cpu_known = FlowThreadCpuClock::Current().TryReadCpuNanos(now_cpu_ns);

	annotated_lock_guard<annotated_mutex> guard(lock);
	if (!tracking) {
		return;
	}
	auto thread = Find(std::this_thread::get_id());
	// The step may have started before tracking began
	if (!thread || thread->step_depth == 0) {
		return;
	}
	if (--thread->step_depth > 0) {
		return;
	}
	if (thread->step_start_cpu_known && now_cpu_known && now_cpu_ns >= thread->step_start_cpu_ns) {
		thread->finished_cpu_ns += now_cpu_ns - thread->step_start_cpu_ns;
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
		thread_frame.os_thread_id = thread.clock.OsThreadId();
		thread_frame.cpu_time_ns = thread.finished_cpu_ns;
		thread_frame.running = thread.step_depth > 0;
		// A running thread needs the lock to finish its step, so it cannot exit while its clock is read here
		uint64_t now_cpu_ns = 0;
		if (thread_frame.running && thread.step_start_cpu_known && thread.clock.TryReadCpuNanos(now_cpu_ns) &&
		    now_cpu_ns >= thread.step_start_cpu_ns) {
			thread_frame.cpu_time_ns += now_cpu_ns - thread.step_start_cpu_ns;
		}
		frame.cpu_time_ns += thread_frame.cpu_time_ns;
		frame.running_thread_count += thread_frame.running ? 1 : 0;
		frame.threads.push_back(thread_frame);
	}
}

} // namespace duckdb
