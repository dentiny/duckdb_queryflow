#include "flow_sampler.hpp"

#include "flow_stage.hpp"

#include "duckdb/common/chrono.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

FlowSampler::~FlowSampler() {
	unique_ptr<thread> thread_to_join;
	{
		annotated_lock_guard<annotated_mutex> guard(lock);
		shutdown = true;
		thread_to_join = std::move(sampler_thread);
	}
	wakeup.notify_all();
	if (thread_to_join && thread_to_join->joinable()) {
		thread_to_join->join();
	}
}

void FlowSampler::Begin(ClientContext &context, unique_ptr<FlowQueryRecord> record,
                        shared_ptr<FlowThreadTracker> thread_tracker, idx_t sample_ms) {
	D_ASSERT(sample_ms > 0);
	{
		annotated_lock_guard<annotated_mutex> guard(lock);
		// Started before registering the query, so a failure to start it leaves no query the caller thinks unobserved
		if (!sampler_thread) {
			sampler_thread = make_uniq<thread>([this]() { Run(); });
		}
		ObservedQuery query;
		record->sample_ms = sample_ms;
		query.record = std::move(record);
		query.thread_tracker = std::move(thread_tracker);
		query.sample_ms = sample_ms;
		queries[context] = std::move(query);
	}
	wakeup.notify_all();
}

void FlowSampler::StatementBegin(ClientContext &context) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto entry = queries.find(context);
	if (entry != queries.end()) {
		entry->second.record->statement_count++;
	}
}

void FlowSampler::SetStatementPlan(ClientContext &context, unique_ptr<FlowPlan> plan) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto entry = queries.find(context);
	if (entry == queries.end()) {
		return;
	}
	auto &record = *entry->second.record;
	plan->statement_index = CurrentStatementIndex(record);
	// A statement is optimized again when it is rebound, and the last plan is the one that runs
	if (!record.plans.empty() && record.plans.back()->statement_index == plan->statement_index) {
		record.plans.back() = std::move(plan);
	} else {
		record.plans.push_back(std::move(plan));
	}
}

unique_ptr<FlowQueryRecord> FlowSampler::End(ClientContext &context) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto entry = queries.find(context);
	if (entry == queries.end()) {
		return nullptr;
	}
	auto record = std::move(entry->second.record);
	queries.erase(entry);
	return record;
}

vector<FlowActiveQuery> FlowSampler::Active() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	vector<FlowActiveQuery> result;
	result.reserve(queries.size());
	for (auto &entry : queries) {
		auto &record = *entry.second.record;
		auto &frames = record.frames;
		if (frames.empty()) {
			continue;
		}
		FlowActiveQuery active;
		active.query_id = record.query_id;
		active.connection_id = record.connection_id;
		active.query = record.query;
		active.mode = record.mode;
		active.statement_index = CurrentStatementIndex(record);
		active.start_time = record.start_time;
		active.frame_count = frames.size();
		active.plan_count = record.plans.size();
		active.latest_frame = frames.back();
		if (frames.size() >= 2 && frames[frames.size() - 2].statement_index == frames.back().statement_index) {
			active.previous_frame = make_uniq<FlowFrame>(frames[frames.size() - 2]);
		}
		result.push_back(std::move(active));
	}
	return result;
}

unique_ptr<FlowFrame> FlowSampler::Latest(ClientContext &context) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto entry = queries.find(context);
	if (entry == queries.end() || entry->second.record->frames.empty()) {
		return nullptr;
	}
	return make_uniq<FlowFrame>(entry->second.record->frames.back());
}

unique_ptr<FlowQueryRecord> FlowSampler::Snapshot(ClientContext &context) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto entry = queries.find(context);
	if (entry == queries.end()) {
		return nullptr;
	}
	return make_uniq<FlowQueryRecord>(*entry->second.record);
}

unique_ptr<FlowQueryRecord> FlowSampler::Snapshot(idx_t query_id) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	for (auto &entry : queries) {
		if (entry.second.record->query_id == query_id) {
			return make_uniq<FlowQueryRecord>(*entry.second.record);
		}
	}
	return nullptr;
}

bool FlowSampler::Interrupt(idx_t query_id) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	for (auto &entry : queries) {
		if (entry.second.record->query_id == query_id) {
			entry.first.get().Interrupt();
			return true;
		}
	}
	return false;
}

idx_t FlowSampler::CurrentStatementIndex(const FlowQueryRecord &record) {
	return record.statement_count == 0 ? 0 : record.statement_count - 1;
}

namespace {

optional_ptr<const FlowPlan> StatementPlan(const FlowQueryRecord &record, idx_t statement_index) {
	// Until the statement is optimized, the last plan belongs to a previous statement
	if (!record.plans.empty() && record.plans.back()->statement_index == statement_index) {
		return record.plans.back().get();
	}
	return nullptr;
}

} // namespace

void FlowSampler::CaptureEdges(const FlowQueryRecord &record, FlowFrame &frame) {
	auto plan = StatementPlan(record, frame.statement_index);
	if (plan) {
		plan->CaptureEdges(frame);
	}
}

void FlowSampler::ClassifyStage(const FlowQueryRecord &record, FlowFrame &frame) {
	optional_ptr<const FlowFrame> previous;
	if (!record.frames.empty() && record.frames.back().statement_index == frame.statement_index) {
		previous = record.frames.back();
	}
	frame.stage = FlowStage::Classify(StatementPlan(record, frame.statement_index), frame, previous);
}

void FlowSampler::Run() {
	annotated_unique_lock<annotated_mutex> guard(lock);
	// The condition variable calls the predicates with the lock held, which the analysis cannot see through
	auto has_work = [&]() DUCKDB_REQUIRES(lock) {
		return shutdown || !queries.empty();
	};
	auto is_shutdown = [&]() DUCKDB_REQUIRES(lock) {
		return shutdown;
	};
	while (!shutdown) {
		if (queries.empty()) {
			wakeup.wait(guard, has_work);
			continue;
		}
		wakeup.wait_for(guard, milliseconds(NextIntervalMs()), is_shutdown);
		if (!shutdown) {
			SampleAll();
		}
	}
}

void FlowSampler::SampleAll() {
	for (auto &entry : queries) {
		auto &query = entry.second;
		if (++query.ticks % query.stride != 0) {
			continue;
		}
		// An exception escaping the sampler thread would terminate the process, a failed capture only loses a frame
		try {
			auto frame = FlowSnapshotCollector::Capture(entry.first.get(), query.record->start_time);
			frame.statement_index = CurrentStatementIndex(*query.record);
			query.thread_tracker->Capture(frame);
			CaptureEdges(*query.record, frame);
			ClassifyStage(*query.record, frame);
			AppendFrame(query, std::move(frame));
		} catch (...) { // NOLINT
		}
	}
}

idx_t FlowSampler::NextIntervalMs() const {
	D_ASSERT(!queries.empty());
	auto interval = queries.begin()->second.sample_ms;
	for (auto &entry : queries) {
		interval = MinValue(interval, entry.second.sample_ms);
	}
	return interval;
}

void FlowSampler::AppendFrame(ObservedQuery &query, FlowFrame frame) {
	auto &frames = query.record->frames;
	if (frames.size() >= MAX_FRAMES_PER_QUERY) {
		// Keep the baseline frame and every other frame after it, which halves the sampling rate of the history
		idx_t kept = 1;
		for (idx_t i = 2; i < frames.size(); i += 2) {
			frames[kept++] = std::move(frames[i]);
		}
		frames.resize(kept);
		query.stride *= 2;
		query.record->sample_ms *= 2;
	}
	frames.push_back(std::move(frame));
}

} // namespace duckdb
