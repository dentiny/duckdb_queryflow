#include "flow_client_state.hpp"

#include "flow_export.hpp"
#include "flow_profiler_renderer.hpp"
#include "flow_progress.hpp"
#include "flow_stage.hpp"
#include "flow_tap.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"

namespace duckdb {

namespace {

//! Captures a frame closing the record, without its stage. DuckDB resets the progress before QueryEnd and before it
//! renders a profile, so the frame keeps the last progress that was observed
FlowFrame CaptureClosingFrame(ClientContext &context, const FlowQueryRecord &record,
                              const FlowThreadTracker &thread_tracker) {
	auto frame = FlowSnapshotCollector::Capture(context, record.start_time);
	frame.statement_index = FlowSampler::CurrentStatementIndex(record);
	thread_tracker.Capture(frame);
	FlowSampler::CaptureEdges(record, frame);
	if (!record.frames.empty()) {
		auto &last = record.frames.back();
		frame.progress_percentage = last.progress_percentage;
		frame.progress_rows_processed = last.progress_rows_processed;
		frame.progress_rows_total = last.progress_rows_total;
	}
	return frame;
}

void FlowOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	if (!plan) {
		return;
	}
	auto state = input.context.registered_state->Get<FlowClientState>(FlowClientState::STATE_KEY);
	if (state) {
		state->PlanOptimized(input.context, *plan);
	}
}

} // namespace

FlowClientState::FlowClientState(shared_ptr<FlowHistoryStore> history_p, shared_ptr<FlowSampler> sampler_p)
    : history(std::move(history_p)), sampler(std::move(sampler_p)),
      thread_tracker(make_shared_ptr<FlowThreadTracker>()) {
}

FlowClientState::~FlowClientState() {
	// Normally QueryEnd already stopped the observation, unless the context is destroyed during stack unwinding
	if (observed_context) {
		StopObserving(*observed_context);
	}
}

void FlowClientState::RegisterOptimizer(DBConfig &config) {
	OptimizerExtension extension;
	extension.optimize_function = FlowOptimize;
	OptimizerExtension::Register(config, std::move(extension));
}

unique_ptr<FlowQueryRecord> FlowClientState::StopObserving(ClientContext &context) {
	observed_context = nullptr;
	auto record = sampler->End(context);
	thread_tracker->End();
	return record;
}

void FlowClientState::InstallProgressDisplay(ClientContext &context) {
	auto &client_config = ClientConfig::GetConfig(context);
	replaced_display_create_func = client_config.display_create_func;
	display_installed = true;
	auto display_sampler = sampler;
	client_config.display_create_func = [&context, display_sampler]() -> unique_ptr<ProgressBarDisplay> {
		return make_uniq<FlowProgressDisplay>(context, display_sampler);
	};
}

void FlowClientState::RestoreProgressDisplay(ClientContext &context) {
	if (!display_installed) {
		return;
	}
	ClientConfig::GetConfig(context).display_create_func = std::move(replaced_display_create_func);
	replaced_display_create_func = nullptr;
	display_installed = false;
}

void FlowClientState::QueryBegin(ClientContext &context) {
	if (observed_context) {
		StopObserving(*observed_context);
	}
	RestoreProgressDisplay(context);
	profile_page_path.clear();
	// Observing a query must never fail it
	bool progress_bar = false;
	try {
		auto config = FlowConfig::Get(context);
		auto mode = config.mode;
		if (!config.Enabled()) {
			// The flow_html profile of a query replays its flow, so the query is observed even if the mode is off
			if (!FlowProfilerRenderer::ProfilesQueries(context)) {
				return;
			}
			mode = FlowMode::TAP;
		}
		progress_bar = config.progress_bar;
		auto record = make_uniq<FlowQueryRecord>();
		if (context.transaction.HasActiveTransaction()) {
			record->query_id = context.transaction.GetActiveQuery();
		}
		record->connection_id = context.GetConnectionId();
		record->query = context.GetCurrentQuery();
		record->mode = mode;
		record->start_time = TimePoint::Tick();
		auto baseline = FlowSnapshotCollector::CaptureBaseline(context);
		baseline.stage = FlowStage::PLANNING;
		record->frames.push_back(std::move(baseline));
		// Begins before the sampler can capture the query, so no frame shows the threads of the previous query
		thread_tracker->Begin();
		sampler->Begin(context, std::move(record), thread_tracker, NumericCast<idx_t>(config.sample_ms));
		observed_context = &context;
		observed_mode = mode;
		observed_track_bytes = config.track_bytes;
	} catch (...) { // NOLINT
		thread_tracker->End();
		return;
	}
	if (!progress_bar) {
		return;
	}
	try {
		InstallProgressDisplay(context);
	} catch (...) { // NOLINT
		RestoreProgressDisplay(context);
	}
}

void FlowClientState::StatementBegin(ClientContext &context) {
	if (observed_context) {
		sampler->StatementBegin(context);
	}
}

void FlowClientState::QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) {
	if (!observed_context) {
		return;
	}
	// QueryEnd also runs while a connection is being destroyed, so it must not throw
	try {
		string page_path;
		std::swap(page_path, profile_page_path);
		RestoreProgressDisplay(context);
		auto record = StopObserving(context);
		if (!record) {
			return;
		}
		record->end_time = TimePoint::Tick();
		if (error && error->HasError()) {
			record->status =
			    error->Type() == ExceptionType::INTERRUPT ? FlowQueryStatus::CANCELLED : FlowQueryStatus::FAILED;
			record->error = error->Message();
		} else {
			record->status = FlowQueryStatus::SUCCEEDED;
		}
		auto frame = CaptureClosingFrame(context, *record, *thread_tracker);
		frame.stage = FlowStage::FINISHED;
		record->frames.push_back(std::move(frame));
		auto config = FlowConfig::Get(context);
		FlowHistoryStore::Fit(*record, config.max_memory);
		auto finished = shared_ptr<const FlowQueryRecord>(std::move(record));
		history->Push(finished, NumericCast<idx_t>(config.max_history), config.max_memory);
		if (!page_path.empty()) {
			FlowHtmlExporter::WriteFile(context, page_path, vector<shared_ptr<const FlowQueryRecord>> {finished},
			                            profile_page_include_sql);
		}
	} catch (...) { // NOLINT
	}
}

unique_ptr<FlowQueryRecord> FlowClientState::SnapshotObservedQuery(ClientContext &context) {
	if (!observed_context) {
		return nullptr;
	}
	auto record = sampler->Snapshot(context);
	if (!record) {
		return nullptr;
	}
	record->end_time = TimePoint::Tick();
	auto frame = CaptureClosingFrame(context, *record, *thread_tracker);
	FlowSampler::ClassifyStage(*record, frame);
	record->frames.push_back(std::move(frame));
	return record;
}

void FlowClientState::WritePageOnQueryEnd(string path, bool include_sql) {
	if (!observed_context) {
		return;
	}
	profile_page_path = std::move(path);
	profile_page_include_sql = include_sql;
}

void FlowClientState::PlanOptimized(ClientContext &context, LogicalOperator &plan) {
	if (!observed_context) {
		return;
	}
	// An exception thrown here would fail the query. If tapping fails half way, the taps already placed are harmless
	try {
		auto flow_plan = FlowPlan::Extract(plan);
		if (observed_mode == FlowMode::TAP) {
			InsertFlowTaps(plan, *flow_plan, observed_track_bytes, thread_tracker);
		}
		sampler->SetStatementPlan(context, std::move(flow_plan));
	} catch (...) { // NOLINT
	}
}

// An exception thrown here would fail the task, and with it the query
void FlowClientState::OnTaskStart(ClientContext &context) {
	try {
		thread_tracker->TaskStart();
	} catch (...) { // NOLINT
	}
}

void FlowClientState::OnTaskStop(ClientContext &context) {
	try {
		thread_tracker->TaskStop();
	} catch (...) { // NOLINT
	}
}

FlowExtensionCallback::FlowExtensionCallback(shared_ptr<FlowHistoryStore> history_p, shared_ptr<FlowSampler> sampler_p)
    : history(std::move(history_p)), sampler(std::move(sampler_p)) {
}

void FlowExtensionCallback::OnConnectionOpened(ClientContext &context) {
	Attach(context, history, sampler);
}

void FlowExtensionCallback::Attach(ClientContext &context, shared_ptr<FlowHistoryStore> history,
                                   shared_ptr<FlowSampler> sampler) {
	context.registered_state->GetOrCreate<FlowClientState>(FlowClientState::STATE_KEY, std::move(history),
	                                                       std::move(sampler));
}

} // namespace duckdb
