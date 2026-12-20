#pragma once

#include "flow_config.hpp"
#include "flow_history.hpp"
#include "flow_sampler.hpp"
#include "flow_thread_tracker.hpp"

#include "duckdb/common/progress_bar/progress_bar.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/planner/extension_callback.hpp"

namespace duckdb {

struct DBConfig;

//! Per-connection lifecycle hooks: drives sampling, thread tracking, plan tapping, and history recording
class FlowClientState : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "query_flow";

	FlowClientState(shared_ptr<FlowHistoryStore> history, shared_ptr<FlowSampler> sampler);
	~FlowClientState() override;

	static void RegisterOptimizer(DBConfig &config);

	using ClientContextState::QueryEnd;
	void QueryBegin(ClientContext &context) override;
	void StatementBegin(ClientContext &context) override;
	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) override;
	void OnTaskStart(ClientContext &context) override;
	void OnTaskStop(ClientContext &context) override;

	void PlanOptimized(ClientContext &context, LogicalOperator &plan);
	unique_ptr<FlowQueryRecord> SnapshotObservedQuery(ClientContext &context);
	void WritePageOnQueryEnd(string path, bool include_sql);

private:
	unique_ptr<FlowQueryRecord> StopObserving(ClientContext &context);
	void InstallProgressDisplay(ClientContext &context);
	void RestoreProgressDisplay(ClientContext &context);

	shared_ptr<FlowHistoryStore> history;
	shared_ptr<FlowSampler> sampler;
	shared_ptr<FlowThreadTracker> thread_tracker;
	optional_ptr<ClientContext> observed_context;
	FlowMode observed_mode = FlowMode::OFF;
	bool observed_track_bytes = false;
	string profile_page_path;
	bool profile_page_include_sql = false;
	bool display_installed = false;
	progress_bar_display_create_func_t replaced_display_create_func;
};

class FlowExtensionCallback : public ExtensionCallback {
public:
	FlowExtensionCallback(shared_ptr<FlowHistoryStore> history, shared_ptr<FlowSampler> sampler);

	void OnConnectionOpened(ClientContext &context) override;
	static void Attach(ClientContext &context, shared_ptr<FlowHistoryStore> history, shared_ptr<FlowSampler> sampler);

private:
	shared_ptr<FlowHistoryStore> history;
	shared_ptr<FlowSampler> sampler;
};

} // namespace duckdb
