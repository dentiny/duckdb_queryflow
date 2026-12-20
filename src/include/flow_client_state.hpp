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

//! Per-connection state that hands the query running on the connection to the sampler while it runs, tracks the
//! threads executing it, and records it into the history when it ends. Owned by the ClientContext and destroyed with
//! it
class FlowClientState : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "query_flow";

	FlowClientState(shared_ptr<FlowHistoryStore> history, shared_ptr<FlowSampler> sampler);
	~FlowClientState() override;

	//! Registers the optimizer extension that hands the optimized plan of every statement to the FlowClientState of the
	//! connection. It runs after all of DuckDB's own optimizers, so it sees the plan that is executed
	static void RegisterOptimizer(DBConfig &config);

	using ClientContextState::QueryEnd;
	void QueryBegin(ClientContext &context) override;
	void StatementBegin(ClientContext &context) override;
	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) override;
	//! Called on the thread executing a task step of the query, possibly many threads concurrently
	void OnTaskStart(ClientContext &context) override;
	void OnTaskStop(ClientContext &context) override;

	//! Called once DuckDB optimized the plan of the current statement. Records the plan topology if the query is
	//! observed, and taps the plan if it is observed in tap mode
	void PlanOptimized(ClientContext &context, LogicalOperator &plan);

	//! A copy of the record of the observed query as sampled so far, closed by a frame captured now, or null if the
	//! query of the connection is not observed. Its status stays RUNNING
	unique_ptr<FlowQueryRecord> SnapshotObservedQuery(ClientContext &context);
	//! Once the observed query ends, writes the page of FlowHtmlExporter replaying it to path, replacing the page
	//! rendered there from a snapshot while the query was still running. No-op if no query is observed
	void WritePageOnQueryEnd(string path, bool include_sql);

private:
	//! Stops observing the query of the context and returns its record, or null if the sampler did not observe it
	unique_ptr<FlowQueryRecord> StopObserving(ClientContext &context);
	//! Makes the statements of the query print a FlowProgressDisplay as their progress bar, until
	//! RestoreProgressDisplay puts back the display of the connection
	void InstallProgressDisplay(ClientContext &context);
	void RestoreProgressDisplay(ClientContext &context);

	shared_ptr<FlowHistoryStore> history;
	shared_ptr<FlowSampler> sampler;
	//! Reused by every query of the connection, tracking only while a query is observed
	shared_ptr<FlowThreadTracker> thread_tracker;
	//! Set while the query of the connection is observed by the sampler
	optional_ptr<ClientContext> observed_context;
	//! Mode the observed query began in, which it keeps even if it changes the setting
	FlowMode observed_mode = FlowMode::OFF;
	//! Whether the taps of the observed query count bytes, fixed when it began like observed_mode
	bool observed_track_bytes = false;
	//! Set by WritePageOnQueryEnd for the observed query, empty if no page is written when it ends
	string profile_page_path;
	bool profile_page_include_sql = false;
	//! Set while a FlowProgressDisplay is installed, with the display it replaced, null for DuckDB's default
	bool display_installed = false;
	progress_bar_display_create_func_t replaced_display_create_func;
};

//! Attaches a FlowClientState to every connection opened after the extension is loaded
class FlowExtensionCallback : public ExtensionCallback {
public:
	FlowExtensionCallback(shared_ptr<FlowHistoryStore> history, shared_ptr<FlowSampler> sampler);

	void OnConnectionOpened(ClientContext &context) override;

	//! Attaches a FlowClientState to the connection, no-op if it already has one
	static void Attach(ClientContext &context, shared_ptr<FlowHistoryStore> history, shared_ptr<FlowSampler> sampler);

private:
	shared_ptr<FlowHistoryStore> history;
	shared_ptr<FlowSampler> sampler;
};

} // namespace duckdb
