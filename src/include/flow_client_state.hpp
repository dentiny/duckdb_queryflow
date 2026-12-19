#pragma once

#include "flow_history.hpp"

#include "duckdb.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/planner/extension_callback.hpp"

namespace duckdb {

//! Per-connection state that tracks the lifecycle of the query running on the connection and records it into the
//! history when it ends. Owned by the ClientContext and destroyed with it
class FlowClientState : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "query_flow";

	explicit FlowClientState(shared_ptr<FlowHistoryStore> history);

	using ClientContextState::QueryEnd;
	void QueryBegin(ClientContext &context) override;
	void StatementBegin(ClientContext &context) override;
	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) override;

private:
	shared_ptr<FlowHistoryStore> history;
	//! The query running on this connection, null when none is running or query flow was off when it began
	unique_ptr<FlowQueryRecord> active_query;
};

//! Attaches a FlowClientState to every connection opened after the extension is loaded
class FlowExtensionCallback : public ExtensionCallback {
public:
	explicit FlowExtensionCallback(shared_ptr<FlowHistoryStore> history);

	void OnConnectionOpened(ClientContext &context) override;

	//! Attaches a FlowClientState to the connection, no-op if it already has one
	static void Attach(ClientContext &context, shared_ptr<FlowHistoryStore> history);

private:
	shared_ptr<FlowHistoryStore> history;
};

} // namespace duckdb
