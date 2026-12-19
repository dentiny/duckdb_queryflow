#pragma once

#include "flow_history.hpp"
#include "flow_sampler.hpp"

#include "duckdb/main/client_context_state.hpp"
#include "duckdb/planner/extension_callback.hpp"

namespace duckdb {

//! Per-connection state that hands the query running on the connection to the sampler while it runs, and records it
//! into the history when it ends. Owned by the ClientContext and destroyed with it
class FlowClientState : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "query_flow";

	FlowClientState(shared_ptr<FlowHistoryStore> history, shared_ptr<FlowSampler> sampler);
	~FlowClientState() override;

	using ClientContextState::QueryEnd;
	void QueryBegin(ClientContext &context) override;
	void StatementBegin(ClientContext &context) override;
	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) override;

private:
	shared_ptr<FlowHistoryStore> history;
	shared_ptr<FlowSampler> sampler;
	//! Set while the query of the connection is observed by the sampler
	optional_ptr<ClientContext> observed_context;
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
