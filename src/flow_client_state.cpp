#include "flow_client_state.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

FlowClientState::FlowClientState(shared_ptr<FlowHistoryStore> history_p) : history(std::move(history_p)) {
}

void FlowClientState::QueryBegin(ClientContext &context) {
	active_query.reset();
	auto config = FlowConfig::Get(context);
	if (!config.Enabled()) {
		return;
	}
	auto record = make_uniq<FlowQueryRecord>();
	if (context.transaction.HasActiveTransaction()) {
		record->query_id = context.transaction.GetActiveQuery();
	}
	record->connection_id = context.GetConnectionId();
	record->query = context.GetCurrentQuery();
	record->mode = config.mode;
	record->start_time = Timestamp::GetCurrentTimestamp();
	record->start_ns = FlowMonotonicNanos();
	active_query = std::move(record);
}

void FlowClientState::StatementBegin(ClientContext &context) {
	if (active_query) {
		active_query->statement_count++;
	}
}

void FlowClientState::QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) {
	if (!active_query) {
		return;
	}
	auto record = std::move(active_query);
	record->end_time = Timestamp::GetCurrentTimestamp();
	record->end_ns = FlowMonotonicNanos();
	if (error && error->HasError()) {
		record->status =
		    error->Type() == ExceptionType::INTERRUPT ? FlowQueryStatus::CANCELLED : FlowQueryStatus::FAILED;
		record->error = error->Message();
	} else {
		record->status = FlowQueryStatus::SUCCEEDED;
	}
	// QueryEnd also runs while a connection is being destroyed, so it must not throw
	try {
		auto max_history = NumericCast<idx_t>(FlowConfig::Get(context).max_history);
		history->Push(std::move(*record), max_history);
	} catch (...) { // NOLINT
	}
}

FlowExtensionCallback::FlowExtensionCallback(shared_ptr<FlowHistoryStore> history_p) : history(std::move(history_p)) {
}

void FlowExtensionCallback::OnConnectionOpened(ClientContext &context) {
	Attach(context, history);
}

void FlowExtensionCallback::Attach(ClientContext &context, shared_ptr<FlowHistoryStore> history) {
	context.registered_state->GetOrCreate<FlowClientState>(FlowClientState::STATE_KEY, std::move(history));
}

} // namespace duckdb
