#include "flow_tap_operator.hpp"

#include "flow_chunk_bytes.hpp"
#include "flow_thread_tracker.hpp"

#include "duckdb/execution/physical_plan_generator.hpp"

namespace duckdb {

namespace {

const string &TapIdentifier() {
	static const string identifier = "duckdb_query_flow.tap";
	return identifier;
}

//! Per-thread state of a tap, accumulating the counts of its thread until they are published
class FlowTapState : public OperatorState {
public:
	explicit FlowTapState(shared_ptr<FlowEdgeCounters> counters_p) : counters(std::move(counters_p)) {
	}
	// Also publishes on destruction, in case the pipeline ends without finalizing its operators
	~FlowTapState() override {
		Publish();
	}

	void Finalize(const PhysicalOperator &op, ExecutionContext &context) override {
		Publish();
	}

	void Add(const DataChunk &chunk) {
		pending_rows += chunk.size();
		if (counters->track_bytes) {
			pending_bytes += FlowChunkBytes(chunk);
		}
		if (++pending_chunks >= PhysicalFlowTap::FLUSH_INTERVAL_CHUNKS) {
			Publish();
		}
	}

private:
	void Publish() {
		if (pending_chunks == 0) {
			return;
		}
		counters->rows.fetch_add(pending_rows, std::memory_order_relaxed);
		counters->chunks.fetch_add(pending_chunks, std::memory_order_relaxed);
		if (pending_bytes != 0) {
			counters->bytes.fetch_add(pending_bytes, std::memory_order_relaxed);
		}
		pending_rows = 0;
		pending_chunks = 0;
		pending_bytes = 0;
	}

	shared_ptr<FlowEdgeCounters> counters;
	uint64_t pending_rows = 0;
	uint64_t pending_chunks = 0;
	uint64_t pending_bytes = 0;
};

} // namespace

LogicalFlowTap::LogicalFlowTap(idx_t edge_id_p, shared_ptr<FlowEdgeCounters> counters_p,
                               shared_ptr<FlowThreadTracker> thread_tracker_p)
    : edge_id(edge_id_p), counters(std::move(counters_p)), thread_tracker(std::move(thread_tracker_p)) {
}

void LogicalFlowTap::Insert(unique_ptr<LogicalOperator> &child, idx_t edge_id, shared_ptr<FlowEdgeCounters> counters,
                            shared_ptr<FlowThreadTracker> thread_tracker) {
	auto tap = make_uniq<LogicalFlowTap>(edge_id, std::move(counters), std::move(thread_tracker));
	tap->types = child->types;
	// Some joins and samples are planned from the estimated cardinality of their input
	tap->estimated_cardinality = child->estimated_cardinality;
	tap->has_estimated_cardinality = child->has_estimated_cardinality;
	tap->children.reserve(1);
	// Nothing below can throw, so the child cannot be lost half way
	tap->children.push_back(std::move(child));
	child = std::move(tap);
}

vector<ColumnBinding> LogicalFlowTap::GetColumnBindings() {
	return children[0]->GetColumnBindings();
}

void LogicalFlowTap::ResolveTypes() {
	types = children[0]->types;
}

optional_ptr<const string> LogicalFlowTap::GetTypeBindingVerificationIdentifier() const noexcept {
	return TapIdentifier();
}

PhysicalOperator &LogicalFlowTap::CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) {
	auto &child = planner.CreatePlan(*children[0]);
	return planner.Make<PhysicalFlowTap>(child, edge_id, counters, thread_tracker, estimated_cardinality);
}

unique_ptr<LogicalOperator> LogicalFlowTap::Copy(ClientContext &context) const {
	auto copy = make_uniq<LogicalFlowTap>(edge_id, counters, thread_tracker);
	copy->children.push_back(children[0]->Copy(context));
	copy->types = types;
	copy->estimated_cardinality = estimated_cardinality;
	copy->has_estimated_cardinality = has_estimated_cardinality;
	return std::move(copy);
}

string LogicalFlowTap::GetName() const {
	return OPERATOR_NAME;
}

InsertionOrderPreservingMap<string> LogicalFlowTap::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Edge"] = to_string(edge_id);
	SetParamsEstimatedCardinality(result);
	return result;
}

string LogicalFlowTap::GetExtensionName() const {
	return "duckdb_query_flow";
}

PhysicalFlowTap::PhysicalFlowTap(PhysicalPlan &physical_plan, PhysicalOperator &child, idx_t edge_id_p,
                                 shared_ptr<FlowEdgeCounters> counters_p,
                                 shared_ptr<FlowThreadTracker> thread_tracker_p, idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, child.GetTypes(), estimated_cardinality),
      edge_id(edge_id_p), counters(std::move(counters_p)), thread_tracker(std::move(thread_tracker_p)) {
	children.push_back(child);
}

unique_ptr<OperatorState> PhysicalFlowTap::GetOperatorState(ExecutionContext &context) const {
	return make_uniq<FlowTapState>(counters);
}

OperatorResultType PhysicalFlowTap::Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                            GlobalOperatorState &gstate, OperatorState &state) const {
	chunk.Reference(input);
	thread_tracker->SetActiveEdge(edge_id);
	state.Cast<FlowTapState>().Add(input);
	return OperatorResultType::NEED_MORE_INPUT;
}

string PhysicalFlowTap::GetName() const {
	return LogicalFlowTap::OPERATOR_NAME;
}

InsertionOrderPreservingMap<string> PhysicalFlowTap::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Edge"] = to_string(edge_id);
	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

} // namespace duckdb
