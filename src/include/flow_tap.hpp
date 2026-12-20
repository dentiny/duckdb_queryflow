#pragma once

#include "flow_plan.hpp"

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"

namespace duckdb {

class FlowThreadTracker;

//! Logical pass-through operator placed on a plan edge to count rows, chunks, and optionally bytes
class LogicalFlowTap : public LogicalExtensionOperator {
public:
	static constexpr const char *OPERATOR_NAME = "QUERY_FLOW_TAP";

	LogicalFlowTap(idx_t edge_id, shared_ptr<FlowEdgeCounters> counters, shared_ptr<FlowThreadTracker> thread_tracker);

	static void Insert(unique_ptr<LogicalOperator> &child, idx_t edge_id, shared_ptr<FlowEdgeCounters> counters,
	                   shared_ptr<FlowThreadTracker> thread_tracker);

	idx_t edge_id;
	shared_ptr<FlowEdgeCounters> counters;
	shared_ptr<FlowThreadTracker> thread_tracker;

public:
	vector<ColumnBinding> GetColumnBindings() override;
	optional_ptr<const string> GetTypeBindingVerificationIdentifier() const noexcept override;
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override;
	unique_ptr<LogicalOperator> Copy(ClientContext &context) const override;

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
	string GetExtensionName() const override;
	bool SupportSerialization() const override {
		return false;
	}

protected:
	void ResolveTypes() override;
};

//! Physical pass-through operator emitting its input chunk unchanged without copying
class PhysicalFlowTap : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;
	static constexpr idx_t FLUSH_INTERVAL_CHUNKS = 8;

	PhysicalFlowTap(PhysicalPlan &physical_plan, PhysicalOperator &child, idx_t edge_id,
	                shared_ptr<FlowEdgeCounters> counters, shared_ptr<FlowThreadTracker> thread_tracker,
	                idx_t estimated_cardinality);

	idx_t edge_id;
	shared_ptr<FlowEdgeCounters> counters;
	shared_ptr<FlowThreadTracker> thread_tracker;

public:
	unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;

	bool ParallelOperator() const override {
		return true;
	}
	OrderPreservationType OperatorOrder() const override {
		return OrderPreservationType::INSERTION_ORDER;
	}
	PipelineExternalInputSupport GetExternalInputSupport() const override {
		return PipelineExternalInputSupport::SUPPORTED;
	}

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
};

//! Inserts LogicalFlowTap operators on all safe-to-tap child edges of the optimized plan
void InsertFlowTaps(LogicalOperator &root, FlowPlan &flow_plan, bool track_bytes,
                    shared_ptr<FlowThreadTracker> thread_tracker);

} // namespace duckdb
