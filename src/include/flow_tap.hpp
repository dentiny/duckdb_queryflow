#pragma once

#include "flow_plan.hpp"

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"

namespace duckdb {

class FlowThreadTracker;

//! Logical pass-through operator placed on a plan edge, between the producer (its only child) and the consumer (its
//! parent), to count the rows flowing along the edge. It exposes exactly the columns of its child, so the rest of the
//! plan is unaffected by its presence
class LogicalFlowTap : public LogicalExtensionOperator {
public:
	static constexpr const char *OPERATOR_NAME = "QUERY_FLOW_TAP";

	LogicalFlowTap(idx_t edge_id, shared_ptr<FlowEdgeCounters> counters, shared_ptr<FlowThreadTracker> thread_tracker);

	//! Places a tap between child and its parent by replacing child with a tap over it. If it throws, child is left
	//! untouched
	static void Insert(unique_ptr<LogicalOperator> &child, idx_t edge_id, shared_ptr<FlowEdgeCounters> counters,
	                   shared_ptr<FlowThreadTracker> thread_tracker);

	//! Edge of the FlowPlan the tap counts
	idx_t edge_id;
	shared_ptr<FlowEdgeCounters> counters;
	//! Tracker of the threads of the query, told which edge each thread last passed a chunk along
	shared_ptr<FlowThreadTracker> thread_tracker;

public:
	vector<ColumnBinding> GetColumnBindings() override;
	//! Opts into DuckDB's standard column binding resolution and verification, which pass the bindings and types of
	//! the child through
	optional_ptr<const string> GetTypeBindingVerificationIdentifier() const noexcept override;
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override;
	unique_ptr<LogicalOperator> Copy(ClientContext &context) const override;

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
	string GetExtensionName() const override;
	//! Taps only live between optimization and physical planning, so they are never serialized
	bool SupportSerialization() const override {
		return false;
	}

protected:
	void ResolveTypes() override;
};

//! Physical counterpart of LogicalFlowTap: a streaming operator that emits its input chunk unchanged, referencing it
//! without a copy, and counts it
class PhysicalFlowTap : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;
	//! Each thread publishes its counts to the shared counters once per this many chunks, and when its pipeline ends,
	//! to keep the threads from contending on the counters for every chunk. A sample can therefore lag behind by up
	//! to this many chunks per thread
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

//! Places a LogicalFlowTap on every child edge of the optimized plan that can be tapped without changing how DuckDB
//! plans and executes the query, and hands the counters of each tap to its edge of flow_plan, which must have been
//! extracted from this plan. Edges are left untapped wherever a tap could change the physical plan, the output of
//! EXPLAIN, or a plan kept beyond the query. With track_bytes, the taps also count the bytes of the rows. The taps
//! tell thread_tracker which edge each thread last passed a chunk along
void InsertFlowTaps(LogicalOperator &root, FlowPlan &flow_plan, bool track_bytes,
                    shared_ptr<FlowThreadTracker> thread_tracker);

} // namespace duckdb
