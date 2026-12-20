#include "flow_plan.hpp"

#include "flow_history.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"

namespace duckdb {

string FlowJoinSideToString(FlowJoinSide side) {
	switch (side) {
	case FlowJoinSide::NONE:
		return "";
	case FlowJoinSide::PROBE:
		return "probe";
	case FlowJoinSide::BUILD:
		return "build";
	}
	throw InternalException("Unknown FlowJoinSide");
}

string FlowPlanEdgeKindToString(FlowPlanEdgeKind kind) {
	switch (kind) {
	case FlowPlanEdgeKind::CHILD:
		return "child";
	case FlowPlanEdgeKind::CTE_SCAN:
		return "cte_scan";
	case FlowPlanEdgeKind::RECURSIVE_CTE_SCAN:
		return "recursive_cte_scan";
	}
	throw InternalException("Unknown FlowPlanEdgeKind");
}

namespace {

FlowJoinSide JoinSideOf(const LogicalOperator &consumer, idx_t child_index) {
	switch (consumer.type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
		return child_index == 0 ? FlowJoinSide::PROBE : FlowJoinSide::BUILD;
	default:
		// Delim joins are left unlabelled: they are planned into a join plus the duplicate elimination of its left
		// input, which is materialized as well
		return FlowJoinSide::NONE;
	}
}

class FlowPlanExtractor {
public:
	explicit FlowPlanExtractor(FlowPlan &plan_p) : plan(plan_p) {
	}

	//! Adds the operator and its subtree to the plan, returning the node id of the operator
	idx_t Visit(const LogicalOperator &op) {
		auto node_id = plan.nodes.size();
		FlowPlanNode node;
		node.operator_type = op.type;
		node.operator_name = op.GetName();
		if (op.has_estimated_cardinality) {
			node.estimated_cardinality = op.estimated_cardinality;
		}
		node.details = op.ParamsToString();
		plan.nodes.push_back(std::move(node));

		// A CTE is always visited before the operators scanning it, which are in its subtree
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
		    op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
			cte_node_ids[op.Cast<LogicalCTE>().table_index] = node_id;
		} else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			AddCTEScan(op.Cast<LogicalCTERef>(), node_id);
		}

		for (idx_t child_index = 0; child_index < op.children.size(); child_index++) {
			FlowPlanEdge edge;
			edge.producer_node_id = Visit(*op.children[child_index]);
			edge.consumer_node_id = node_id;
			edge.child_index = child_index;
			edge.join_side = JoinSideOf(op, child_index);
			plan.edges.push_back(edge);
		}
		return node_id;
	}

private:
	void AddCTEScan(const LogicalCTERef &scan, idx_t scan_node_id) {
		auto entry = cte_node_ids.find(scan.cte_index);
		if (entry == cte_node_ids.end()) {
			return;
		}
		FlowPlanEdge edge;
		edge.producer_node_id = entry->second;
		edge.consumer_node_id = scan_node_id;
		edge.kind = plan.nodes[entry->second].operator_type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE
		                ? FlowPlanEdgeKind::RECURSIVE_CTE_SCAN
		                : FlowPlanEdgeKind::CTE_SCAN;
		plan.edges.push_back(edge);
	}

	FlowPlan &plan;
	//! Node ids of the CTEs visited so far, by CTE table index
	unordered_map<TableIndex, idx_t> cte_node_ids;
};

} // namespace

unique_ptr<FlowPlan> FlowPlan::Extract(const LogicalOperator &root) {
	auto plan = make_uniq<FlowPlan>();
	FlowPlanExtractor extractor(*plan);
	extractor.Visit(root);
	return plan;
}

void FlowPlan::CaptureEdges(FlowFrame &frame) const {
	frame.edges.reserve(frame.edges.size() + tapped_edge_ids.size());
	for (auto edge_id : tapped_edge_ids) {
		auto &counters = *edges[edge_id].counters;
		FlowEdgeFrame edge;
		edge.edge_id = edge_id;
		edge.rows = counters.rows.load(std::memory_order_relaxed);
		edge.chunks = counters.chunks.load(std::memory_order_relaxed);
		if (counters.track_bytes) {
			edge.bytes = counters.bytes.load(std::memory_order_relaxed);
		}
		frame.edges.push_back(edge);
	}
}

} // namespace duckdb
