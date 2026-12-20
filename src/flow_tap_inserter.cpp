#include "flow_tap_inserter.hpp"

#include "flow_profiler_renderer.hpp"
#include "flow_tap_operator.hpp"

#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include <algorithm>

namespace duckdb {

namespace {

//! Operators below which no edge is tapped
bool LeavesSubtreeUntapped(const LogicalOperator &op) {
	switch (op.type) {
	// EXPLAIN renders the plan below it, which must not show the taps, unless it renders the flow of the run instead
	case LogicalOperatorType::LOGICAL_EXPLAIN: {
		auto &explain = op.Cast<LogicalExplain>();
		return explain.explain_type != ExplainType::EXPLAIN_ANALYZE ||
		       StringUtil::Lower(explain.format.format) != FlowProfilerRenderer::FORMAT_NAME;
	}
	// The plan below a PREPARE is kept and executed by later queries, which the counters do not belong to
	case LogicalOperatorType::LOGICAL_PREPARE:
	// DuckDB only reuses the pipelines of a recursion across iterations when it knows all their operators to be
	// repeatable, which it never assumes of an extension operator
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
		return true;
	default:
		return false;
	}
}

//! Consumers whose inputs are never tapped
bool LeavesInputsUntapped(LogicalOperatorType type) {
	switch (type) {
	// EXPLAIN ANALYZE discards the rows of the query it runs
	case LogicalOperatorType::LOGICAL_EXPLAIN:
	// Planned by looking at the operators of their inputs
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
	// Planned by the catalog of the target table, which may look at the operators of its input
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_UPDATE:
	case LogicalOperatorType::LOGICAL_DELETE:
	case LogicalOperatorType::LOGICAL_MERGE_INTO:
	case LogicalOperatorType::LOGICAL_CREATE_TABLE:
	// Planned by other extensions, or a tap already
	case LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR:
		return true;
	default:
		return false;
	}
}

//! Producers whose output is never tapped
bool LeavesOutputUntapped(LogicalOperatorType type) {
	switch (type) {
	// Joins recognize a CTE scan as their direct input
	case LogicalOperatorType::LOGICAL_CTE_REF:
	// Planned by other extensions, or a tap already
	case LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR:
		return true;
	default:
		return false;
	}
}

bool IsGet(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_GET;
}

//! A LIMIT is planned differently over a scan, and over an aggregate it can be pushed into
bool IsGetOrAggregate(const LogicalOperator &op) {
	return IsGet(op) || op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
	       op.type == LogicalOperatorType::LOGICAL_DISTINCT;
}

//! Aggregates, windows and AsOf joins are planned differently over a scan partitioned by their keys, which is only
//! possible when the scan reports its partitions
bool IsPartitionedGet(const LogicalOperator &op) {
	return IsGet(op) && op.Cast<LogicalGet>().function.get_partition_info != nullptr;
}

class FlowTapInserter {
public:
	FlowTapInserter(FlowPlan &flow_plan_p, bool track_bytes_p, shared_ptr<FlowThreadTracker> thread_tracker_p)
	    : flow_plan(flow_plan_p), track_bytes(track_bytes_p), thread_tracker(std::move(thread_tracker_p)) {
		child_edge_ids.resize(flow_plan.nodes.size());
		for (idx_t edge_id = 0; edge_id < flow_plan.edges.size(); edge_id++) {
			auto &edge = flow_plan.edges[edge_id];
			if (edge.kind == FlowPlanEdgeKind::CHILD) {
				child_edge_ids[edge.producer_node_id] = edge_id;
			}
		}
	}

	//! Taps the edges of the subtree of the operator, returning the node id of the operator. Node ids are assigned in
	//! preorder like FlowPlan::Extract does, so they match the nodes of flow_plan
	idx_t Visit(LogicalOperator &op, bool tappable_subtree) {
		auto node_id = next_node_id++;
		D_ASSERT(node_id < flow_plan.nodes.size() && flow_plan.nodes[node_id].operator_type == op.type);
		tappable_subtree = tappable_subtree && !LeavesSubtreeUntapped(op);
		if (tappable_subtree) {
			MarkInspectedInputs(op);
		}
		for (auto &child : op.children) {
			// The child is visited before it is tapped, so the tap gets no node id
			auto child_node_id = Visit(*child, tappable_subtree);
			if (tappable_subtree && CanTap(op, *child)) {
				Tap(child, child_node_id);
			}
		}
		return node_id;
	}

private:
	//! Leaves untapped the operators below the consumer that its physical planning looks through
	void MarkInspectedInputs(const LogicalOperator &op) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_LIMIT:
			MarkInspectedChain(*op.children[0], false, IsGetOrAggregate);
			break;
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		case LogicalOperatorType::LOGICAL_WINDOW:
		case LogicalOperatorType::LOGICAL_ASOF_JOIN:
			for (auto &child : op.children) {
				MarkInspectedChain(*child, true, IsPartitionedGet);
			}
			break;
		default:
			break;
		}
	}

	//! Planning looks through a chain of projections, and of filters too if through_filters is set, starting at the
	//! input of a consumer. If the operator ending the chain is one it looks for, the outputs of the whole chain,
	//! including that operator, are left untapped
	void MarkInspectedChain(const LogicalOperator &input, bool through_filters,
	                        bool (*is_inspected_end)(const LogicalOperator &)) {
		vector<reference<const LogicalOperator>> chain;
		reference<const LogicalOperator> current = input;
		while (true) {
			chain.push_back(current);
			auto type = current.get().type;
			bool passes_through = type == LogicalOperatorType::LOGICAL_PROJECTION ||
			                      (through_filters && type == LogicalOperatorType::LOGICAL_FILTER);
			if (!passes_through || current.get().children.size() != 1) {
				break;
			}
			current = *current.get().children[0];
		}
		if (!is_inspected_end(current.get())) {
			return;
		}
		for (auto &op : chain) {
			untapped_producers.insert(op);
		}
	}

	bool CanTap(const LogicalOperator &consumer, const LogicalOperator &producer) const {
		return !LeavesInputsUntapped(consumer.type) && !LeavesOutputUntapped(producer.type) &&
		       untapped_producers.find(producer) == untapped_producers.end();
	}

	void Tap(unique_ptr<LogicalOperator> &child, idx_t child_node_id) {
		auto edge_id = child_edge_ids[child_node_id];
		D_ASSERT(edge_id.IsValid());
		auto counters = make_shared_ptr<FlowEdgeCounters>(track_bytes);
		// Reserved first, so that once the tap is placed its edge is listed without failing
		flow_plan.tapped_edge_ids.reserve(flow_plan.tapped_edge_ids.size() + 1);
		LogicalFlowTap::Insert(child, edge_id.GetIndex(), counters, thread_tracker);
		flow_plan.edges[edge_id.GetIndex()].counters = std::move(counters);
		flow_plan.tapped_edge_ids.push_back(edge_id.GetIndex());
	}

	FlowPlan &flow_plan;
	bool track_bytes;
	shared_ptr<FlowThreadTracker> thread_tracker;
	idx_t next_node_id = 0;
	//! Edge from each node into its parent, by node id, invalid for the root
	vector<optional_idx> child_edge_ids;
	//! Operators whose output into their parent must stay untapped
	reference_set_t<const LogicalOperator> untapped_producers;
};

} // namespace

void InsertFlowTaps(LogicalOperator &root, FlowPlan &flow_plan, bool track_bytes,
                    shared_ptr<FlowThreadTracker> thread_tracker) {
	FlowTapInserter inserter(flow_plan, track_bytes, std::move(thread_tracker));
	inserter.Visit(root, true);
	// An edge is tapped after the edges of the subtree of its producer, so the reverse order lists it before them
	std::reverse(flow_plan.tapped_edge_ids.begin(), flow_plan.tapped_edge_ids.end());
}

} // namespace duckdb
