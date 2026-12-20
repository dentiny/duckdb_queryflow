#include "flow_stage.hpp"

#include "duckdb/common/insertion_order_preserving_map.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

namespace {

enum class FlowStagePhase : uint8_t { BUILD, PROBE, INGEST, EMIT, SCAN };

const char *PhaseName(FlowStagePhase phase) {
	switch (phase) {
	case FlowStagePhase::BUILD:
		return "Build";
	case FlowStagePhase::PROBE:
		return "Probe";
	case FlowStagePhase::INGEST:
		return "Ingest";
	case FlowStagePhase::EMIT:
		return "Emit";
	case FlowStagePhase::SCAN:
		return "Scan";
	}
	return "";
}

string OperatorName(const FlowPlanNode &node) {
	switch (node.operator_type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
		return "Join";
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
		return "AsOf Join";
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		return "Cross Product";
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
		return "Positional Join";
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
		return "Delim Join";
	case LogicalOperatorType::LOGICAL_EXCEPT:
		return "Except";
	case LogicalOperatorType::LOGICAL_INTERSECT:
		return "Intersect";
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return "Aggregate";
	case LogicalOperatorType::LOGICAL_DISTINCT:
		return "Distinct";
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		return "Order By";
	case LogicalOperatorType::LOGICAL_TOP_N:
		return "Top N";
	case LogicalOperatorType::LOGICAL_WINDOW:
		return "Window";
	case LogicalOperatorType::LOGICAL_SAMPLE:
		return "Sample";
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		return "CTE";
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
		return "Recursive CTE";
	case LogicalOperatorType::LOGICAL_INSERT:
		return "Insert";
	case LogicalOperatorType::LOGICAL_CREATE_TABLE:
		return "Create Table";
	case LogicalOperatorType::LOGICAL_UPDATE:
		return "Update";
	case LogicalOperatorType::LOGICAL_DELETE:
		return "Delete";
	case LogicalOperatorType::LOGICAL_MERGE_INTO:
		return "Merge";
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
		return "Copy";
	default:
		return node.operator_name;
	}
}

bool IsBlocking(LogicalOperatorType type) {
	switch (type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_SAMPLE:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_CREATE_TABLE:
	case LogicalOperatorType::LOGICAL_UPDATE:
	case LogicalOperatorType::LOGICAL_DELETE:
	case LogicalOperatorType::LOGICAL_MERGE_INTO:
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
		return true;
	default:
		return false;
	}
}

FlowJoinSide JoinSideOf(const FlowPlan &plan, const FlowPlanEdge &edge) {
	if (edge.join_side != FlowJoinSide::NONE) {
		return edge.join_side;
	}
	auto consumer_type = plan.nodes[edge.consumer_node_id].operator_type;
	if ((consumer_type == LogicalOperatorType::LOGICAL_EXCEPT ||
	     consumer_type == LogicalOperatorType::LOGICAL_INTERSECT) &&
	    edge.child_index.IsValid()) {
		return edge.child_index.GetIndex() == 0 ? FlowJoinSide::PROBE : FlowJoinSide::BUILD;
	}
	return FlowJoinSide::NONE;
}

class FlowStageClassifier {
public:
	explicit FlowStageClassifier(const FlowPlan &plan_p) : plan(plan_p) {
		child_edge_ids.resize(plan.nodes.size());
		parent_edge_ids.resize(plan.nodes.size());
		for (idx_t edge_id = 0; edge_id < plan.edges.size(); edge_id++) {
			auto &edge = plan.edges[edge_id];
			if (edge.kind != FlowPlanEdgeKind::CHILD) {
				continue;
			}
			child_edge_ids[edge.consumer_node_id].push_back(edge_id);
			parent_edge_ids[edge.producer_node_id] = edge_id;
		}
	}

	string Label(idx_t edge_id) const {
		auto source = FindSource(plan.edges[edge_id].producer_node_id);
		auto probed_join = source.probed_join;
		idx_t current_edge_id = edge_id;
		while (true) {
			auto &edge = plan.edges[current_edge_id];
			auto consumer = edge.consumer_node_id;
			auto side = JoinSideOf(plan, edge);
			if (side == FlowJoinSide::BUILD) {
				return FormatLabel(consumer, FlowStagePhase::BUILD);
			}
			if (side == FlowJoinSide::PROBE && !probed_join.IsValid()) {
				probed_join = consumer;
			}
			if (side == FlowJoinSide::NONE && SinksInput(edge)) {
				return probed_join.IsValid() ? FormatLabel(probed_join.GetIndex(), FlowStagePhase::PROBE)
				                             : FormatLabel(consumer, FlowStagePhase::INGEST);
			}
			if (!parent_edge_ids[consumer].IsValid()) {
				break;
			}
			current_edge_id = parent_edge_ids[consumer].GetIndex();
		}
		if (probed_join.IsValid()) {
			return FormatLabel(probed_join.GetIndex(), FlowStagePhase::PROBE);
		}
		return FormatLabel(source.node_id, source.phase);
	}

private:
	struct PipelineSource {
		idx_t node_id;
		FlowStagePhase phase;
		optional_idx probed_join;
	};

	PipelineSource FindSource(idx_t node_id) const {
		optional_idx probed_join;
		while (true) {
			auto &node = plan.nodes[node_id];
			auto &children = child_edge_ids[node_id];
			if (children.empty()) {
				return {node_id, FlowStagePhase::SCAN, probed_join};
			}
			if (IsBlocking(node.operator_type)) {
				return {node_id, FlowStagePhase::EMIT, probed_join};
			}
			optional_idx next;
			for (auto child_edge_id : children) {
				auto &child_edge = plan.edges[child_edge_id];
				auto side = JoinSideOf(plan, child_edge);
				if (side == FlowJoinSide::PROBE) {
					probed_join = node_id;
				}
				bool passes_result = node.operator_type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE
				                         ? child_edge.child_index.IsValid() && child_edge.child_index.GetIndex() == 1
				                         : side == FlowJoinSide::PROBE;
				if (passes_result || (children.size() == 1 && side == FlowJoinSide::NONE)) {
					next = child_edge.producer_node_id;
				}
			}
			if (!next.IsValid()) {
				return {node_id, FlowStagePhase::EMIT, probed_join};
			}
			node_id = next.GetIndex();
		}
	}

	bool SinksInput(const FlowPlanEdge &edge) const {
		auto consumer_type = plan.nodes[edge.consumer_node_id].operator_type;
		if (consumer_type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			return edge.child_index.IsValid() && edge.child_index.GetIndex() == 0;
		}
		return IsBlocking(consumer_type);
	}

	string FormatLabel(idx_t node_id, FlowStagePhase phase) const {
		return StringUtil::Format("%s #%llu [%s]", OperatorName(plan.nodes[node_id]), node_id, PhaseName(phase));
	}

	const FlowPlan &plan;
	vector<vector<idx_t>> child_edge_ids;
	vector<optional_idx> parent_edge_ids;
};

string FormatRate(const char *name, uint64_t latest, uint64_t previous, double seconds) {
	if (seconds <= 0 || latest <= previous) {
		return string();
	}
	auto megabytes_per_second = static_cast<double>(latest - previous) / 1e6 / seconds;
	return StringUtil::Format(", %s %.1f MB/s", name, megabytes_per_second);
}

} // namespace

string FlowStage::Classify(optional_ptr<const FlowPlan> plan, const FlowFrame &frame,
                           optional_ptr<const FlowFrame> previous) {
	string stage;
	if (!plan) {
		stage = PLANNING;
	} else {
		FlowStageClassifier classifier(*plan);
		InsertionOrderPreservingMap<idx_t> label_counts;
		for (auto &thread : frame.threads) {
			if (!thread.running || !thread.active_edge_id.IsValid() ||
			    thread.active_edge_id.GetIndex() >= plan->edges.size()) {
				continue;
			}
			label_counts[classifier.Label(thread.active_edge_id.GetIndex())]++;
		}
		if (!label_counts.empty()) {
			idx_t best_count = 0;
			for (auto &entry : label_counts) {
				if (entry.second > best_count) {
					best_count = entry.second;
					stage = entry.first;
				}
			}
		} else {
			stage = frame.running_thread_count > 0 ? EXECUTING : IDLE;
		}
	}
	if (previous) {
		auto seconds = (frame.elapsed_ms - previous->elapsed_ms) / 1e3;
		stage += FormatRate("I/O Read", frame.file_read_bytes, previous->file_read_bytes, seconds);
		stage += FormatRate("Spilling", frame.spilled_bytes, previous->spilled_bytes, seconds);
	}
	return stage;
}

} // namespace duckdb
