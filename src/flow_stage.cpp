#include "flow_stage.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"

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
		// The display name tells scans apart, e.g. SEQ_SCAN or READ_PARQUET
		return node.operator_name;
	}
}

//! Operators that consume all of their input before producing any output, so a pipeline ends in them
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

//! Side of the join consuming the edge, NONE if its consumer is not a join
FlowJoinSide JoinSideOf(const FlowPlan &plan, const FlowPlanEdge &edge) {
	if (edge.join_side != FlowJoinSide::NONE) {
		return edge.join_side;
	}
	// EXCEPT and INTERSECT are planned into a join that builds their right input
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

	//! Label of a thread attributed to the edge. Every edge of a pipeline gets the same label, whichever tap of the
	//! pipeline the thread passed last
	string Label(idx_t edge_id) const {
		// Down from the edge to the source of its pipeline, then up to the operator the pipeline sinks into. A probed
		// join names the pipeline unless it sinks into a join build, the one closest to the source if there are several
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
		// The pipeline produces the query result, so it is labelled by what it reads from
		if (probed_join.IsValid()) {
			return FormatLabel(probed_join.GetIndex(), FlowStagePhase::PROBE);
		}
		return FormatLabel(source.node_id, source.phase);
	}

private:
	struct PipelineSource {
		idx_t node_id;
		//! SCAN for an operator without inputs, EMIT for one emitting what it gathered from a previous pipeline
		FlowStagePhase phase;
		//! Join the pipeline probes that is closest to the source, invalid if it probes none
		optional_idx probed_join;
	};

	//! Down from the node to the operator its pipeline reads from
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
			// E.g. a UNION, whose inputs each run in a pipeline of their own
			if (!next.IsValid()) {
				return {node_id, FlowStagePhase::EMIT, probed_join};
			}
			node_id = next.GetIndex();
		}
	}

	//! Whether the consumer of the edge ends the pipeline of the edge, which is not a join input
	bool SinksInput(const FlowPlanEdge &edge) const {
		auto consumer_type = plan.nodes[edge.consumer_node_id].operator_type;
		if (consumer_type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			// The CTE materializes its first input, and passes the result of its second input on
			return edge.child_index.IsValid() && edge.child_index.GetIndex() == 0;
		}
		return IsBlocking(consumer_type);
	}

	string FormatLabel(idx_t node_id, FlowStagePhase phase) const {
		return StringUtil::Format("%s #%llu [%s]", OperatorName(plan.nodes[node_id]), node_id, PhaseName(phase));
	}

	const FlowPlan &plan;
	//! Child edges of every node, by node id
	vector<vector<idx_t>> child_edge_ids;
	//! Edge from every node into its parent, by node id, invalid for the root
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
		// Labels in the order their first thread appears, so that ties go to the thread that joined the query first
		vector<pair<string, idx_t>> label_counts;
		for (auto &thread : frame.threads) {
			if (!thread.running || !thread.active_edge_id.IsValid() ||
			    thread.active_edge_id.GetIndex() >= plan->edges.size()) {
				continue;
			}
			auto label = classifier.Label(thread.active_edge_id.GetIndex());
			bool found = false;
			for (auto &entry : label_counts) {
				if (entry.first == label) {
					entry.second++;
					found = true;
					break;
				}
			}
			if (!found) {
				label_counts.emplace_back(std::move(label), 1);
			}
		}
		if (!label_counts.empty()) {
			idx_t best = 0;
			for (idx_t i = 1; i < label_counts.size(); i++) {
				if (label_counts[i].second > label_counts[best].second) {
					best = i;
				}
			}
			stage = label_counts[best].first;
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
