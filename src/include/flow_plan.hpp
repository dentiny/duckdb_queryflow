#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/enums/logical_operator_type.hpp"
#include "duckdb/common/insertion_order_preserving_map.hpp"
#include "duckdb/common/optional_idx.hpp"

namespace duckdb {

struct FlowFrame;
class LogicalOperator;

//! Cumulative counters of rows, chunks, and optionally bytes flowing along one tapped plan edge
struct FlowEdgeCounters {
	explicit FlowEdgeCounters(bool track_bytes_p) : track_bytes(track_bytes_p) {
	}

	const bool track_bytes;
	atomic<uint64_t> rows {0};
	atomic<uint64_t> chunks {0};
	atomic<uint64_t> bytes {0};
};

enum class FlowJoinSide : uint8_t { NONE, PROBE, BUILD };

string FlowJoinSideToString(FlowJoinSide side);

enum class FlowPlanEdgeKind : uint8_t { CHILD, CTE_SCAN, RECURSIVE_CTE_SCAN };

string FlowPlanEdgeKindToString(FlowPlanEdgeKind kind);

struct FlowPlanNode {
	LogicalOperatorType operator_type = LogicalOperatorType::LOGICAL_INVALID;
	string operator_name;
	optional_idx estimated_cardinality;
	InsertionOrderPreservingMap<string> details;
};

struct FlowPlanEdge {
	idx_t producer_node_id = 0;
	idx_t consumer_node_id = 0;
	optional_idx child_index;
	FlowPlanEdgeKind kind = FlowPlanEdgeKind::CHILD;
	FlowJoinSide join_side = FlowJoinSide::NONE;
	shared_ptr<FlowEdgeCounters> counters;
};

//! Topology of the optimized logical plan of one statement (node ids numbered in preorder, root is 0)
struct FlowPlan {
	idx_t statement_index = 0;
	vector<FlowPlanNode> nodes;
	vector<FlowPlanEdge> edges;
	//! Tapped edge ids ordered downstream-first
	vector<idx_t> tapped_edge_ids;

	static unique_ptr<FlowPlan> Extract(const LogicalOperator &root);
	void CaptureEdges(FlowFrame &frame) const;
};

} // namespace duckdb
