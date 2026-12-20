#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/enums/logical_operator_type.hpp"
#include "duckdb/common/insertion_order_preserving_map.hpp"
#include "duckdb/common/optional_idx.hpp"

namespace duckdb {

struct FlowFrame;
class LogicalOperator;

//! Cumulative counters of the rows flowing along one plan edge. Every thread executing the tap on the edge adds to
//! them and the sampler reads them, both with relaxed ordering: each counter is independent, and a reader only needs
//! to eventually see the additions
struct FlowEdgeCounters {
	explicit FlowEdgeCounters(bool track_bytes_p) : track_bytes(track_bytes_p) {
	}

	//! Whether the tap also counts bytes (query_flow_track_bytes)
	const bool track_bytes;
	atomic<uint64_t> rows {0};
	atomic<uint64_t> chunks {0};
	//! Stays 0 unless track_bytes
	atomic<uint64_t> bytes {0};
};

//! Role of a join input. DuckDB's physical joins materialize their right input (build) and stream their left input
//! through it (probe); range joins may materialize both
enum class FlowJoinSide : uint8_t { NONE, PROBE, BUILD };

string FlowJoinSideToString(FlowJoinSide side);

//! How rows flow along a plan edge
enum class FlowPlanEdgeKind : uint8_t {
	//! From an operator into its parent
	CHILD,
	//! From a materialized CTE into an operator scanning it
	CTE_SCAN,
	//! From a recursive CTE into an operator scanning its working table, inside the recursion itself, so the edge
	//! closes a cycle
	RECURSIVE_CTE_SCAN
};

string FlowPlanEdgeKindToString(FlowPlanEdgeKind kind);

struct FlowPlanNode {
	LogicalOperatorType operator_type = LogicalOperatorType::LOGICAL_INVALID;
	//! Display name, more specific than the type for some operators, e.g. SEQ_SCAN or READ_PARQUET for a GET
	string operator_name;
	//! Rows the optimizer estimated the operator to produce, invalid if it made no estimate
	optional_idx estimated_cardinality;
	//! Operator details as shown by EXPLAIN, e.g. the scanned table or the join conditions
	InsertionOrderPreservingMap<string> details;
};

struct FlowPlanEdge {
	//! Node producing the rows
	idx_t producer_node_id = 0;
	//! Node consuming them
	idx_t consumer_node_id = 0;
	//! Position of the producer among the children of the consumer, invalid for CTE scans
	optional_idx child_index;
	FlowPlanEdgeKind kind = FlowPlanEdgeKind::CHILD;
	FlowJoinSide join_side = FlowJoinSide::NONE;
	//! Shared with the tap placed on the edge, which keeps adding to them while the statement runs. Null if the edge
	//! is not tapped
	shared_ptr<FlowEdgeCounters> counters;
};

//! Topology of the optimized logical plan of one statement. Node ids are positions in nodes, numbered in preorder so
//! the root is 0, and edge ids are positions in edges
struct FlowPlan {
	//! 0-based statement of the query the plan belongs to
	idx_t statement_index = 0;
	vector<FlowPlanNode> nodes;
	vector<FlowPlanEdge> edges;
	//! Edges that have counters, downstream first: every edge comes before the edges feeding its producer
	vector<idx_t> tapped_edge_ids;

	//! Extracts the topology of the plan without modifying it
	static unique_ptr<FlowPlan> Extract(const LogicalOperator &root);

	//! Appends the counters of the tapped edges to the frame. Taps publish the rows an operator consumed before those
	//! it produced, and reading downstream first keeps that order in the frame, so that e.g. a projection never
	//! appears to produce more rows than it consumed
	void CaptureEdges(FlowFrame &frame) const;
};

} // namespace duckdb
