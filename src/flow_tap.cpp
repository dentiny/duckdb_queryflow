#include "flow_tap.hpp"

#include "flow_profiler_renderer.hpp"
#include "flow_thread_tracker.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

namespace {

uint64_t RangeBytes(const RecursiveUnifiedVectorFormat &format, idx_t offset, idx_t count);

uint64_t ValueBytes(const RecursiveUnifiedVectorFormat &format, idx_t row) {
	auto &unified = format.unified;
	auto index = unified.sel->get_index(row);
	if (!unified.validity.RowIsValid(index)) {
		return 0;
	}
	switch (unified.physical_type) {
	case PhysicalType::VARCHAR:
		return UnifiedVectorFormat::GetData<string_t>(unified)[index].GetSize();
	case PhysicalType::LIST: {
		auto &entry = UnifiedVectorFormat::GetData<list_entry_t>(unified)[index];
		return RangeBytes(format.children[0], entry.offset, entry.length);
	}
	case PhysicalType::ARRAY: {
		// The child of an array holds the elements of every array back to back, after resolving any dictionary
		auto array_size = ArrayType::GetSize(format.logical_type);
		return RangeBytes(format.children[0], index * array_size, array_size);
	}
	case PhysicalType::STRUCT: {
		// A struct is never a dictionary, so its fields are at the same index as the struct itself
		uint64_t bytes = 0;
		for (auto &child : format.children) {
			bytes += ValueBytes(child, index);
		}
		return bytes;
	}
	default:
		return TypeIsConstantSize(unified.physical_type) ? GetTypeIdSize(unified.physical_type) : 0;
	}
}

uint64_t RangeBytes(const RecursiveUnifiedVectorFormat &format, idx_t offset, idx_t count) {
	auto physical_type = format.unified.physical_type;
	if (TypeIsConstantSize(physical_type) && format.unified.validity.CannotHaveNull()) {
		return count * GetTypeIdSize(physical_type);
	}
	uint64_t bytes = 0;
	for (idx_t row = offset; row < offset + count; row++) {
		bytes += ValueBytes(format, row);
	}
	return bytes;
}

//! Bytes of the non-NULL values of the chunk: the width of each fixed-size value, the length of each string or blob,
//! and for lists, arrays and structs the bytes of their elements or fields. This is the size of the data rather than
//! of the memory holding it, which is ambiguous once vectors share buffers, dictionaries and string heaps. It takes a
//! pass over every value
uint64_t ChunkBytes(const DataChunk &chunk) {
	uint64_t bytes = 0;
	for (idx_t col = 0; col < chunk.ColumnCount(); col++) {
		RecursiveUnifiedVectorFormat format;
		Vector::RecursiveToUnifiedFormat(chunk.data[col], format);
		bytes += RangeBytes(format, 0, chunk.size());
	}
	return bytes;
}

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
			pending_bytes += ChunkBytes(chunk);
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

//! Producers whose output is never tapped: joins recognize a CTE scan as their direct input, and extension operators
//! are planned by other extensions or are a tap already
bool LeavesOutputUntapped(LogicalOperatorType type) {
	return type == LogicalOperatorType::LOGICAL_CTE_REF || type == LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR;
}

//! A LIMIT is planned differently over a scan, and over an aggregate it can be pushed into
bool IsGetOrAggregate(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_GET ||
	       op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
	       op.type == LogicalOperatorType::LOGICAL_DISTINCT;
}

//! Aggregates, windows and AsOf joins are planned differently over a scan partitioned by their keys, which is only
//! possible when the scan reports its partitions
bool IsPartitionedGet(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_GET && op.Cast<LogicalGet>().function.get_partition_info != nullptr;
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

void InsertFlowTaps(LogicalOperator &root, FlowPlan &flow_plan, bool track_bytes,
                    shared_ptr<FlowThreadTracker> thread_tracker) {
	FlowTapInserter inserter(flow_plan, track_bytes, std::move(thread_tracker));
	inserter.Visit(root, true);
	// An edge is tapped after the edges of the subtree of its producer, so the reverse order lists it before them
	std::reverse(flow_plan.tapped_edge_ids.begin(), flow_plan.tapped_edge_ids.end());
}

} // namespace duckdb
