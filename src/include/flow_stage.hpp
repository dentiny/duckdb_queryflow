#pragma once

#include "flow_plan.hpp"
#include "flow_snapshot.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {

//! Labels what a statement is doing when a frame is taken. In tap mode, each running thread is placed in the pipeline
//! of the edge it is attributed to (see FlowThreadFrame::active_edge_id), found by walking the logical plan from that
//! edge down to the operator the pipeline sources from and up to the operator it sinks into. The thread then gets the
//! label of the pipeline, the same for all of its edges, "<operator> #<node id> [<phase>]", where the phase is one of:
//! - Build: the pipeline builds a join, e.g. the hash table of a hash join
//! - Probe: the pipeline probes a join, the one closest to its source if it probes several
//! - Ingest: the pipeline sinks into a blocking operator, such as an aggregate, an ORDER BY or a window
//! - Emit: the pipeline reads the result of a blocking operator into the query result
//! - Scan: the pipeline scans a table or file into the query result
//! The stage of the frame is the label of most threads. Without threads attributed to an edge, it is Planning until
//! the statement is optimized, then Executing while some thread runs a task of the query and Idle otherwise. Reads
//! and spills since the previous frame of the statement are appended, e.g. "Aggregate #1 [Ingest], I/O Read 12.5 MB/s"
struct FlowStage {
	static constexpr const char *PLANNING = "Planning";
	static constexpr const char *EXECUTING = "Executing";
	static constexpr const char *IDLE = "Idle";
	//! Stage of the final frame, taken once the query ended
	static constexpr const char *FINISHED = "Finished";

	//! plan is the plan of the statement the frame was taken in, null if not optimized yet, and previous the frame
	//! taken before it in the same statement, if any
	static string Classify(optional_ptr<const FlowPlan> plan, const FlowFrame &frame,
	                       optional_ptr<const FlowFrame> previous);
};

} // namespace duckdb
