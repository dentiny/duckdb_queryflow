#pragma once

#include "flow_history.hpp"
#include "flow_sampler.hpp"

namespace duckdb {

class ExtensionLoader;

//! Registers all query_flow_* SQL functions:
//! - query_flow_status(): reports the effective configuration of the extension
//! - query_flow_history(), query_flow_frames(), query_flow_plan(), query_flow_plan_edges(), query_flow_edge_frames():
//!   read the in-memory history, oldest query first, each optionally restricted to one query_id
//! - query_flow_active(): reports observed queries running on any connection, including the caller, with latest metrics
//!   and rates since the frame before
//! - query_flow_sparkline(): draws a list of numbers as Braille bars
//! - query_flow_progress_lines(): replays the progress line of every frame of the queries in the history
//! - query_flow_export_jsonl(), query_flow_export_html(): write queries from the history to a file, see FlowJsonlWriter
//!   and FlowHtmlExporter
//! - start_query_flow_ui(), stop_query_flow_ui(): start and stop the live dashboard of the database, see FlowUi
void RegisterFlowFunctions(ExtensionLoader &loader, shared_ptr<FlowHistoryStore> history,
                           shared_ptr<FlowSampler> sampler);

} // namespace duckdb
