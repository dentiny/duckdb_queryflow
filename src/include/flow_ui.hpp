#pragma once

#include "flow_history.hpp"
#include "flow_sampler.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/thread_annotation.hpp"

namespace duckdb {

class FlowUiServer;

//! The live dashboard of a database, served over HTTP on the loopback interface from start_query_flow_ui() until
//! stop_query_flow_ui() or until the database closes. At most one server runs per database. It serves:
//! - GET /: the replay page of the queries in the history
//! - GET /api/queries: the observed queries still running, then the queries of the history, newest first
//! - GET /api/queries/:id: the duckdb-flow-v0 lines of one query, as sampled so far if it is still running
//! - POST /api/queries/:id/cancel: interrupts a running query
//! - GET /api/events: a server-sent event stream announcing every observed query, its frames as they are sampled,
//!   and its end
//! Requests must name the server in their Host header, and in their Origin header if they have one, so that no other
//! site can reach it through a browser
class FlowUi {
public:
	static constexpr int64_t DEFAULT_PORT = 4214;
	static constexpr const char *LOOPBACK_ADDRESS = "127.0.0.1";

	FlowUi(shared_ptr<FlowHistoryStore> history, shared_ptr<FlowSampler> sampler);
	~FlowUi();

	//! Starts serving on the loopback interface, on any free port if port is 0, and returns the port. Unless
	//! include_sql is set, the server leaves out what may quote the SQL or the data, as FlowJsonlWriter does. Throws if
	//! a server is already running or the port cannot be bound
	int Start(int port, bool include_sql) DUCKDB_EXCLUDES(lock);
	//! Stops the server once the requests in flight are answered, closing the event streams. Returns false if no
	//! server is running
	bool Stop() DUCKDB_EXCLUDES(lock);

	static string Url(int port);

private:
	shared_ptr<FlowHistoryStore> history;
	shared_ptr<FlowSampler> sampler;
	annotated_mutex lock;
	unique_ptr<FlowUiServer> server DUCKDB_GUARDED_BY(lock);
};

} // namespace duckdb
