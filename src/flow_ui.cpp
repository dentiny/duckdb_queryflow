#include "flow_ui.hpp"

#include "flow_export.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/chrono.hpp"
#include "duckdb/common/condition_variable.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/serializer/write_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"

#include "httplib.hpp"

namespace duckdb {

namespace {

using duckdb_httplib::DataSink;
using duckdb_httplib::Request;
using duckdb_httplib::Response;

//! Interval at which an event stream pushes what changed
constexpr int64_t EVENT_INTERVAL_MS = 100;
//! Event streams served at once, each holding a worker thread for as long as its page is open
constexpr idx_t MAX_EVENT_STREAMS = 8;
//! Ticks an event stream waits for a query that is no longer observed to reach the history, which happens once the
//! query ended. A query evicted from the history meanwhile ends without a status
constexpr idx_t END_WAIT_TICKS = 50;
//! Worker threads: a few for the short requests, plus one per event stream
constexpr size_t BASE_THREAD_COUNT = 2;
constexpr size_t MAX_THREAD_COUNT = MAX_EVENT_STREAMS + 4;
//! The page loads nothing: everything is inline, and its script only talks to the server
constexpr const char *CONTENT_SECURITY_POLICY =
    "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; connect-src 'self'; "
    "base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

class StringWriteStream : public WriteStream {
public:
	void WriteData(const_data_ptr_t data, idx_t size) override {
		buffer.append(const_char_ptr_cast(data), size);
	}

	string buffer;
};

string ErrorJson(const string &message) {
	JSONWriter w;
	auto obj = w.CreateObject();
	obj.AddString("error", message);
	w.SetRoot(obj);
	return w.ToString(JSONWriteFlags::ALLOW_INVALID_UNICODE);
}

void SetError(Response &res, int status, const string &message) {
	res.status = status;
	res.set_content(ErrorJson(message), "application/json");
}

void AddId(JSONWriter &w, JSONMutableValue &obj, const char *key, idx_t id) {
	obj.Add(key, id == DConstants::INVALID_INDEX ? w.CreateNull() : w.CreateUnsignedInteger(id));
}

//! The fields /api/queries lists for every query
JSONMutableValue QuerySummary(JSONWriter &w, idx_t query_id, connection_t connection_id, const string &query,
                              FlowMode mode, const string &status, double duration_ms, idx_t frame_count,
                              const string &stage, bool include_sql) {
	auto obj = w.CreateObject();
	AddId(w, obj, "query_id", query_id);
	AddId(w, obj, "connection_id", connection_id);
	obj.AddString("query_hash", FlowJsonlWriter::QueryHashString(query));
	if (include_sql) {
		obj.AddString("query", query);
	}
	obj.AddString("mode", FlowModeToString(mode));
	obj.AddString("status", status);
	obj.Add("duration_ms", w.CreateDouble(duration_ms));
	obj.Add("frame_count", w.CreateUnsignedInteger(frame_count));
	obj.AddString("stage", stage);
	return obj;
}

//! The id of the query named by the path, invalid if it is not a query id. Query ids have at most 19 digits, which
//! can neither overflow nor be DConstants::INVALID_INDEX
optional_idx ParseQueryId(const Request &req) {
	auto entry = req.path_params.find("id");
	if (entry == req.path_params.end() || entry->second.empty() || entry->second.size() > 19) {
		return optional_idx();
	}
	idx_t id = 0;
	for (auto c : entry->second) {
		if (c < '0' || c > '9') {
			return optional_idx();
		}
		id = id * 10 + idx_t(c - '0');
	}
	return id;
}

shared_ptr<const FlowQueryRecord> FindRecord(const vector<shared_ptr<const FlowQueryRecord>> &records, idx_t query_id) {
	for (auto it = records.rbegin(); it != records.rend(); ++it) {
		if ((*it)->query_id == query_id) {
			return *it;
		}
	}
	return nullptr;
}

//! What an event stream told its client so far
struct FlowEventStream {
	struct AnnouncedQuery {
		idx_t frame_count = 0;
		idx_t plan_count = 0;
	};

	bool started = false;
	//! Observed queries announced to the client, by query id
	unordered_map<idx_t, AnnouncedQuery> running;
	//! Queries no longer observed whose end was not sent yet, with the ticks waited for them to reach the history
	unordered_map<idx_t, idx_t> ending;
};

void AppendEvent(string &out, const char *event, const string &data) {
	out += "event: ";
	out += event;
	out += "\ndata: ";
	out += data;
	out += "\n\n";
}

//! Writes a line with a FlowJsonlWriter, without its line break
template <class WRITE>
string JsonLine(bool include_sql, WRITE write) {
	StringWriteStream stream;
	FlowJsonlWriter writer(stream, include_sql);
	write(writer);
	if (!stream.buffer.empty() && stream.buffer.back() == '\n') {
		stream.buffer.pop_back();
	}
	return std::move(stream.buffer);
}

} // namespace

class FlowUiServer {
public:
	FlowUiServer(shared_ptr<FlowHistoryStore> history_p, shared_ptr<FlowSampler> sampler_p, bool include_sql_p)
	    : history(std::move(history_p)), sampler(std::move(sampler_p)), include_sql(include_sql_p) {
	}
	~FlowUiServer() {
		Stop();
	}

	//! Binds the port and serves from a listener thread. Throws if the port cannot be bound
	int Listen(int requested_port);
	void Stop();
	int Port() const {
		return port;
	}

private:
	void Route();
	//! Rejects the requests that do not name this server, which DNS rebinding and other sites would send
	bool AcceptRequest(const Request &req, Response &res) const;
	void ServePage(Response &res);
	void ServeQueries(Response &res);
	void ServeQuery(const Request &req, Response &res);
	void CancelQuery(const Request &req, Response &res);
	void ServeEvents(Response &res);
	//! Appends the events of what changed since the previous tick of the stream
	void WriteEvents(FlowEventStream &stream, string &out);
	//! Waits for the next tick of the event streams. Returns false once the server stops
	bool WaitTick();

	shared_ptr<FlowHistoryStore> history;
	shared_ptr<FlowSampler> sampler;
	const bool include_sql;
	duckdb_httplib::Server http;
	unique_ptr<thread> listener;
	int port = 0;
	//! Host and Origin header values naming this server, set before the listener starts
	unordered_set<string> allowed_hosts;
	unordered_set<string> allowed_origins;
	atomic<idx_t> event_stream_count {0};
	mutex stop_lock;
	condition_variable stop_signal;
	bool stopping = false;
};

int FlowUiServer::Listen(int requested_port) {
	Route();
	if (requested_port == 0) {
		port = http.bind_to_any_port(FlowUi::LOOPBACK_ADDRESS);
	} else {
		port = http.bind_to_port(FlowUi::LOOPBACK_ADDRESS, requested_port) ? requested_port : -1;
	}
	if (port <= 0) {
		throw IOException("start_query_flow_ui: cannot listen on %s:%d, the port may be in use",
		                  FlowUi::LOOPBACK_ADDRESS, requested_port);
	}
	for (auto host : {string(FlowUi::LOOPBACK_ADDRESS), string("localhost")}) {
		auto authority = StringUtil::Format("%s:%d", host, port);
		allowed_hosts.insert(authority);
		allowed_origins.insert("http://" + authority);
	}
	listener = make_uniq<thread>([this]() { http.listen_after_bind(); });
	http.wait_until_ready();
	return port;
}

void FlowUiServer::Stop() {
	{
		lock_guard<mutex> guard(stop_lock);
		stopping = true;
	}
	stop_signal.notify_all();
	http.stop();
	if (listener) {
		listener->join();
		listener.reset();
	}
}

void FlowUiServer::Route() {
	// Without SO_REUSEPORT, which httplib sets by default, no other socket can listen on the port meanwhile
	http.set_socket_options([](socket_t sock) {
#ifdef _WIN32
		duckdb_httplib::set_socket_opt(sock, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, 1);
#else
		duckdb_httplib::set_socket_opt(sock, SOL_SOCKET, SO_REUSEADDR, 1);
#endif
	});
	http.new_task_queue = []() -> duckdb_httplib::TaskQueue * {
		return new duckdb_httplib::ThreadPool(BASE_THREAD_COUNT, MAX_THREAD_COUNT);
	};
	http.set_payload_max_length(4096);
	http.set_read_timeout(5, 0);
	http.set_write_timeout(5, 0);
	http.set_keep_alive_timeout(1);
	http.set_default_headers({{"Cache-Control", "no-store"},
	                          {"X-Content-Type-Options", "nosniff"},
	                          {"X-Frame-Options", "DENY"},
	                          {"Referrer-Policy", "no-referrer"}});
	http.set_exception_handler(
	    [](const Request &, Response &res, std::exception_ptr) { SetError(res, 500, "internal error"); });
	http.set_pre_routing_handler([this](const Request &req, Response &res) {
		return AcceptRequest(req, res) ? duckdb_httplib::Server::HandlerResponse::Unhandled
		                               : duckdb_httplib::Server::HandlerResponse::Handled;
	});
	http.Get("/", [this](const Request &, Response &res) { ServePage(res); });
	http.Get("/api/queries", [this](const Request &, Response &res) { ServeQueries(res); });
	http.Get("/api/queries/:id", [this](const Request &req, Response &res) { ServeQuery(req, res); });
	http.Post("/api/queries/:id/cancel", [this](const Request &req, Response &res) { CancelQuery(req, res); });
	http.Get("/api/events", [this](const Request &, Response &res) { ServeEvents(res); });
}

bool FlowUiServer::AcceptRequest(const Request &req, Response &res) const {
	auto host = StringUtil::Lower(req.get_header_value("Host"));
	if (allowed_hosts.find(host) == allowed_hosts.end()) {
		SetError(res, 403, "the Host header does not name this server");
		return false;
	}
	if (req.has_header("Origin")) {
		auto origin = StringUtil::Lower(req.get_header_value("Origin"));
		if (allowed_origins.find(origin) == allowed_origins.end()) {
			SetError(res, 403, "requests from other origins are not allowed");
			return false;
		}
	}
	return true;
}

void FlowUiServer::ServePage(Response &res) {
	StringWriteStream page;
	FlowHtmlExporter::Write(page, history->Snapshot(), include_sql);
	res.set_header("Content-Security-Policy", CONTENT_SECURITY_POLICY);
	res.set_content(std::move(page.buffer), "text/html; charset=utf-8");
}

void FlowUiServer::ServeQueries(Response &res) {
	JSONWriter w;
	auto queries = w.CreateArray();
	auto active = sampler->Active();
	std::sort(active.begin(), active.end(),
	          [](const FlowActiveQuery &a, const FlowActiveQuery &b) { return a.query_id > b.query_id; });
	auto now = TimePoint::Tick();
	for (auto &query : active) {
		auto duration_ms = TimePoint::ElapsedSeconds(query.start_time, now) * 1e3;
		queries.Append(QuerySummary(w, query.query_id, query.connection_id, query.query, query.mode,
		                            FlowQueryStatusToString(FlowQueryStatus::RUNNING), duration_ms, query.frame_count,
		                            query.latest_frame.stage, include_sql));
	}
	auto records = history->Snapshot();
	for (auto it = records.rbegin(); it != records.rend(); ++it) {
		auto &record = **it;
		auto stage = record.frames.empty() ? string() : record.frames.back().stage;
		queries.Append(QuerySummary(w, record.query_id, record.connection_id, record.query, record.mode,
		                            FlowQueryStatusToString(record.status), record.DurationMs(), record.frames.size(),
		                            stage, include_sql));
	}
	w.SetRoot(queries);
	res.set_content(w.ToString(JSONWriteFlags::ALLOW_INVALID_UNICODE), "application/json");
}

void FlowUiServer::ServeQuery(const Request &req, Response &res) {
	auto query_id = ParseQueryId(req);
	if (!query_id.IsValid()) {
		SetError(res, 400, "invalid query id");
		return;
	}
	auto record = FindRecord(history->Snapshot(), query_id.GetIndex());
	if (!record) {
		auto running = sampler->Snapshot(query_id.GetIndex());
		if (running) {
			running->end_time = TimePoint::Tick();
			record = std::move(running);
		}
	}
	if (!record) {
		SetError(res, 404, StringUtil::Format("query %llu is neither running nor in the history", query_id.GetIndex()));
		return;
	}
	StringWriteStream trace;
	FlowJsonlWriter writer(trace, include_sql);
	writer.WriteQuery(*record);
	res.set_content(std::move(trace.buffer), "application/x-ndjson");
}

void FlowUiServer::CancelQuery(const Request &req, Response &res) {
	auto query_id = ParseQueryId(req);
	if (!query_id.IsValid()) {
		SetError(res, 400, "invalid query id");
		return;
	}
	auto id = query_id.GetIndex();
	if (!sampler->Interrupt(id)) {
		if (FindRecord(history->Snapshot(), id)) {
			SetError(res, 409, StringUtil::Format("query %llu already ended", id));
		} else {
			SetError(res, 404, StringUtil::Format("query %llu is not running", id));
		}
		return;
	}
	JSONWriter w;
	auto obj = w.CreateObject();
	obj.Add("query_id", w.CreateUnsignedInteger(id));
	obj.Add("interrupted", w.CreateBoolean(true));
	w.SetRoot(obj);
	res.status = 202;
	res.set_content(w.ToString(), "application/json");
}

void FlowUiServer::ServeEvents(Response &res) {
	if (event_stream_count.fetch_add(1) >= MAX_EVENT_STREAMS) {
		event_stream_count--;
		SetError(res, 503, "too many event streams are open");
		return;
	}
	auto stream = make_shared_ptr<FlowEventStream>();
	res.set_chunked_content_provider(
	    "text/event-stream",
	    [this, stream](size_t, DataSink &sink) {
		    try {
			    if (stream->started && !WaitTick()) {
				    return false;
			    }
			    string events;
			    WriteEvents(*stream, events);
			    // An empty write would end the stream
			    return events.empty() || sink.write(events.data(), events.size());
		    } catch (...) { // NOLINT
			    return false;
		    }
	    },
	    [this](bool) { event_stream_count--; });
}

bool FlowUiServer::WaitTick() {
	unique_lock<mutex> guard(stop_lock);
	return !stop_signal.wait_for(guard, milliseconds(EVENT_INTERVAL_MS), [this]() { return stopping; });
}

void FlowUiServer::WriteEvents(FlowEventStream &stream, string &out) {
	if (!stream.started) {
		// EventSource reconnects after this many milliseconds once the stream breaks, and is announced every running
		// query again by the new stream
		out += "retry: 1000\n\n";
		stream.started = true;
	}
	unordered_set<idx_t> observed;
	for (auto &query : sampler->Active()) {
		if (query.query_id == DConstants::INVALID_INDEX) {
			continue;
		}
		observed.insert(query.query_id);
		auto entry = stream.running.find(query.query_id);
		// A query is announced again once a statement of it is optimized, with the plan of that statement
		if (entry == stream.running.end() || entry->second.plan_count != query.plan_count) {
			auto record = sampler->Snapshot(query.query_id);
			if (!record) {
				continue;
			}
			record->end_time = TimePoint::Tick();
			AppendEvent(out, "query", JsonLine(include_sql, [&](FlowJsonlWriter &w) { w.WriteHeader(*record); }));
			stream.running[query.query_id].plan_count = record->plans.size();
		}
		auto &announced = stream.running[query.query_id];
		if (announced.frame_count != query.frame_count) {
			AppendEvent(out, "frame", JsonLine(include_sql, [&](FlowJsonlWriter &w) {
				            w.WriteFrame(query.query_id, query.frame_count - 1, query.latest_frame);
			            }));
			announced.frame_count = query.frame_count;
		}
	}
	for (auto it = stream.running.begin(); it != stream.running.end();) {
		if (observed.find(it->first) == observed.end()) {
			stream.ending.emplace(it->first, 0);
			it = stream.running.erase(it);
		} else {
			++it;
		}
	}
	if (stream.ending.empty()) {
		return;
	}
	auto records = history->Snapshot();
	for (auto it = stream.ending.begin(); it != stream.ending.end();) {
		auto record = FindRecord(records, it->first);
		if (!record && ++it->second < END_WAIT_TICKS) {
			++it;
			continue;
		}
		JSONWriter w;
		auto obj = w.CreateObject();
		obj.Add("query_id", w.CreateUnsignedInteger(it->first));
		if (record) {
			obj.AddString("status", FlowQueryStatusToString(record->status));
			if (include_sql) {
				obj.Add("error", record->error.empty() ? w.CreateNull() : w.CreateString(record->error));
			}
			obj.Add("duration_ms", w.CreateDouble(record->DurationMs()));
			obj.Add("frame_count", w.CreateUnsignedInteger(record->frames.size()));
		} else {
			obj.Add("status", w.CreateNull());
		}
		w.SetRoot(obj);
		AppendEvent(out, "end", w.ToString(JSONWriteFlags::ALLOW_INVALID_UNICODE));
		it = stream.ending.erase(it);
	}
}

FlowUi::FlowUi(shared_ptr<FlowHistoryStore> history_p, shared_ptr<FlowSampler> sampler_p)
    : history(std::move(history_p)), sampler(std::move(sampler_p)) {
}

FlowUi::~FlowUi() {
	Stop();
}

int FlowUi::Start(int port, bool include_sql) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	if (server) {
		throw InvalidInputException("start_query_flow_ui: the UI is already running at %s, call stop_query_flow_ui() "
		                            "first",
		                            Url(server->Port()));
	}
	auto new_server = make_uniq<FlowUiServer>(history, sampler, include_sql);
	auto bound_port = new_server->Listen(port);
	server = std::move(new_server);
	return bound_port;
}

bool FlowUi::Stop() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	if (!server) {
		return false;
	}
	server->Stop();
	server.reset();
	return true;
}

string FlowUi::Url(int port) {
	return StringUtil::Format("http://%s:%d/", LOOPBACK_ADDRESS, port);
}

} // namespace duckdb
