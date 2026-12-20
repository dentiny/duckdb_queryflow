#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class ClientContext;
struct DBConfig;

enum class FlowMode : uint8_t {
	//! Extension is loaded but does not observe queries
	OFF,
	//! Passive observation: lifecycle hooks and live metrics sampling, the query plan is untouched
	OBSERVE,
	//! OBSERVE plus pass-through tap operators inserted into the optimized plan for per-edge throughput
	TAP
};

string FlowModeToString(FlowMode mode);
FlowMode FlowModeFromString(const string &mode);

struct FlowConfig {
	static constexpr const char *MODE_OPTION = "query_flow_mode";
	static constexpr const char *SAMPLE_MS_OPTION = "query_flow_sample_ms";
	static constexpr const char *MAX_HISTORY_OPTION = "query_flow_max_history";
	static constexpr const char *MAX_MEMORY_OPTION = "query_flow_max_memory";
	static constexpr const char *TRACK_BYTES_OPTION = "query_flow_track_bytes";
	static constexpr const char *PROGRESS_BAR_OPTION = "query_flow_progress_bar";

	static constexpr FlowMode DEFAULT_MODE = FlowMode::OFF;
	//! Interval between two samples of a running query, in milliseconds
	static constexpr int64_t DEFAULT_SAMPLE_MS = 100;
	static constexpr int64_t MIN_SAMPLE_MS = 10;
	//! Number of finished queries retained in the history. The history is kept in memory only, shared by all
	//! connections of the database, and lost when the database is closed; the oldest query is evicted when full
	static constexpr int64_t DEFAULT_MAX_HISTORY = 64;
	static constexpr int64_t MIN_MAX_HISTORY = 1;
	//! Memory the history may take, as estimated from the frames and plans of its queries. Beyond it the oldest queries
	//! are evicted, and a query too large on its own has its frames thinned out, see FlowHistoryStore
	static constexpr const char *DEFAULT_MAX_MEMORY = "64MiB";
	//! Counting bytes takes a pass over every value going through a tap, so only rows and chunks are counted by default
	static constexpr bool DEFAULT_TRACK_BYTES = false;
	//! Observed queries replace the progress bar DuckDB prints, when it prints one, by the progress line, see
	//! FlowProgressDisplay
	static constexpr bool DEFAULT_PROGRESS_BAR = true;

	FlowMode mode = DEFAULT_MODE;
	//! Sampling interval in milliseconds, see DEFAULT_SAMPLE_MS
	int64_t sample_ms = DEFAULT_SAMPLE_MS;
	//! Maximum number of in-memory history entries, see DEFAULT_MAX_HISTORY
	int64_t max_history = DEFAULT_MAX_HISTORY;
	//! Bytes the history may take, see DEFAULT_MAX_MEMORY
	idx_t max_memory;
	//! Whether taps also count the bytes flowing along their edges, see DEFAULT_TRACK_BYTES
	bool track_bytes = DEFAULT_TRACK_BYTES;
	//! Whether observed queries print the progress line, see DEFAULT_PROGRESS_BAR
	bool progress_bar = DEFAULT_PROGRESS_BAR;

	FlowConfig();

	bool Enabled() const {
		return mode != FlowMode::OFF;
	}

	//! Bytes of a query_flow_max_memory value, a positive size such as '64MiB' or '1GB'
	static idx_t ParseMaxMemory(const string &value);

	//! Registers all query_flow_* options in the database config
	static void Register(DBConfig &config);
	//! Reads the effective query_flow_* settings for the given client
	static FlowConfig Get(const ClientContext &context);
};

} // namespace duckdb
