#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class ClientContext;
struct DBConfig;

enum class FlowMode : uint8_t { OFF, OBSERVE, TAP };

string FlowModeToString(FlowMode mode);
FlowMode FlowModeFromString(const string &mode);

struct FlowConfig {
	static constexpr const char *MODE_OPTION = "query_flow_mode";
	static constexpr const char *SAMPLE_MS_OPTION = "query_flow_sample_ms";
	static constexpr const char *MAX_HISTORY_OPTION = "query_flow_max_history";
	static constexpr const char *TRACK_BYTES_OPTION = "query_flow_track_bytes";
	static constexpr const char *PROGRESS_BAR_OPTION = "query_flow_progress_bar";

	static constexpr FlowMode DEFAULT_MODE = FlowMode::OFF;
	static constexpr int64_t DEFAULT_SAMPLE_MS = 100;
	static constexpr int64_t MIN_SAMPLE_MS = 10;
	static constexpr int64_t DEFAULT_MAX_HISTORY = 64;
	static constexpr int64_t MIN_MAX_HISTORY = 1;
	static constexpr bool DEFAULT_TRACK_BYTES = false;
	static constexpr bool DEFAULT_PROGRESS_BAR = true;

	FlowMode mode = DEFAULT_MODE;
	int64_t sample_ms = DEFAULT_SAMPLE_MS;
	int64_t max_history = DEFAULT_MAX_HISTORY;
	bool track_bytes = DEFAULT_TRACK_BYTES;
	bool progress_bar = DEFAULT_PROGRESS_BAR;

	bool Enabled() const {
		return mode != FlowMode::OFF;
	}

	static void Register(DBConfig &config);
	static FlowConfig Get(const ClientContext &context);
};

} // namespace duckdb
