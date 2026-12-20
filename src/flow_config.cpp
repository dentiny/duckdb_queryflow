#include "flow_config.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/setting_info.hpp"

namespace duckdb {

string FlowModeToString(FlowMode mode) {
	switch (mode) {
	case FlowMode::OFF:
		return "off";
	case FlowMode::OBSERVE:
		return "observe";
	case FlowMode::TAP:
		return "tap";
	}
	throw InternalException("Unknown FlowMode");
}

FlowMode FlowModeFromString(const string &mode) {
	auto lowered = StringUtil::Lower(mode);
	if (lowered == "off") {
		return FlowMode::OFF;
	}
	if (lowered == "observe") {
		return FlowMode::OBSERVE;
	}
	if (lowered == "tap") {
		return FlowMode::TAP;
	}
	throw InvalidInputException("Invalid value '%s' for %s, expected one of: off, observe, tap", mode,
	                            FlowConfig::MODE_OPTION);
}

namespace {

void ThrowIfNull(const Value &parameter, const char *option_name) {
	if (parameter.IsNull()) {
		throw InvalidInputException("%s cannot be NULL", option_name);
	}
}

void SetMode(ClientContext &context, SetScope scope, Value &parameter) {
	ThrowIfNull(parameter, FlowConfig::MODE_OPTION);
	auto mode = FlowModeFromString(parameter.GetValue<string>());
	parameter = Value(FlowModeToString(mode));
}

void SetTrackBytes(ClientContext &context, SetScope scope, Value &parameter) {
	ThrowIfNull(parameter, FlowConfig::TRACK_BYTES_OPTION);
}

void SetProgressBar(ClientContext &context, SetScope scope, Value &parameter) {
	ThrowIfNull(parameter, FlowConfig::PROGRESS_BAR_OPTION);
}

void SetSampleMs(ClientContext &context, SetScope scope, Value &parameter) {
	ThrowIfNull(parameter, FlowConfig::SAMPLE_MS_OPTION);
	auto sample_ms = parameter.GetValue<int64_t>();
	if (sample_ms < FlowConfig::MIN_SAMPLE_MS) {
		throw InvalidInputException("%s must be at least %d, got %d", FlowConfig::SAMPLE_MS_OPTION,
		                            FlowConfig::MIN_SAMPLE_MS, sample_ms);
	}
}

void SetMaxHistory(ClientContext &context, SetScope scope, Value &parameter) {
	ThrowIfNull(parameter, FlowConfig::MAX_HISTORY_OPTION);
	auto max_history = parameter.GetValue<int64_t>();
	if (max_history < FlowConfig::MIN_MAX_HISTORY) {
		throw InvalidInputException("%s must be at least %d, got %d", FlowConfig::MAX_HISTORY_OPTION,
		                            FlowConfig::MIN_MAX_HISTORY, max_history);
	}
}

ExtensionOption GlobalOnlyOption(string description, LogicalType type, set_option_callback_t set_function,
                                 Value default_value) {
	ExtensionOption option(std::move(description), std::move(type), set_function, std::move(default_value),
	                       SetScope::GLOBAL, false, false);
	option.supports_session = false;
	return option;
}

} // namespace

void FlowConfig::Register(DBConfig &config) {
	config.AddExtensionOption(MODE_OPTION, "Query flow observation mode: off, observe or tap", LogicalType::VARCHAR,
	                          Value(FlowModeToString(DEFAULT_MODE)), SetMode);
	config.AddExtensionOption(TRACK_BYTES_OPTION,
	                          "Whether query flow taps also count the bytes flowing along each edge",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(DEFAULT_TRACK_BYTES), SetTrackBytes);
	config.AddExtensionOption(PROGRESS_BAR_OPTION,
	                          "Whether observed queries print the query flow progress line instead of the progress bar",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(DEFAULT_PROGRESS_BAR), SetProgressBar);
	// The sampler thread and the history store are shared by all connections, so these are database-wide
	config.AddExtensionOption(SAMPLE_MS_OPTION,
	                          GlobalOnlyOption("Query flow sampling interval in milliseconds", LogicalType::BIGINT,
	                                           SetSampleMs, Value::BIGINT(DEFAULT_SAMPLE_MS)));
	config.AddExtensionOption(MAX_HISTORY_OPTION,
	                          GlobalOnlyOption("Maximum number of queries kept in the in-memory query flow history",
	                                           LogicalType::BIGINT, SetMaxHistory, Value::BIGINT(DEFAULT_MAX_HISTORY)));
}

FlowConfig FlowConfig::Get(const ClientContext &context) {
	FlowConfig result;
	Value mode;
	if (context.TryGetCurrentSetting(MODE_OPTION, mode) && !mode.IsNull()) {
		result.mode = FlowModeFromString(mode.GetValue<string>());
	}
	context.TryGetCurrentSetting(SAMPLE_MS_OPTION, result.sample_ms);
	context.TryGetCurrentSetting(MAX_HISTORY_OPTION, result.max_history);
	context.TryGetCurrentSetting(TRACK_BYTES_OPTION, result.track_bytes);
	context.TryGetCurrentSetting(PROGRESS_BAR_OPTION, result.progress_bar);
	return result;
}

} // namespace duckdb
