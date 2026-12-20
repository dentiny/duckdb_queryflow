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

void ValidateMinOption(const Value &parameter, const char *option_name, int64_t min_value) {
	ThrowIfNull(parameter, option_name);
	auto value = parameter.GetValue<int64_t>();
	if (value < min_value) {
		throw InvalidInputException("%s must be at least %d, got %d", option_name, min_value, value);
	}
}

void SetMode(ClientContext &context, SetScope scope, Value &parameter) {
	ThrowIfNull(parameter, FlowConfig::MODE_OPTION);
	parameter = Value(FlowModeToString(FlowModeFromString(parameter.GetValue<string>())));
}

void SetTrackBytes(ClientContext &context, SetScope scope, Value &parameter) {
	ThrowIfNull(parameter, FlowConfig::TRACK_BYTES_OPTION);
}

void SetProgressBar(ClientContext &context, SetScope scope, Value &parameter) {
	ThrowIfNull(parameter, FlowConfig::PROGRESS_BAR_OPTION);
}

void SetSampleMs(ClientContext &context, SetScope scope, Value &parameter) {
	ValidateMinOption(parameter, FlowConfig::SAMPLE_MS_OPTION, FlowConfig::MIN_SAMPLE_MS);
}

void SetMaxHistory(ClientContext &context, SetScope scope, Value &parameter) {
	ValidateMinOption(parameter, FlowConfig::MAX_HISTORY_OPTION, FlowConfig::MIN_MAX_HISTORY);
}

void SetMaxMemory(ClientContext &context, SetScope scope, Value &parameter) {
	ThrowIfNull(parameter, FlowConfig::MAX_MEMORY_OPTION);
	FlowConfig::ParseMaxMemory(parameter.GetValue<string>());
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
	config.AddExtensionOption(MAX_MEMORY_OPTION,
	                          GlobalOnlyOption("Maximum memory of the in-memory query flow history, e.g. '64MiB'",
	                                           LogicalType::VARCHAR, SetMaxMemory, Value(DEFAULT_MAX_MEMORY)));
}

FlowConfig::FlowConfig() : max_memory(ParseMaxMemory(DEFAULT_MAX_MEMORY)) {
}

idx_t FlowConfig::ParseMaxMemory(const string &value) {
	idx_t bytes;
	auto error = StringUtil::TryParseFormattedBytes(value, bytes);
	if (!error.empty()) {
		throw InvalidInputException("Invalid value '%s' for %s: %s", value, MAX_MEMORY_OPTION, error);
	}
	if (bytes == 0) {
		throw InvalidInputException("%s must be greater than 0", MAX_MEMORY_OPTION);
	}
	return bytes;
}

FlowConfig FlowConfig::Get(const ClientContext &context) {
	FlowConfig result;
	Value mode;
	if (context.TryGetCurrentSetting(MODE_OPTION, mode) && !mode.IsNull()) {
		result.mode = FlowModeFromString(mode.GetValue<string>());
	}
	context.TryGetCurrentSetting(SAMPLE_MS_OPTION, result.sample_ms);
	context.TryGetCurrentSetting(MAX_HISTORY_OPTION, result.max_history);
	Value max_memory;
	if (context.TryGetCurrentSetting(MAX_MEMORY_OPTION, max_memory) && !max_memory.IsNull()) {
		result.max_memory = ParseMaxMemory(max_memory.GetValue<string>());
	}
	context.TryGetCurrentSetting(TRACK_BYTES_OPTION, result.track_bytes);
	context.TryGetCurrentSetting(PROGRESS_BAR_OPTION, result.progress_bar);
	return result;
}

} // namespace duckdb
