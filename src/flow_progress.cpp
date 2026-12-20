#include "flow_progress.hpp"

#include "flow_stage.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unicode_bar.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include <cmath>
#include <cstdlib>

namespace duckdb {

FlowProgressSample FlowProgressSample::FromFrame(const FlowFrame &frame) {
	FlowProgressSample sample;
	sample.elapsed_ms = frame.elapsed_ms;
	sample.statement_index = frame.statement_index;
	sample.cpu_time_ns = frame.cpu_time_ns;
	sample.rows_processed = frame.progress_rows_processed;
	sample.file_read_bytes = frame.file_read_bytes;
	sample.spilled_bytes = frame.spilled_bytes;
	sample.buffer_pool_used_bytes = frame.buffer_pool_used_bytes;
	sample.stage = frame.stage;
	return sample;
}

void FlowProgressWindow::Add(FlowProgressSample sample) {
	if (!samples.empty()) {
		auto &latest = samples.back();
		if (sample.statement_index != latest.statement_index || sample.elapsed_ms < latest.elapsed_ms) {
			samples.clear();
		} else if (sample.elapsed_ms == latest.elapsed_ms) {
			samples.pop_back();
		}
	}
	samples.push_back(std::move(sample));
	// The rates need the last sample at or before the start of their window, the waveform the last few samples
	auto window_start_ms = samples.back().elapsed_ms - RATE_WINDOW_MS;
	idx_t drop = 0;
	while (samples.size() - drop > WAVEFORM_INTERVALS + 1 && samples[drop + 1].elapsed_ms <= window_start_ms) {
		drop++;
	}
	samples.erase(samples.begin(), samples.begin() + static_cast<int64_t>(drop));
}

const FlowProgressSample &FlowProgressWindow::Latest() const {
	D_ASSERT(!samples.empty());
	return samples.back();
}

bool FlowProgressWindow::TryRate(uint64_t FlowProgressSample::*counter, double &rate) const {
	if (samples.size() < 2) {
		return false;
	}
	auto &latest = samples.back();
	auto window_start_ms = latest.elapsed_ms - RATE_WINDOW_MS;
	double start_value;
	double span_ms;
	if (samples.front().elapsed_ms >= window_start_ms) {
		start_value = static_cast<double>(samples.front().*counter);
		span_ms = latest.elapsed_ms - samples.front().elapsed_ms;
	} else {
		idx_t before = 0;
		while (samples[before + 1].elapsed_ms <= window_start_ms) {
			before++;
		}
		auto &a = samples[before];
		auto &b = samples[before + 1];
		auto fraction = (window_start_ms - a.elapsed_ms) / (b.elapsed_ms - a.elapsed_ms);
		auto a_value = static_cast<double>(a.*counter);
		start_value = a_value + (static_cast<double>(b.*counter) - a_value) * fraction;
		span_ms = RATE_WINDOW_MS;
	}
	if (span_ms <= 0) {
		return false;
	}
	rate = MaxValue(static_cast<double>(latest.*counter) - start_value, 0.0) / span_ms * 1e3;
	return true;
}

vector<double> FlowProgressWindow::CoreHistory() const {
	vector<double> cores;
	auto first = samples.size() > WAVEFORM_INTERVALS + 1 ? samples.size() - WAVEFORM_INTERVALS - 1 : 0;
	for (idx_t i = first + 1; i < samples.size(); i++) {
		auto &previous = samples[i - 1];
		auto &current = samples[i];
		auto span_ns = (current.elapsed_ms - previous.elapsed_ms) * 1e6;
		auto cpu_ns = current.cpu_time_ns > previous.cpu_time_ns ? current.cpu_time_ns - previous.cpu_time_ns : 0;
		cores.push_back(span_ns > 0 ? static_cast<double>(cpu_ns) / span_ns : 0);
	}
	return cores;
}

namespace {

//! Braille dots of a bar of each height, bottom up, in the left and the right column of a character
constexpr uint8_t LEFT_BAR_DOTS[] = {0x00, 0x40, 0x44, 0x46, 0x47};
constexpr uint8_t RIGHT_BAR_DOTS[] = {0x00, 0x80, 0xA0, 0xB0, 0xB8};
constexpr idx_t MAX_BAR_HEIGHT = 4;

idx_t BarHeight(double value, double max) {
	if (!(value > 0) || !(max > 0)) {
		return 0;
	}
	auto height = static_cast<idx_t>(std::lround(MinValue(value / max, 1.0) * MAX_BAR_HEIGHT));
	return MaxValue<idx_t>(height, 1);
}

void AppendBraille(string &result, uint8_t dots) {
	// U+2800 + dots, encoded in UTF-8
	result += static_cast<char>(0xE2);
	result += static_cast<char>(0xA0 | (dots >> 6));
	result += static_cast<char>(0x80 | (dots & 0x3F));
}

string FormatProgressBar(double percentage) {
	constexpr auto PARTIAL_COUNT = UnicodeBar::PartialBlocksCount();
	auto partial_blocks = UnicodeBar::PartialBlocks();
	auto eighths = static_cast<idx_t>(MaxValue(MinValue(percentage, 100.0), 0.0) / 100.0 *
	                                  static_cast<double>(FlowProgressLine::BAR_WIDTH * PARTIAL_COUNT));
	string result = "▕";
	idx_t columns = 0;
	for (; columns < eighths / PARTIAL_COUNT; columns++) {
		result += UnicodeBar::FullBlock();
	}
	if (eighths % PARTIAL_COUNT != 0) {
		result += partial_blocks[eighths % PARTIAL_COUNT];
		columns++;
	}
	result += string(FlowProgressLine::BAR_WIDTH - columns, ' ');
	return result + "▏";
}

string FormatCount(double count) {
	if (count < 1e3) {
		return StringUtil::Format("%.0f", count);
	}
	if (count < 1e6) {
		return StringUtil::Format("%.1fK", count / 1e3);
	}
	if (count < 1e9) {
		return StringUtil::Format("%.1fM", count / 1e6);
	}
	return StringUtil::Format("%.1fG", count / 1e9);
}

string FormatBytes(double bytes) {
	return StringUtil::BytesToHumanReadableString(static_cast<idx_t>(MaxValue(bytes, 0.0)), 1000);
}

string FormatElapsed(double elapsed_ms) {
	auto seconds = MaxValue(elapsed_ms, 0.0) / 1e3;
	if (seconds < 60) {
		return StringUtil::Format("%.1fs", seconds);
	}
	auto total_seconds = static_cast<uint64_t>(seconds);
	if (total_seconds < 3600) {
		return StringUtil::Format("%llum%02llus", total_seconds / 60, total_seconds % 60);
	}
	return StringUtil::Format("%lluh%02llum", total_seconds / 3600, total_seconds % 3600 / 60);
}

//! The first columns of the text
string Truncate(const string &text, idx_t width) {
	idx_t columns = 0;
	for (idx_t i = 0; i < text.size(); i++) {
		// Every byte but the continuation bytes of UTF-8 starts a code point
		if ((static_cast<uint8_t>(text[i]) & 0xC0) != 0x80) {
			if (columns == width) {
				return text.substr(0, i);
			}
			columns++;
		}
	}
	return text;
}

struct LineField {
	string text;
	//! Fields with a higher priority are dropped first
	idx_t priority;
	//! ANSI color code, or null
	const char *color = nullptr;
	//! Separates the field from the previous one
	const char *separator = " │ ";
};

constexpr idx_t STAGE_PRIORITY = 1;

idx_t LineWidth(const vector<LineField> &fields) {
	idx_t width = 0;
	for (idx_t i = 0; i < fields.size(); i++) {
		width += FlowProgressLine::Width(fields[i].text) + (i > 0 ? FlowProgressLine::Width(fields[i].separator) : 0);
	}
	return width;
}

//! Whether the line is printed: stdout is a terminal
bool TerminalEnabled() {
	// Printing may be compiled out, in which case there is no terminal either
	try {
		return Printer::IsTerminal(OutputStream::STREAM_STDOUT);
	} catch (...) { // NOLINT
		return false;
	}
}

//! Whether the line is colored: also unless NO_COLOR is set, see https://no-color.org
bool ColorEnabled() {
#ifdef DUCKDB_WINDOWS
	// The console may not interpret escape sequences
	return false;
#else
	auto no_color = std::getenv("NO_COLOR");
	return !no_color || no_color[0] == '\0';
#endif
}

} // namespace

string FlowProgressLine::Sparkline(const vector<double> &values, double max) {
	string result;
	for (idx_t i = 0; i < values.size(); i += 2) {
		uint8_t dots = LEFT_BAR_DOTS[BarHeight(values[i], max)];
		if (i + 1 < values.size()) {
			dots |= RIGHT_BAR_DOTS[BarHeight(values[i + 1], max)];
		}
		AppendBraille(result, dots);
	}
	return result;
}

idx_t FlowProgressLine::Width(const string &text) {
	idx_t width = 0;
	for (idx_t i = 0; i < text.size(); i++) {
		if (text[i] == '\033') {
			// An escape sequence ends with its first letter
			while (i + 1 < text.size() && !StringUtil::CharacterIsAlpha(text[i + 1])) {
				i++;
			}
			i++;
		} else if ((static_cast<uint8_t>(text[i]) & 0xC0) != 0x80) {
			width++;
		}
	}
	return width;
}

string FlowProgressLine::Render(double percentage, double elapsed_ms, const FlowProgressWindow &window,
                                idx_t thread_count, idx_t width, bool color) {
	vector<LineField> fields;
	fields.push_back({percentage < 0 ? string(" --%")
	                                 : StringUtil::Format("%3d%%", static_cast<int32_t>(MinValue(percentage, 100.0))),
	                  0});
	fields.push_back({FormatProgressBar(percentage), 7, nullptr, " "});
	if (!window.Empty()) {
		auto &latest = window.Latest();
		// The rates the stage may carry are shown in fields of their own
		auto stage = latest.stage.substr(0, latest.stage.find(", "));
		fields.push_back({stage, STAGE_PRIORITY, "36"});

		// The waveform keeps its width, the oldest intervals are blank until there are enough of them
		auto cores = window.CoreHistory();
		cores.insert(cores.begin(), FlowProgressWindow::WAVEFORM_INTERVALS - cores.size(), 0.0);
		double cpu_ns_per_second;
		auto busy_cores = window.TryRate(&FlowProgressSample::cpu_time_ns, cpu_ns_per_second)
		                      ? StringUtil::Format("%.1f", cpu_ns_per_second / 1e9)
		                      : string("-");
		auto max_cores = thread_count > 0 ? static_cast<double>(thread_count)
		                                  : MaxValue(1.0, *std::max_element(cores.begin(), cores.end()));
		auto cpu = "cpu " + Sparkline(cores, max_cores) + " " + busy_cores;
		if (thread_count > 0) {
			cpu += StringUtil::Format("/%llu", thread_count);
		}
		fields.push_back({cpu, 2, "32"});

		double rate;
		if (window.TryRate(&FlowProgressSample::rows_processed, rate)) {
			fields.push_back({FormatCount(rate) + " rows/s", 4});
		}
		if (latest.file_read_bytes > 0 && window.TryRate(&FlowProgressSample::file_read_bytes, rate)) {
			fields.push_back({"read " + FormatBytes(rate) + "/s", 5});
		}
		if (latest.spilled_bytes > 0) {
			fields.push_back({"spill " + FormatBytes(static_cast<double>(latest.spilled_bytes)), 5, "31"});
		}
		fields.push_back({"mem " + FormatBytes(static_cast<double>(latest.buffer_pool_used_bytes)), 6});
	}
	fields.push_back({FormatElapsed(elapsed_ms), 3});

	// Drops the least important field, the rightmost of them on ties, until the line fits
	while (LineWidth(fields) > width) {
		optional_idx least_important;
		for (idx_t i = 0; i < fields.size(); i++) {
			if (fields[i].priority > STAGE_PRIORITY &&
			    (!least_important.IsValid() || fields[i].priority >= fields[least_important.GetIndex()].priority)) {
				least_important = i;
			}
		}
		if (!least_important.IsValid()) {
			break;
		}
		fields.erase(fields.begin() + static_cast<int64_t>(least_important.GetIndex()));
	}
	// Then shortens the stage, or drops it if too little of it would be left
	if (fields.size() > 1 && LineWidth(fields) > width) {
		auto &stage = fields[1];
		auto other_width = LineWidth(fields) - Width(stage.text);
		auto available = width > other_width ? width - other_width : 0;
		if (available >= 4) {
			stage.text = Truncate(stage.text, available - 1) + "…";
		} else {
			fields.pop_back();
		}
	}
	// Only the percentage is left, which may still be too wide
	if (fields.size() == 1) {
		fields[0].text = Truncate(fields[0].text, width);
	}

	string result;
	for (idx_t i = 0; i < fields.size(); i++) {
		if (i > 0) {
			result += fields[i].separator;
		}
		if (color && fields[i].color) {
			result += StringUtil::Format("\033[%sm%s\033[0m", fields[i].color, fields[i].text);
		} else {
			result += fields[i].text;
		}
	}
	return result;
}

FlowProgressDisplay::FlowProgressDisplay(ClientContext &context_p, shared_ptr<FlowSampler> sampler_p)
    : context(context_p), sampler(std::move(sampler_p)), enabled(TerminalEnabled()), color(enabled && ColorEnabled()),
      thread_count(NumericCast<idx_t>(TaskScheduler::GetScheduler(context_p).NumberOfThreads())),
      start(TimePoint::Tick()) {
}

void FlowProgressDisplay::Update(double percentage) {
	if (!enabled || (drawn && last_draw.ElapsedMillis() < REDRAW_INTERVAL_MS)) {
		return;
	}
	auto frame = sampler->Latest(context);
	if (frame) {
		window.Add(FlowProgressSample::FromFrame(*frame));
	}
	Draw(percentage);
}

void FlowProgressDisplay::Finish() {
	if (!enabled) {
		return;
	}
	auto frame = sampler->Latest(context);
	if (frame) {
		window.Add(FlowProgressSample::FromFrame(*frame));
	}
	if (!window.Empty()) {
		// Replaces the latest sample, since it is taken at the same time
		auto finished = window.Latest();
		finished.stage = FlowStage::FINISHED;
		window.Add(std::move(finished));
	}
	Draw(100);
	Printer::RawPrint(OutputStream::STREAM_STDOUT, "\n");
	Printer::Flush(OutputStream::STREAM_STDOUT);
}

void FlowProgressDisplay::Draw(double percentage) {
	auto elapsed_ms = start.ElapsedSeconds() * 1e3;
	// A line as wide as the terminal would wrap the cursor onto the next line
	auto terminal_width = Printer::TerminalWidth();
	auto width = terminal_width > 1 ? terminal_width - 1 : 1;
	auto line = FlowProgressLine::Render(percentage, elapsed_ms, window, thread_count, width, color);
	auto line_width = FlowProgressLine::Width(line);
	string output = "\r" + line;
	if (line_width < printed_width) {
		output += string(printed_width - line_width, ' ');
	}
	Printer::RawPrint(OutputStream::STREAM_STDOUT, output);
	Printer::Flush(OutputStream::STREAM_STDOUT);
	printed_width = line_width;
	last_draw = TimePoint::Tick();
	drawn = true;
}

} // namespace duckdb
