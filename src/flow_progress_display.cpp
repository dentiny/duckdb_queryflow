#include "flow_progress_display.hpp"

#include "flow_stage.hpp"

#include "duckdb/common/printer.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include <cstdlib>

namespace duckdb {

FlowProgressDisplay::FlowProgressDisplay(ClientContext &context_p, shared_ptr<FlowSampler> sampler_p)
    : context(context_p), sampler(std::move(sampler_p)), enabled(Enabled()), color(enabled && ColorEnabled()),
      thread_count(NumericCast<idx_t>(TaskScheduler::GetScheduler(context_p).NumberOfThreads())),
      start(std::chrono::steady_clock::now()) {
}

bool FlowProgressDisplay::Enabled() {
	// Printing may be compiled out, in which case there is no terminal either
	try {
		return Printer::IsTerminal(OutputStream::STREAM_STDOUT);
	} catch (...) { // NOLINT
		return false;
	}
}

bool FlowProgressDisplay::ColorEnabled() {
#ifdef DUCKDB_WINDOWS
	// The console may not interpret escape sequences
	return false;
#else
	auto no_color = std::getenv("NO_COLOR");
	return !no_color || no_color[0] == '\0';
#endif
}

void FlowProgressDisplay::Update(double percentage) {
	if (!enabled) {
		return;
	}
	auto now = std::chrono::steady_clock::now();
	if (drawn && now - last_draw < std::chrono::milliseconds(REDRAW_INTERVAL_MS)) {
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
	auto now = std::chrono::steady_clock::now();
	auto elapsed_ms = std::chrono::duration<double, std::milli>(now - start).count();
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
	last_draw = now;
	drawn = true;
}

} // namespace duckdb
