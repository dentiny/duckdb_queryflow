#pragma once

#include "flow_history.hpp"
#include "flow_sampler.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/progress_bar/progress_bar_display.hpp"
#include "duckdb/common/time_point.hpp"

namespace duckdb {

class ClientContext;

//! What the progress line shows of one frame
struct FlowProgressSample {
	double elapsed_ms = 0;
	idx_t statement_index = 0;
	//! Cumulative counters, see FlowFrame. Only the CPU time keeps growing across statements
	uint64_t cpu_time_ns = 0;
	uint64_t rows_processed = 0;
	uint64_t file_read_bytes = 0;
	uint64_t spilled_bytes = 0;
	//! Gauge of the whole database
	uint64_t buffer_pool_used_bytes = 0;
	string stage;

	static FlowProgressSample FromFrame(const FlowFrame &frame);
};

//! The recent samples of the current statement, from which the progress line derives its rates
class FlowProgressWindow {
public:
	//! Rates are averaged over the last second
	static constexpr double RATE_WINDOW_MS = 1000;
	//! Intervals between samples shown by the CPU waveform, two per Braille character
	static constexpr idx_t WAVEFORM_INTERVALS = 16;

	//! Appends a sample. Starts over if the sample belongs to another statement or goes back in time, since the
	//! counters restart, and replaces the latest sample if taken at the same time
	void Add(FlowProgressSample sample);
	bool Empty() const {
		return samples.empty();
	}
	const FlowProgressSample &Latest() const;
	//! Growth per second of a counter over the last RATE_WINDOW_MS, or since the first sample while the window is not
	//! full yet. The counter at the start of the window is interpolated linearly between the two samples around it.
	//! False with fewer than two samples
	bool TryRate(uint64_t FlowProgressSample::*counter, double &rate) const;
	//! CPU cores busy during each of the last WAVEFORM_INTERVALS intervals between samples, oldest first, fewer while
	//! there are not as many samples yet
	vector<double> CoreHistory() const;

private:
	//! Oldest first. Only the samples the rates and the waveform need are kept
	vector<FlowProgressSample> samples;
};

//! A one-line dashboard of a running statement for a terminal, e.g.
//! " 42% ▕████████▍           ▏ │ Join #2 [Build] │ cpu ⣿⣿⣶⣶⣤⣤⣿⣿ 3.9/4 │ 1.2M rows/s │ read 85.3 MB/s │ 12.3s"
struct FlowProgressLine {
	//! Columns of the progress bar drawn after the percentage, excluding its two end marks
	static constexpr idx_t BAR_WIDTH = 20;

	//! Draws values as bars from 0 to 4 dots high, two per Braille character, oldest first. max is a full bar: values
	//! above are clamped, values of 0 or less and NULLs are blank, and any other value is at least one dot high
	static string Sparkline(const vector<double> &values, double max);
	//! Renders the line in at most width columns. When the fields do not fit, the least important are dropped first:
	//! the bar, the memory, the spill and read rates, the row rate, the elapsed time, the CPU, and finally the stage is
	//! shortened. color wraps some fields in ANSI escape sequences, which take no columns. thread_count scales the
	//! CPU waveform, 0 if unknown
	static string Render(double percentage, double elapsed_ms, const FlowProgressWindow &window, idx_t thread_count,
	                     idx_t width, bool color);
	//! Columns the text takes in a terminal. Every code point counts as one column, which holds for the characters of
	//! a progress line, and ANSI escape sequences take none
	static idx_t Width(const string &text);
};

//! Prints the progress line of the statement running on a connection in place of DuckDB's progress bar, redrawn from
//! the latest frame of the query at most every REDRAW_INTERVAL_MS. Created by DuckDB for every statement that prints
//! a progress bar, and only called on the thread running the statement. Prints nothing unless stdout is a terminal
class FlowProgressDisplay : public ProgressBarDisplay {
public:
	static constexpr int64_t REDRAW_INTERVAL_MS = 100;

	FlowProgressDisplay(ClientContext &context, shared_ptr<FlowSampler> sampler);

	void Update(double percentage) override;
	//! Prints the line of the finished statement and ends it
	void Finish() override;

private:
	void Draw(double percentage);

	ClientContext &context;
	shared_ptr<FlowSampler> sampler;
	const bool enabled;
	const bool color;
	//! Scale of the CPU waveform
	const idx_t thread_count;
	FlowProgressWindow window;
	TimePoint start;
	TimePoint last_draw;
	bool drawn = false;
	//! Columns of the line printed last, which a shorter line has to blank out
	idx_t printed_width = 0;
};

} // namespace duckdb
