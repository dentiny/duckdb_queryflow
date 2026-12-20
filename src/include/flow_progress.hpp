#pragma once

#include "flow_history.hpp"
#include "flow_sampler.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/progress_bar/progress_bar_display.hpp"
#include "duckdb/common/time_point.hpp"

namespace duckdb {

class ClientContext;

struct FlowProgressSample {
	double elapsed_ms = 0;
	idx_t statement_index = 0;
	uint64_t cpu_time_ns = 0;
	uint64_t rows_processed = 0;
	uint64_t file_read_bytes = 0;
	uint64_t spilled_bytes = 0;
	uint64_t buffer_pool_used_bytes = 0;
	string stage;

	static FlowProgressSample FromFrame(const FlowFrame &frame);
};

//! Sliding window of recent samples for computing rates and CPU waveform
class FlowProgressWindow {
public:
	static constexpr double RATE_WINDOW_MS = 1000;
	static constexpr idx_t WAVEFORM_INTERVALS = 16;

	void Add(FlowProgressSample sample);
	bool Empty() const {
		return samples.empty();
	}
	const FlowProgressSample &Latest() const;
	bool TryRate(uint64_t FlowProgressSample::*counter, double &rate) const;
	vector<double> CoreHistory() const;

private:
	vector<FlowProgressSample> samples;
};

//! Renders one-line terminal dashboard and Braille sparklines
struct FlowProgressLine {
	static constexpr idx_t BAR_WIDTH = 20;

	static string Sparkline(const vector<double> &values, double max);
	static string Render(double percentage, double elapsed_ms, const FlowProgressWindow &window, idx_t thread_count,
	                     idx_t width, bool color);
	static idx_t Width(const string &text);
};

//! Replaces DuckDB's terminal progress bar with FlowProgressLine for observed queries
class FlowProgressDisplay : public ProgressBarDisplay {
public:
	static constexpr int64_t REDRAW_INTERVAL_MS = 100;

	FlowProgressDisplay(ClientContext &context, shared_ptr<FlowSampler> sampler);

	void Update(double percentage) override;
	void Finish() override;

private:
	void Draw(double percentage);

	ClientContext &context;
	shared_ptr<FlowSampler> sampler;
	const bool enabled;
	const bool color;
	const idx_t thread_count;
	FlowProgressWindow window;
	TimePoint start;
	TimePoint last_draw;
	bool drawn = false;
	idx_t printed_width = 0;
};

} // namespace duckdb
