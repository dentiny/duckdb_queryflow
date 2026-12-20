#pragma once

#include "flow_progress_line.hpp"
#include "flow_sampler.hpp"

#include "duckdb/common/common.hpp"
#include "duckdb/common/progress_bar/progress_bar_display.hpp"

#include <chrono>

namespace duckdb {

class ClientContext;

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

	//! Whether the line is printed: stdout is a terminal
	static bool Enabled();
	//! Whether the line is colored: also unless NO_COLOR is set, see https://no-color.org
	static bool ColorEnabled();

private:
	void Draw(double percentage);

	ClientContext &context;
	shared_ptr<FlowSampler> sampler;
	const bool enabled;
	const bool color;
	//! Scale of the CPU waveform
	const idx_t thread_count;
	FlowProgressWindow window;
	std::chrono::steady_clock::time_point start;
	std::chrono::steady_clock::time_point last_draw;
	bool drawn = false;
	//! Columns of the line printed last, which a shorter line has to blank out
	idx_t printed_width = 0;
};

} // namespace duckdb
