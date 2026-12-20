(function () {
'use strict';

var SVG_NS = 'http://www.w3.org/2000/svg';
var NODE_W = 160, NODE_H = 44, COL = 180, ROW = 100, PAD = 36;
var SPEEDS = [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 4];
var PLAYBACK_MS = 8000;
var CHART = { memory: 58, cpu: 58, spacing: 10, axis: 18, heatMax: 120 };
// Leaves the plan most of a short window
var COMPACT_CHART = { memory: 48, cpu: 40, spacing: 6, axis: 18, heatMax: 64 };
var COMPACT_HEIGHT = 760;
// A thread spending at least this share of a core on the query is busy
var BUSY = 0.5;
// The event stream of the dashboard sends at most one frame of a query every 100 ms, so frames it streamed may be
// two ticks apart without a sampling gap
var LIVE_PERIOD_MS = 200;
// Frames kept for a running query, thinned out like the history of the server beyond that
var LIVE_MAX_FRAMES = 4096;
// Delay before reopening an event stream the server refused
var RECONNECT_MS = 5000;

function byId(id) {
	return document.getElementById(id);
}

function html(tag, text, className) {
	var element = document.createElement(tag);
	if (text != null) element.textContent = text;
	if (className) element.className = className;
	return element;
}

function svg(tag, attributes, parent) {
	var element = document.createElementNS(SVG_NS, tag);
	for (var name in attributes) element.setAttribute(name, attributes[name]);
	if (parent) parent.appendChild(element);
	return element;
}

function fmtCount(value) {
	if (value == null) return '\u2014';
	var a = Math.abs(value);
	if (a >= 1e9) return (value / 1e9).toFixed(1) + 'B';
	if (a >= 1e6) return (value / 1e6).toFixed(1) + 'M';
	if (a >= 1e3) return (value / 1e3).toFixed(1) + 'K';
	return String(Math.round(value));
}

function fmtBytes(value) {
	if (value == null) return '\u2014';
	var a = Math.abs(value);
	if (a >= 1e9) return (value / 1e9).toFixed(1) + ' GB';
	if (a >= 1e6) return (value / 1e6).toFixed(1) + ' MB';
	if (a >= 1e3) return (value / 1e3).toFixed(1) + ' KB';
	return Math.round(value) + ' B';
}

function fmtMs(ms) {
	if (ms < 1000) return ms.toFixed(ms < 10 ? 2 : 1) + ' ms';
	if (ms < 60000) return (ms / 1000).toFixed(2) + ' s';
	var minutes = Math.floor(ms / 60000);
	return minutes + 'm' + ((ms - minutes * 60000) / 1000).toFixed(1) + 's';
}

function fmtRatio(numerator, denominator) {
	if (numerator == null || denominator == null || denominator === 0) return '\u2014';
	return (numerator / denominator).toFixed(2) + '\u00d7';
}

function clip(text, length) {
	return text.length > length ? text.slice(0, length - 1) + '\u2026' : text;
}

function fmtValue(value) {
	return value == null ? '\u2014' : String(value);
}

// Queries of a trace, each a query line and its frame lines
function parseTrace(text) {
	var queries = [];
	var current = null;
	var lines = text.split('\n');
	for (var i = 0; i < lines.length; i++) {
		if (!lines[i].trim()) continue;
		var line = JSON.parse(lines[i]);
		if (line.type === 'query') {
			current = { header: line, frames: [] };
			queries.push(current);
		} else if (line.type === 'frame' && current) {
			current.frames.push(line);
		}
	}
	return queries;
}

// Rates between consecutive frames. Edge counters restart with every statement, CPU time does not
function prepare(query) {
	if (query.prepared) return;
	query.prepared = true;
	query.plans = {};
	query.header.plans.forEach(function (plan) { query.plans[plan.statement_index] = plan; });
	query.useBytes = {};
	query.maxRate = {};
	var frames = query.frames;
	frames.forEach(function (frame) {
		frame.edges.forEach(function (edge) {
			if (edge.byte_count != null) query.useBytes[frame.statement_index] = true;
		});
	});
	var period = query.header.sample_ms * (query.thinning || 1);
	for (var i = 0; i < frames.length; i++) {
		var frame = frames[i];
		var before = i > 0 ? frames[i - 1] : null;
		var ms = before ? frame.elapsed_ms - before.elapsed_ms : 0;
		frame.cores = before && ms > 0 ? Math.max(0, frame.cpu_time_ns - before.cpu_time_ns) / 1e6 / ms : null;
		frame.gap = before != null && ms > 1.5 * (frame.streamed ? Math.max(period, LIVE_PERIOD_MS) : period);
		frame.interval_ms = before ? ms : null;
		frame.rates = {};
		var statement = frame.statement_index;
		var bytes = !!query.useBytes[statement];
		var previous = {};
		if (before && before.statement_index === statement) {
			before.edges.forEach(function (edge) { previous[edge.edge_id] = edge; });
		}
		frame.edges.forEach(function (edge) {
			var last = previous[edge.edge_id];
			var rate = 0;
			if (last && ms > 0) {
				var delta = bytes ? (edge.byte_count || 0) - (last.byte_count || 0) : edge.row_count - last.row_count;
				rate = Math.max(0, delta) * 1000 / ms;
			}
			frame.rates[edge.edge_id] = rate;
			query.maxRate[statement] = Math.max(query.maxRate[statement] || 0, rate);
		});
	}
	prepareThreads(query);
	query.flatlines = findFlatlines(query);
}

// CPU share of every thread between consecutive frames, from its CPU time when the platform reports it and from
// whether it runs a task otherwise. Threads keep their position in the frames of a query
function prepareThreads(query) {
	var frames = query.frames;
	var cpuKnown = false;
	query.maxThreads = 0;
	frames.forEach(function (frame) {
		query.maxThreads = Math.max(query.maxThreads, frame.threads.length);
		if (frame.cpu_time_ns > 0) cpuKnown = true;
		frame.threads.forEach(function (thread) { if (thread.cpu_time_ns > 0) cpuKnown = true; });
	});
	query.cpuKnown = cpuKnown;
	if (!cpuKnown) frames.forEach(function (frame) { frame.cores = null; });
	for (var i = 0; i < frames.length; i++) {
		var frame = frames[i];
		frame.use = null;
		frame.busy = null;
		if (!frame.interval_ms) continue;
		var before = frames[i - 1].threads;
		frame.use = frame.threads.map(function (thread, index) {
			if (!cpuKnown) return thread.running ? 1 : 0;
			var last = before[index] ? before[index].cpu_time_ns : 0;
			return Math.max(0, Math.min(1, (thread.cpu_time_ns - last) / 1e6 / frame.interval_ms));
		});
		if (!frame.gap) frame.busy = frame.use.filter(function (use) { return use >= BUSY; }).length;
	}
}

// Stretches where at most one thread is busy, long enough to stand out, on a query that ran several threads. A
// sampling gap ends a stretch: what happened in it is unknown
function findFlatlines(query) {
	var frames = query.frames, flatlines = [], run = null;
	if (query.maxThreads < 2 || frames.length < 2) return flatlines;
	var minimum = Math.max(5 * query.header.sample_ms, 0.02 * frames[frames.length - 1].elapsed_ms);
	function close() {
		if (run) {
			run.startMs = frames[run.start].elapsed_ms;
			run.endMs = frames[run.end].elapsed_ms;
			if (run.endMs - run.startMs >= minimum) flatlines.push(run);
		}
		run = null;
	}
	for (var i = 1; i < frames.length; i++) {
		var frame = frames[i];
		if (frame.busy != null && frame.busy <= 1 && frame.stage !== 'Planning') {
			if (!run) run = { start: i - 1, end: i };
			run.end = i;
		} else {
			close();
		}
	}
	close();
	return flatlines;
}

// Tree layout over the child edges, the root on top: leaves get consecutive columns and a parent is centered over
// its children. Edges into an operator are spread along its bottom side
function layoutPlan(plan) {
	var count = plan.nodes.length;
	var children = [], inputs = [], hasParent = [];
	for (var id = 0; id < count; id++) {
		children.push([]);
		inputs.push([]);
		hasParent.push(false);
	}
	plan.edges.forEach(function (edge, edgeId) {
		inputs[edge.consumer_node_id].push(edgeId);
		if (edge.kind === 'child') {
			children[edge.consumer_node_id].push(edge);
			hasParent[edge.producer_node_id] = true;
		}
	});
	var order = function (a, b) { return (a.child_index || 0) - (b.child_index || 0); };
	children.forEach(function (list) { list.sort(order); });
	inputs.forEach(function (list) {
		list.sort(function (a, b) { return order(plan.edges[a], plan.edges[b]) || a - b; });
	});
	var column = [], depth = [], nextLeaf = 0, maxDepth = 0;
	function place(node, level) {
		column[node] = -1;
		depth[node] = level;
		maxDepth = Math.max(maxDepth, level);
		var placed = [];
		children[node].forEach(function (edge) {
			if (column[edge.producer_node_id] === undefined) {
				place(edge.producer_node_id, level + 1);
				placed.push(edge.producer_node_id);
			}
		});
		column[node] = placed.length ? (column[placed[0]] + column[placed[placed.length - 1]]) / 2 : nextLeaf++;
	}
	for (id = 0; id < count; id++) {
		if (!hasParent[id] && column[id] === undefined) place(id, 0);
	}
	for (id = 0; id < count; id++) {
		if (column[id] === undefined) place(id, 0);
	}
	var positions = [];
	for (id = 0; id < count; id++) {
		var x = PAD + column[id] * COL;
		positions.push({ x: x, y: PAD + depth[id] * ROW, cx: x + NODE_W / 2 });
	}
	return {
		positions: positions,
		inputs: inputs,
		width: PAD * 2 + Math.max(0, nextLeaf - 1) * COL + NODE_W,
		height: PAD * 2 + maxDepth * ROW + NODE_H
	};
}

function describeEdge(plan, edge) {
	var producer = plan.nodes[edge.producer_node_id], consumer = plan.nodes[edge.consumer_node_id];
	var text = producer.operator_name + ' #' + edge.producer_node_id + ' \u2192 ' + consumer.operator_name + ' #' +
	           edge.consumer_node_id;
	if (edge.kind !== 'child') text += ' (' + edge.kind.replace(/_/g, ' ') + ')';
	if (edge.join_side) text += ' [' + edge.join_side + ']';
	return text;
}

// frame is -1 until a frame of the query is shown. pinned keeps the view on the latest frame as a running query
// streams more, and follow on the newest query as more start
var state = {
	queries: [], byId: {}, query: null, frame: -1, frameMs: null, pinned: false, shownStatus: null, dag: null,
	dagStatement: null, dagPlan: null, selected: null, playing: false, speed: 1, fitDag: null, chart: null,
	live: false, follow: true
};

function buildDag(query, plan) {
	var container = byId('dag');
	container.textContent = '';
	state.dag = null;
	if (!plan) {
		container.appendChild(html('div', 'No plan was recorded for this statement', 'empty'));
		return;
	}
	if (!plan.layout) plan.layout = layoutPlan(plan);
	var layout = plan.layout;
	// Scaled down to fit the view, never up
	var root = svg('svg', {
		viewBox: '0 0 ' + layout.width + ' ' + layout.height,
		preserveAspectRatio: 'xMidYMid meet'
	}, container);
	var fit = function () {
		var scale = Math.min(1, container.clientWidth / layout.width, container.clientHeight / layout.height);
		root.style.width = layout.width * scale + 'px';
		root.style.height = layout.height * scale + 'px';
	};
	fit();
	state.fitDag = fit;
	var edgeLayer = svg('g', {}, root), labelLayer = svg('g', {}, root), nodeLayer = svg('g', {}, root);
	var dag = { plan: plan, statement: plan.statement_index, edges: [], nodes: [] };
	plan.edges.forEach(function (edge, edgeId) {
		var from = layout.positions[edge.producer_node_id], to = layout.positions[edge.consumer_node_id];
		var siblings = layout.inputs[edge.consumer_node_id];
		var offset = (siblings.indexOf(edgeId) - (siblings.length - 1) / 2) * 20;
		var x1 = from.cx, y1 = from.y, x2 = to.cx + offset, y2 = to.y + NODE_H, middle = (y1 + y2) / 2;
		var className = 'edge';
		if (!edge.tapped) className += ' untapped';
		if (edge.join_side === 'build') className += ' build';
		var path = svg('path', {
			d: 'M' + x1 + ',' + y1 + ' C' + x1 + ',' + middle + ' ' + x2 + ',' + middle + ' ' + x2 + ',' + y2,
			'class': className,
			'stroke-width': 1.5
		}, edgeLayer);
		var title = svg('title', {}, path);
		var point = path.getPointAtLength(path.getTotalLength() / 2);
		var label = svg('text', { x: point.x + 8, y: point.y + 4, 'class': 'rate' }, labelLayer);
		dag.edges.push({ edge: edge, path: path, title: title, label: label });
	});
	plan.nodes.forEach(function (node, nodeId) {
		var position = layout.positions[nodeId];
		var group = svg('g', { 'class': 'node', transform: 'translate(' + position.x + ',' + position.y + ')' }, nodeLayer);
		svg('rect', { width: NODE_W, height: NODE_H, rx: 6 }, group);
		svg('text', { x: 10, y: 18 }, group).textContent = clip(node.operator_name, 21);
		var sub = '#' + nodeId;
		if (node.estimated_cardinality != null) sub += ' \u00b7 est ' + fmtCount(node.estimated_cardinality);
		svg('text', { x: 10, y: 35, 'class': 'sub' }, group).textContent = sub;
		svg('title', {}, group).textContent = node.operator_type + ' #' + nodeId;
		var badge = svg('g', { 'class': 'badge', transform: 'translate(' + NODE_W + ',0)' }, group);
		svg('circle', { r: 11 }, badge);
		var badgeText = svg('text', { y: 3.5 }, badge);
		group.addEventListener('click', function () {
			state.selected = state.selected === nodeId ? null : nodeId;
			render();
		});
		dag.nodes.push({ group: group, badge: badge, badgeText: badgeText });
	});
	state.dag = dag;
}

function edgeCounts(frame) {
	var counts = {};
	frame.edges.forEach(function (edge) { counts[edge.edge_id] = edge; });
	return counts;
}

function updateDag(query, frame) {
	var dag = state.dag;
	if (!dag) return;
	var plan = dag.plan;
	var maxRate = query.maxRate[frame.statement_index] || 0;
	var bytes = !!query.useBytes[frame.statement_index];
	var counts = edgeCounts(frame);
	dag.edges.forEach(function (view, edgeId) {
		var description = describeEdge(plan, view.edge);
		if (!view.edge.tapped) {
			view.title.textContent = description + '\nnot tapped';
			return;
		}
		var rate = frame.rates[edgeId] || 0;
		var scaled = maxRate > 0 ? Math.log1p(rate) / Math.log1p(maxRate) : 0;
		view.path.setAttribute('stroke-width', (1.5 + 10 * scaled).toFixed(2));
		view.path.classList.toggle('flow', rate > 0);
		view.path.style.animationDuration = (1.6 - 1.3 * scaled).toFixed(2) + 's';
		view.label.textContent = rate > 0 ? (bytes ? fmtBytes(rate) + '/s' : fmtCount(rate) + ' rows/s') : '';
		var count = counts[edgeId];
		if (count) {
			description += '\n' + fmtCount(count.row_count) + ' rows, ' + fmtCount(count.chunk_count) + ' chunks';
			if (count.byte_count != null) description += ', ' + fmtBytes(count.byte_count);
		}
		view.title.textContent = description;
	});
	var match = /#(\d+) \[/.exec(frame.stage || '');
	var stageNode = match ? Number(match[1]) : -1;
	var threads = runningThreads(plan, frame);
	dag.nodes.forEach(function (view, nodeId) {
		view.group.classList.toggle('stage', nodeId === stageNode);
		view.group.classList.toggle('selected', nodeId === state.selected);
		var running = threads[nodeId] || 0;
		view.badge.style.display = running ? '' : 'none';
		view.badgeText.textContent = running + 't';
	});
}

// Threads running in each operator: the consumer of the edge each running thread last passed a chunk along
function runningThreads(plan, frame) {
	var threads = {};
	frame.threads.forEach(function (thread) {
		if (!thread.running || thread.active_edge_id == null) return;
		var edge = plan.edges[thread.active_edge_id];
		if (edge) threads[edge.consumer_node_id] = (threads[edge.consumer_node_id] || 0) + 1;
	});
	return threads;
}

function addRow(list, name, value, className) {
	list.appendChild(html('dt', name));
	list.appendChild(html('dd', value, className));
}

function renderFrame(query, frame) {
	var list = byId('frame');
	list.textContent = '';
	addRow(list, 'Stage', frame.stage || '\u2014', 'text');
	addRow(list, 'Elapsed', fmtMs(frame.elapsed_ms));
	addRow(list, 'Statement', (frame.statement_index + 1) + ' of ' + Math.max(1, query.header.statement_count));
	addRow(list, 'Progress', frame.progress_percentage == null ? '\u2014' : frame.progress_percentage.toFixed(1) + '%');
	addRow(list, 'Rows processed', fmtCount(frame.progress_rows_processed) +
	       (frame.progress_rows_total ? ' / ' + fmtCount(frame.progress_rows_total) : ''));
	addRow(list, 'CPU cores', frame.cores == null ? '\u2014' : frame.cores.toFixed(2));
	addRow(list, 'Threads running', frame.running_thread_count + ' of ' + frame.threads.length);
	addRow(list, 'File read', fmtBytes(frame.file_read_bytes));
	addRow(list, 'File written', fmtBytes(frame.file_write_bytes));
	addRow(list, 'Spilled', fmtBytes(frame.spilled_bytes));
	addRow(list, 'Buffer pool', fmtBytes(frame.buffer_pool_used_bytes));
	addRow(list, 'Temp storage', fmtBytes(frame.temp_storage_used_bytes));
	if (frame.interval_ms != null) {
		addRow(list, 'Since last frame', fmtMs(frame.interval_ms) + (frame.gap ? ' (sampling gap)' : ''),
		       frame.gap ? 'gap' : '');
	}
}

// Total of a counter over edges, null unless every one of them is tapped and counted it
function edgeTotal(edges, counts, key) {
	if (!edges.length) return null;
	var total = 0;
	for (var i = 0; i < edges.length; i++) {
		var count = counts[edges[i]];
		if (!count || count[key] == null) return null;
		total += count[key];
	}
	return total;
}

function renderOperator(frame) {
	var container = byId('operator');
	container.textContent = '';
	var dag = state.dag;
	if (!dag || state.selected == null || !dag.plan.nodes[state.selected]) {
		container.appendChild(html('div', 'Click an operator to inspect it', 'hint'));
		return;
	}
	var plan = dag.plan, nodeId = state.selected, node = plan.nodes[nodeId];
	var counts = edgeCounts(frame);
	var inputs = [], outputs = [], probe = [];
	plan.edges.forEach(function (edge, edgeId) {
		if (edge.consumer_node_id === nodeId) inputs.push(edgeId);
		if (edge.consumer_node_id === nodeId && edge.join_side === 'probe') probe.push(edgeId);
		if (edge.producer_node_id === nodeId && edge.kind === 'child') outputs.push(edgeId);
	});
	var rowsIn = edgeTotal(inputs, counts, 'row_count'), rowsOut = edgeTotal(outputs, counts, 'row_count');
	var bytesIn = edgeTotal(inputs, counts, 'byte_count'), bytesOut = edgeTotal(outputs, counts, 'byte_count');
	var list = html('dl');
	addRow(list, 'Operator', node.operator_name + ' #' + nodeId);
	addRow(list, 'Type', node.operator_type);
	addRow(list, 'Estimated rows', fmtCount(node.estimated_cardinality));
	// A join expands or filters the rows it probes, whatever it built
	var ratioOf = probe.length ? 'probe' : 'in';
	var ratioEdges = probe.length ? probe : inputs;
	addRow(list, 'Rows in', fmtCount(rowsIn));
	addRow(list, 'Rows out', fmtCount(rowsOut));
	addRow(list, 'Rows out / ' + ratioOf, fmtRatio(rowsOut, edgeTotal(ratioEdges, counts, 'row_count')));
	if (bytesIn != null || bytesOut != null) {
		addRow(list, 'Bytes in', fmtBytes(bytesIn));
		addRow(list, 'Bytes out', fmtBytes(bytesOut));
		addRow(list, 'Bytes out / ' + ratioOf, fmtRatio(bytesOut, edgeTotal(ratioEdges, counts, 'byte_count')));
	}
	addRow(list, 'Threads running', String(runningThreads(plan, frame)[nodeId] || 0));
	inputs.forEach(function (edgeId) {
		var edge = plan.edges[edgeId], count = counts[edgeId];
		var name = 'From #' + edge.producer_node_id + (edge.join_side ? ' (' + edge.join_side + ')' : '');
		addRow(list, name, edge.tapped ? fmtCount(count ? count.row_count : 0) + ' rows' : 'not tapped');
	});
	container.appendChild(list);
	var details = node.details ? Object.keys(node.details) : [];
	if (details.length) {
		var detailList = html('dl');
		detailList.style.marginTop = '8px';
		details.forEach(function (key) { addRow(detailList, key, node.details[key], 'text'); });
		container.appendChild(detailList);
	}
}

function niceStep(raw) {
	var power = Math.pow(10, Math.floor(Math.log10(raw)));
	var mantissa = raw / power;
	return (mantissa <= 1 ? 1 : mantissa <= 2 ? 2 : mantissa <= 5 ? 5 : 10) * power;
}

function hatchPattern(context) {
	var tile = document.createElement('canvas');
	tile.width = tile.height = 8;
	var tileContext = tile.getContext('2d');
	tileContext.strokeStyle = 'rgba(125, 139, 153, .55)';
	tileContext.beginPath();
	tileContext.moveTo(0, 8);
	tileContext.lineTo(8, 0);
	tileContext.moveTo(-2, 2);
	tileContext.lineTo(2, -2);
	tileContext.moveTo(6, 10);
	tileContext.lineTo(10, 6);
	tileContext.stroke();
	return context.createPattern(tile, 'repeat');
}

// Every frame holds its values over the interval since the frame before it, so that the chart left of the cursor
// shows the frame. Unknown values and sampling gaps are left out, never bridged
function drawSteps(context, frames, x, top, height, max, valueOf, color, fill) {
	var y = function (value) { return top + height - Math.min(1, value / max) * height; };
	var i, value;
	if (fill) {
		context.fillStyle = fill;
		for (i = 1; i < frames.length; i++) {
			value = frames[i].gap ? null : valueOf(frames[i]);
			if (value == null) continue;
			var left = x(frames[i - 1].elapsed_ms);
			context.fillRect(left, y(value), x(frames[i].elapsed_ms) - left, top + height - y(value));
		}
	}
	context.strokeStyle = color;
	context.lineWidth = 1.5;
	context.beginPath();
	var open = false;
	for (i = 1; i < frames.length; i++) {
		value = frames[i].gap ? null : valueOf(frames[i]);
		if (value == null) {
			open = false;
			continue;
		}
		if (open) context.lineTo(x(frames[i - 1].elapsed_ms), y(value));
		else context.moveTo(x(frames[i - 1].elapsed_ms), y(value));
		context.lineTo(x(frames[i].elapsed_ms), y(value));
		open = true;
	}
	context.stroke();
}

function chartLayout(query) {
	var sizes = window.innerHeight < COMPACT_HEIGHT ? COMPACT_CHART : CHART;
	var rows = Math.max(1, query.maxThreads);
	var rowHeight = Math.max(2, Math.min(Math.floor(sizes.heatMax / rows), Math.max(8, Math.ceil(24 / rows))));
	var layout = {
		memory: sizes.memory, cpu: sizes.cpu, spacing: sizes.spacing, rows: rows, rowHeight: rowHeight, memoryTop: 0
	};
	layout.cpuTop = layout.memory + layout.spacing;
	layout.heatTop = layout.cpuTop + layout.cpu + layout.spacing;
	layout.heat = rows * rowHeight;
	layout.axisTop = layout.heatTop + layout.heat;
	layout.height = layout.axisTop + sizes.axis;
	return layout;
}

// Memory, CPU and thread charts over the whole query, drawn once per query and size; the cursor marks the frame
function drawCharts() {
	var query = state.query, section = byId('charts');
	state.chart = null;
	if (!query || query.frames.length < 2) {
		section.hidden = true;
		return;
	}
	section.hidden = false;
	var layout = chartLayout(query);
	byId('memory-label').style.height = layout.memory + 'px';
	byId('memory-label').style.marginBottom = layout.spacing + 'px';
	byId('cpu-label').style.height = layout.cpu + 'px';
	byId('cpu-label').style.marginBottom = layout.spacing + 'px';
	byId('threads-label').style.height = Math.max(layout.heat, 34) + 'px';
	var plot = byId('plot'), canvas = byId('chart-canvas');
	var width = plot.clientWidth, height = layout.height, ratio = window.devicePixelRatio || 1;
	canvas.width = Math.round(width * ratio);
	canvas.height = Math.round(height * ratio);
	canvas.style.width = width + 'px';
	canvas.style.height = height + 'px';
	var context = canvas.getContext('2d');
	context.setTransform(ratio, 0, 0, ratio, 0, 0);
	context.font = '10.5px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace';
	var frames = query.frames, total = Math.max(frames[frames.length - 1].elapsed_ms, 1e-3);
	var x = function (ms) { return ms / total * width; };
	state.chart = { width: width, total: total };
	var areas = [[layout.memoryTop, layout.memory], [layout.cpuTop, layout.cpu], [layout.heatTop, layout.heat]];
	context.fillStyle = '#0f1419';
	areas.forEach(function (area) { context.fillRect(0, area[0], width, area[1]); });

	var peakBytes = 1;
	frames.forEach(function (frame) {
		peakBytes = Math.max(peakBytes, frame.buffer_pool_used_bytes, frame.spilled_bytes);
	});
	var maxBytes = peakBytes * 1.1;
	drawSteps(context, frames, x, layout.memoryTop, layout.memory, maxBytes,
	          function (frame) { return frame.buffer_pool_used_bytes; }, '#4fd1c5', 'rgba(79, 209, 197, .3)');
	drawSteps(context, frames, x, layout.memoryTop, layout.memory, maxBytes,
	          function (frame) { return frame.spilled_bytes > 0 ? frame.spilled_bytes : null; }, '#fc8181');

	var maxCores = Math.max(1, query.maxThreads);
	frames.forEach(function (frame) { if (frame.cores != null) maxCores = Math.max(maxCores, frame.cores); });
	maxCores *= 1.1;
	drawSteps(context, frames, x, layout.cpuTop, layout.cpu, maxCores,
	          function (frame) { return frame.cores; }, '#63b3ed', 'rgba(99, 179, 237, .3)');
	if (!query.cpuKnown) {
		context.fillStyle = '#7d8b99';
		context.textBaseline = 'middle';
		context.fillText('CPU time is not reported', 8, layout.cpuTop + layout.cpu / 2);
	}
	if (query.maxThreads) {
		var threadLine = layout.cpuTop + layout.cpu - query.maxThreads / maxCores * layout.cpu;
		context.strokeStyle = '#7d8b99';
		context.lineWidth = 1;
		context.setLineDash([4, 4]);
		context.beginPath();
		context.moveTo(0, threadLine);
		context.lineTo(width, threadLine);
		context.stroke();
		context.setLineDash([]);
	}

	var i;
	for (i = 1; i < frames.length; i++) {
		var frame = frames[i];
		if (frame.gap || !frame.use) continue;
		var left = x(frames[i - 1].elapsed_ms), cell = Math.max(0.5, x(frame.elapsed_ms) - left);
		frame.use.forEach(function (use, row) {
			if (use < 0.02) return;
			context.fillStyle = 'rgba(79, 209, 197, ' + (0.15 + 0.85 * use).toFixed(3) + ')';
			context.fillRect(left, layout.heatTop + row * layout.rowHeight, cell,
			                 layout.rowHeight - (layout.rowHeight > 3 ? 1 : 0));
		});
	}

	var hatch = hatchPattern(context);
	for (i = 1; i < frames.length; i++) {
		if (!frames[i].gap) continue;
		var gapLeft = x(frames[i - 1].elapsed_ms), gapWidth = x(frames[i].elapsed_ms) - gapLeft;
		areas.forEach(function (area) {
			context.fillStyle = '#0f1419';
			context.fillRect(gapLeft, area[0], gapWidth, area[1]);
			context.fillStyle = hatch;
			context.fillRect(gapLeft, area[0], gapWidth, area[1]);
		});
	}

	context.textBaseline = 'top';
	query.flatlines.forEach(function (flatline) {
		var left = x(flatline.startMs), right = x(flatline.endMs);
		context.fillStyle = 'rgba(246, 173, 85, .12)';
		context.fillRect(left, layout.heatTop, right - left, layout.heat);
		context.strokeStyle = '#f6ad55';
		context.lineWidth = 1;
		context.setLineDash([4, 3]);
		context.strokeRect(left + 0.5, layout.heatTop + 0.5, right - left - 1, layout.heat - 1);
		context.setLineDash([]);
		var label = 'flatline ' + fmtMs(flatline.endMs - flatline.startMs);
		var labelWidth = context.measureText(label).width;
		if (labelWidth + 10 < right - left && layout.heat >= 18) {
			context.fillStyle = '#0f1419';
			context.fillRect(left + 2, layout.heatTop + 2, labelWidth + 6, 14);
			context.fillStyle = '#f6ad55';
			context.fillText(label, left + 5, layout.heatTop + 4);
		}
	});

	context.strokeStyle = '#3a4a5c';
	context.setLineDash([2, 3]);
	for (i = 1; i < frames.length; i++) {
		if (frames[i].statement_index === frames[i - 1].statement_index) continue;
		var boundary = Math.round(x(frames[i - 1].elapsed_ms)) + 0.5;
		context.beginPath();
		context.moveTo(boundary, 0);
		context.lineTo(boundary, layout.axisTop);
		context.stroke();
	}
	context.setLineDash([]);

	var scales = [[fmtBytes(peakBytes), layout.memoryTop]];
	if (query.maxThreads) scales.push([query.maxThreads + (query.maxThreads === 1 ? ' thread' : ' threads'), layout.cpuTop]);
	scales.forEach(function (scale) {
		var scaleWidth = context.measureText(scale[0]).width;
		context.fillStyle = '#0f1419';
		context.fillRect(width - scaleWidth - 8, scale[1], scaleWidth + 8, 15);
		context.fillStyle = '#7d8b99';
		context.fillText(scale[0], width - scaleWidth - 4, scale[1] + 2);
	});

	var step = niceStep(total / Math.max(2, width / 90));
	var unit = total >= 2000 ? 1000 : 1;
	var decimals = Math.max(0, Math.ceil(-Math.log10(step / unit) - 1e-9));
	context.strokeStyle = '#3a4a5c';
	for (var tick = 0; tick <= total + 1e-9; tick += step) {
		var tickX = Math.round(x(tick)) + 0.5;
		context.beginPath();
		context.moveTo(tickX, layout.axisTop);
		context.lineTo(tickX, layout.axisTop + 4);
		context.stroke();
		var text = (tick / unit).toFixed(decimals) + (unit === 1 ? ' ms' : ' s');
		var textWidth = context.measureText(text).width;
		context.textAlign = 'left';
		context.fillText(text, Math.max(0, Math.min(width - textWidth, tickX - textWidth / 2)), layout.axisTop + 5);
	}
	byId('cursor').style.height = layout.axisTop + 'px';
}

function flatlineAt(query, index) {
	for (var i = 0; i < query.flatlines.length; i++) {
		var flatline = query.flatlines[i];
		if (index > flatline.start && index <= flatline.end) return flatline;
	}
	return null;
}

function updateCharts(query, frame) {
	if (!state.chart) return;
	byId('cursor').style.transform = 'translateX(' + (frame.elapsed_ms / state.chart.total * state.chart.width) + 'px)';
	byId('memory-value').textContent = 'pool ' + fmtBytes(frame.buffer_pool_used_bytes);
	var spill = byId('spill-value');
	spill.textContent = 'spilled ' + fmtBytes(frame.spilled_bytes);
	spill.className = frame.spilled_bytes > 0 ? 'bad' : '';
	byId('cpu-value').textContent = frame.cores == null ? '\u2014' : frame.cores.toFixed(2) + ' cores';
	byId('threads-value').textContent = frame.busy == null ? '\u2014' : frame.busy + ' of ' + frame.threads.length + ' busy';
	var flatline = flatlineAt(query, state.frame);
	byId('flatline-value').textContent = flatline ? 'flatline ' + fmtMs(flatline.endMs - flatline.startMs) : '';
}

// The frame nearest to a time
function frameAt(frames, ms) {
	var low = 0, high = frames.length - 1;
	while (low < high) {
		var middle = (low + high) >> 1;
		if (frames[middle].elapsed_ms < ms) low = middle + 1;
		else high = middle;
	}
	if (low > 0 && ms - frames[low - 1].elapsed_ms < frames[low].elapsed_ms - ms) low--;
	return low;
}

function render() {
	var query = state.query;
	if (!query || !query.frames.length || state.frame < 0) return;
	var frame = query.frames[state.frame];
	state.frameMs = frame.elapsed_ms;
	state.pinned = state.frame === query.frames.length - 1;
	// The plan of a statement may arrive after its first frames
	var plan = query.plans[frame.statement_index] || null;
	if (state.dagStatement !== frame.statement_index || state.dagPlan !== plan) {
		state.dagStatement = frame.statement_index;
		state.dagPlan = plan;
		buildDag(query, plan);
	}
	updateDag(query, frame);
	updateCharts(query, frame);
	renderFrame(query, frame);
	renderOperator(frame);
	var last = query.frames[query.frames.length - 1];
	byId('slider').value = state.frame;
	byId('time').textContent = fmtMs(frame.elapsed_ms) + ' / ' + fmtMs(last.elapsed_ms) + '  \u00b7  frame ' +
	                           (state.frame + 1) + ' of ' + query.frames.length;
	byId('stage').textContent = frame.stage || '';
	byId('stage').title = frame.stage || '';
}

function setFrame(index) {
	state.frame = Math.max(0, Math.min(index, state.query.frames.length - 1));
	render();
}

function pause() {
	state.playing = false;
	byId('play').textContent = '\u25b6';
}

function play() {
	var query = state.query;
	if (!query || query.frames.length < 2) return;
	if (state.frame >= query.frames.length - 1) setFrame(0);
	state.playing = true;
	byId('play').textContent = '\u275a\u275a';
	var startedAt = null, startElapsed = query.frames[state.frame].elapsed_ms;
	function step(now) {
		if (!state.playing || state.query !== query) return;
		// A running query streams more frames meanwhile
		var frames = query.frames;
		if (startedAt === null) startedAt = now;
		var elapsed = startElapsed + (now - startedAt) * state.speed;
		var index = state.frame;
		while (index + 1 < frames.length && frames[index + 1].elapsed_ms <= elapsed) index++;
		if (index !== state.frame) setFrame(index);
		if (index >= frames.length - 1) {
			pause();
			return;
		}
		requestAnimationFrame(step);
	}
	requestAnimationFrame(step);
}

function chip(name, value, className) {
	var element = html('span', name + ' ', 'chip' + (className ? ' ' + className : ''));
	element.appendChild(html('b', value));
	return element;
}

function isRunning(query) {
	return query.header.status === 'RUNNING';
}

// A running query lasted until its latest frame so far
function queryDuration(query) {
	var frames = query.frames;
	return isRunning(query) && frames.length ? frames[frames.length - 1].elapsed_ms : query.header.duration_ms;
}

function queryLabel(query) {
	var header = query.header;
	return (header.query_id == null ? '' : '#' + header.query_id + ' \u00b7 ') + header.status + ' \u00b7 ' +
	       fmtMs(queryDuration(query)) + ' \u00b7 ' + clip((header.query || header.query_hash).replace(/\s+/g, ' '), 60);
}

function showMessage(text) {
	var container = byId('dag');
	container.textContent = '';
	container.appendChild(html('div', text, 'empty'));
	state.dag = null;
	state.dagStatement = null;
	state.dagPlan = null;
}

function renderHeader(query) {
	var header = query.header;
	var chips = byId('chips');
	chips.textContent = '';
	chips.appendChild(chip('query', header.query_id == null ? '\u2014' : '#' + header.query_id));
	chips.appendChild(chip('status', header.status, header.status));
	chips.appendChild(chip('mode', fmtValue(header.mode)));
	chips.appendChild(chip('duration', fmtMs(queryDuration(query))));
	chips.appendChild(chip('statements', fmtValue(header.statement_count)));
	chips.appendChild(chip('frames', String(query.loaded ? query.frames.length : header.frame_count)));
	chips.appendChild(chip('sampled every', header.sample_ms == null ? '\u2014' : header.sample_ms + ' ms'));
	chips.appendChild(chip('hash', header.query_hash));
	byId('sql').hidden = header.query == null;
	byId('sql').textContent = header.query || '';
	var error = header.error || query.notice;
	byId('error').hidden = error == null;
	byId('error').textContent = error || '';
	var cancel = byId('cancel');
	cancel.hidden = !state.live || !isRunning(query) || header.query_id == null;
	cancel.disabled = !!query.cancelling;
	cancel.textContent = query.cancelling ? 'Cancelling\u2026' : 'Cancel';
}

// Plays the query back in about PLAYBACK_MS
function chooseSpeed(query) {
	var total = query.frames.length ? query.frames[query.frames.length - 1].elapsed_ms : 0;
	var speed = SPEEDS[0];
	SPEEDS.forEach(function (candidate) { if (total / candidate >= PLAYBACK_MS) speed = candidate; });
	state.speed = speed;
	byId('speed').value = String(speed);
}

// Shows the selected query as it is now, keeping the frame in view or the latest one if pinned to it
function showQuery() {
	var query = state.query;
	renderHeader(query);
	if (!query.loaded) {
		state.chart = null;
		byId('charts').hidden = true;
		showMessage(query.failed ? 'The trace could not be loaded: ' + query.failed : 'Loading the trace\u2026');
		if (!query.failed && !query.loading) loadTrace(query);
		return;
	}
	var first = state.frame < 0;
	var pinned = first ? isRunning(query) : state.pinned;
	query.prepared = false;
	prepare(query);
	var frames = query.frames;
	byId('slider').max = Math.max(0, frames.length - 1);
	if (!state.playing && (first || state.shownStatus !== query.header.status)) chooseSpeed(query);
	state.shownStatus = query.header.status;
	drawCharts();
	if (!frames.length) {
		state.frame = -1;
		byId('time').textContent = '';
		byId('stage').textContent = '';
		showMessage(isRunning(query) ? 'Waiting for the first frame\u2026' : 'This query has no frames');
		return;
	}
	if (pinned) state.frame = frames.length - 1;
	else state.frame = first ? 0 : frameAt(frames, state.frameMs);
	render();
	// The charts appear once the query has two frames, which leaves the plan less room
	if (state.fitDag) state.fitDag();
}

function selectQuery(index) {
	pause();
	state.query = state.queries[index];
	state.frame = -1;
	state.frameMs = null;
	state.selected = null;
	state.dag = null;
	state.dagStatement = null;
	state.dagPlan = null;
	byId('dag').textContent = '';
	byId('query').value = String(index);
	showQuery();
}

function updateSelect() {
	var select = byId('query');
	select.textContent = '';
	state.queries.forEach(function (query, index) {
		query.option = html('option', queryLabel(query));
		query.option.value = String(index);
		select.appendChild(query.option);
	});
	select.hidden = state.queries.length < 2;
	if (state.query) select.value = String(state.queries.indexOf(state.query));
	byId('controls').hidden = !state.queries.length;
}

// Queries are kept in the order of their ids, the newest last
function addQuery(query) {
	var id = query.header.query_id, index = state.queries.length;
	while (index > 0 && state.queries[index - 1].header.query_id > id) index--;
	state.queries.splice(index, 0, query);
	if (id != null) state.byId[id] = query;
	updateSelect();
	if (state.follow && state.queries[state.queries.length - 1] !== state.query) selectQuery(state.queries.length - 1);
}

function queryChanged(query) {
	if (query.option) query.option.textContent = queryLabel(query);
	if (query === state.query) showQuery();
}

function planCount(header) {
	return header.plans ? header.plans.length : -1;
}

// Halves the frames kept, as the server does with its history once a query has too many
function thinFrames(query) {
	var frames = query.frames;
	if (frames.length <= LIVE_MAX_FRAMES) return;
	var kept = frames.filter(function (frame, index) { return index % 2 === 0; });
	if (kept[kept.length - 1] !== frames[frames.length - 1]) kept.push(frames[frames.length - 1]);
	query.frames = kept;
	query.thinning = (query.thinning || 1) * 2;
}

// Takes the trace the server sent of a query: once the query ended it replaces what was streamed, while it runs it
// holds the frames sampled before the stream announced the query
function mergeTrace(query, trace) {
	var ended = trace.header.status !== 'RUNNING';
	if (ended || planCount(trace.header) >= planCount(query.header)) query.header = trace.header;
	if (ended) {
		query.frames = trace.frames;
		query.thinning = 1;
	} else {
		var last = trace.frames.length ? trace.frames[trace.frames.length - 1].elapsed_ms : -1;
		query.frames = trace.frames.concat(query.frames.filter(function (frame) { return frame.elapsed_ms > last; }));
		thinFrames(query);
	}
	query.loaded = true;
}

// Fetches the trace of a query. Only the latest request of a query counts, so that an older one answering last
// cannot undo it
function loadTrace(query) {
	var request = query.request = (query.request || 0) + 1;
	query.loading = true;
	fetch('api/queries/' + query.header.query_id).then(function (response) {
		if (!response.ok) throw new Error('HTTP ' + response.status);
		return response.text();
	}).then(function (text) {
		if (request !== query.request) return;
		query.loading = false;
		var trace = parseTrace(text)[0];
		if (!trace) throw new Error('the trace is empty');
		mergeTrace(query, trace);
		queryChanged(query);
	}).catch(function (error) {
		if (request !== query.request) return;
		query.loading = false;
		if (!query.loaded) {
			query.failed = error.message;
			queryChanged(query);
		}
	});
}

function cancelQuery() {
	var query = state.query;
	if (!query || !isRunning(query)) return;
	query.cancelling = true;
	query.notice = null;
	renderHeader(query);
	fetch('api/queries/' + query.header.query_id + '/cancel', { method: 'POST' }).then(function (response) {
		if (response.ok) return;
		return response.json().then(function (body) {
			throw new Error(body.error || 'HTTP ' + response.status);
		}, function () {
			throw new Error('HTTP ' + response.status);
		});
	}).catch(function (error) {
		query.cancelling = false;
		query.notice = 'The query could not be cancelled: ' + error.message;
		if (query === state.query) renderHeader(query);
	});
}

// A query announced by the event stream, when it starts, when a statement of it is planned, and again to a stream
// that reconnects. Its trace holds the frames sampled before
function onQueryEvent(header) {
	if (header.query_id == null) return;
	var query = state.byId[header.query_id];
	if (!query) {
		query = { header: header, frames: [], loaded: true };
		addQuery(query);
	} else if (!isRunning(query)) {
		return;
	} else if (planCount(header) >= planCount(query.header)) {
		query.header = header;
		query.loaded = true;
		query.failed = null;
		queryChanged(query);
	}
	loadTrace(query);
}

function onFrameEvent(frame) {
	var query = state.byId[frame.query_id];
	if (!query || !isRunning(query)) return;
	var frames = query.frames;
	if (frames.length && frame.elapsed_ms <= frames[frames.length - 1].elapsed_ms) return;
	frame.streamed = true;
	frames.push(frame);
	thinFrames(query);
	queryChanged(query);
}

function onEndEvent(end) {
	var query = state.byId[end.query_id];
	if (!query) return;
	// Drops the traces still on their way, which would show the query running again
	query.request = (query.request || 0) + 1;
	query.loading = false;
	query.cancelling = false;
	query.header.status = end.status || 'ENDED';
	if (end.duration_ms != null) query.header.duration_ms = end.duration_ms;
	if (end.error != null) query.header.error = end.error;
	if (end.status) loadTrace(query);
	queryChanged(query);
}

// Lists the queries that ended while no stream was open: those not seen yet are loaded once selected
function syncQueries() {
	fetch('api/queries').then(function (response) {
		return response.json();
	}).then(function (summaries) {
		summaries.reverse().forEach(function (summary) {
			if (summary.query_id == null) return;
			var query = state.byId[summary.query_id];
			if (!query) {
				addQuery({ header: summary, frames: [], loaded: false });
			} else if (isRunning(query) && summary.status !== 'RUNNING') {
				onEndEvent({ query_id: summary.query_id, status: summary.status, duration_ms: summary.duration_ms });
			}
		});
	}).catch(function () {});
}

function setLive(status) {
	var indicator = byId('live');
	indicator.hidden = false;
	indicator.textContent = '';
	indicator.appendChild(chip('live', status, status === 'connected' ? 'connected' : 'offline'));
}

function listen(source, type, handler) {
	source.addEventListener(type, function (event) {
		var data;
		try {
			data = JSON.parse(event.data);
		} catch (error) {
			return;
		}
		handler(data);
	});
}

// EventSource reconnects by itself once the stream breaks, but not after the server refused it
function connect() {
	setLive('connecting');
	var source = new EventSource('api/events');
	source.addEventListener('open', function () {
		setLive('connected');
		syncQueries();
	});
	source.addEventListener('error', function () {
		if (source.readyState === EventSource.CLOSED) {
			setLive('disconnected');
			setTimeout(connect, RECONNECT_MS);
		} else {
			setLive('reconnecting');
		}
	});
	listen(source, 'query', onQueryEvent);
	listen(source, 'frame', onFrameEvent);
	listen(source, 'end', onEndEvent);
}

// The page streams the queries as they run when the dashboard of start_query_flow_ui() serves it. A page saved to a
// file has no server, and one served elsewhere has no API
function startLive() {
	if (!/^https?:$/.test(location.protocol) || !window.fetch || !window.EventSource) return;
	fetch('api/queries').then(function (response) {
		var type = response.headers.get('Content-Type') || '';
		if (!response.ok || type.indexOf('application/json') !== 0) return;
		state.live = true;
		if (!state.queries.length) showMessage('Waiting for a query: queries run with query_flow_mode set show up here');
		byId('cancel').addEventListener('click', cancelQuery);
		connect();
	}).catch(function () {});
}

function init() {
	var queries;
	try {
		queries = parseTrace(byId('query-flow-trace').textContent);
	} catch (error) {
		byId('dag').appendChild(html('div', 'The trace could not be read: ' + error.message, 'empty'));
		return;
	}
	var speed = byId('speed');
	SPEEDS.forEach(function (value) {
		var option = html('option', value + '\u00d7');
		option.value = String(value);
		speed.appendChild(option);
	});
	speed.addEventListener('change', function () {
		state.speed = Number(speed.value);
		if (state.playing) {
			pause();
			play();
		}
	});
	var select = byId('query');
	select.addEventListener('change', function () {
		var index = Number(select.value);
		state.follow = index === state.queries.length - 1;
		selectQuery(index);
	});
	byId('play').addEventListener('click', function () { if (state.playing) pause(); else play(); });
	window.addEventListener('resize', function () {
		if (!state.query || !state.query.loaded) return;
		drawCharts();
		if (state.fitDag) state.fitDag();
		render();
	});
	var plot = byId('plot');
	var seek = function (event) {
		if (!state.chart) return;
		var ms = (event.clientX - plot.getBoundingClientRect().left) / state.chart.width * state.chart.total;
		pause();
		setFrame(frameAt(state.query.frames, ms));
	};
	plot.addEventListener('pointerdown', function (event) {
		plot.setPointerCapture(event.pointerId);
		seek(event);
	});
	plot.addEventListener('pointermove', function (event) {
		if (plot.hasPointerCapture(event.pointerId)) seek(event);
	});
	byId('slider').addEventListener('input', function (event) {
		pause();
		setFrame(Number(event.target.value));
	});
	document.addEventListener('keydown', function (event) {
		if (!state.query || event.target.tagName === 'SELECT') return;
		if (event.key === ' ') {
			event.preventDefault();
			if (state.playing) pause(); else play();
		} else if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
			event.preventDefault();
			pause();
			setFrame(state.frame + (event.key === 'ArrowLeft' ? -1 : 1));
		}
	});
	queries.forEach(function (query) {
		query.loaded = true;
		state.queries.push(query);
		if (query.header.query_id != null) state.byId[query.header.query_id] = query;
	});
	updateSelect();
	if (state.queries.length) selectQuery(state.queries.length - 1);
	else showMessage('The trace holds no query');
	startLive();
}

init();
})();
