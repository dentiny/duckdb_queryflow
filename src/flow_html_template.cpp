#include "flow_html_exporter.hpp"

#include "duckdb/common/serializer/write_stream.hpp"

#include <cstring>

namespace duckdb {

namespace {

// The replay page, split into literals short enough for every compiler. The trace lines go between HEAD and TAIL,
// inside the script element with the id FlowHtmlExporter::TRACE_ELEMENT_ID, which the page script reads on load.
// The page loads no external resource
// clang-format off
const char *const HEAD[] = {
R"QF(<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>DuckDB Query Flow</title>
<style>
:root {
	--bg: #0f1419;
	--panel: #161d26;
	--border: #263241;
	--text: #d7e0ea;
	--muted: #7d8b99;
	--accent: #4fd1c5;
	--build: #b794f4;
	--stage: #f6ad55;
	--bad: #fc8181;
	--cpu: #63b3ed;
	--good: #68d391;
	--mono: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}
* { box-sizing: border-box; }
[hidden] { display: none !important; }
html, body { margin: 0; height: 100%; }
body {
	background: var(--bg); color: var(--text); display: flex; flex-direction: column;
	font: 13px/1.4 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
}
header {
	display: flex; flex-wrap: wrap; align-items: center; gap: 6px 10px; padding: 10px 16px;
	background: var(--panel); border-bottom: 1px solid var(--border);
}
header h1 { font-size: 15px; font-weight: 600; margin: 0 8px 0 0; }
.chip { padding: 1px 8px; border: 1px solid var(--border); border-radius: 10px; color: var(--muted); white-space: nowrap; }
.chip b { color: var(--text); font-weight: 500; font-family: var(--mono); }
.chip.SUCCEEDED b { color: var(--good); }
.chip.FAILED b, .chip.CANCELLED b { color: var(--bad); }
select, button {
	background: var(--bg); color: var(--text); border: 1px solid var(--border); border-radius: 4px;
	padding: 3px 6px; font: inherit;
}
select { max-width: 420px; }
button { cursor: pointer; min-width: 36px; }
button:hover, select:hover { border-color: var(--muted); }
#sql {
	margin: 0; padding: 8px 16px; max-height: 7.5em; overflow: auto; white-space: pre-wrap;
	color: #a9b7c6; font-family: var(--mono); border-bottom: 1px solid var(--border);
}
#error { padding: 6px 16px; color: var(--bad); border-bottom: 1px solid var(--border); white-space: pre-wrap; }
main { flex: 1; display: flex; min-height: 0; }
#dag { flex: 1; min-width: 0; overflow: hidden; display: flex; align-items: center; justify-content: center; }
#dag svg { display: block; flex: none; }
.empty { padding: 48px; color: var(--muted); text-align: center; }
aside {
	width: 320px; flex: none; overflow: auto; padding: 10px 14px;
	background: var(--panel); border-left: 1px solid var(--border);
}
aside h2 {
	font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: .06em;
	color: var(--muted); margin: 16px 0 6px;
}
aside h2:first-child { margin-top: 0; }
dl { display: grid; grid-template-columns: auto 1fr; gap: 3px 12px; margin: 0; }
dt { color: var(--muted); }
dd { margin: 0; text-align: right; font-family: var(--mono); overflow-wrap: anywhere; }
dd.text { text-align: left; white-space: pre-wrap; }
.hint { color: var(--muted); }
.gap { color: var(--stage); }
.legend { display: grid; grid-template-columns: 28px 1fr; gap: 4px 8px; align-items: center; color: var(--muted); }
.legend svg { display: block; }
footer {
	display: flex; align-items: center; gap: 10px; padding: 8px 16px;
	background: var(--panel); border-top: 1px solid var(--border);
}
footer input[type=range] { flex: 1; accent-color: var(--accent); }
#time { font-family: var(--mono); white-space: nowrap; }
#stage { width: 300px; color: var(--stage); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.node { cursor: pointer; }
.node rect { fill: #1c2633; stroke: #3a4a5c; stroke-width: 1.2; }
.node text { fill: var(--text); font-size: 12px; }
.node text.sub { fill: var(--muted); font-size: 10.5px; font-family: var(--mono); }
.node.stage rect { fill: #2a2418; stroke: var(--stage); stroke-width: 2.5; }
.node.selected rect { stroke: #fff; stroke-width: 2; }
.badge circle { fill: var(--stage); }
.badge text { fill: #111; font-size: 10px; font-weight: 700; text-anchor: middle; }
.edge { fill: none; stroke: var(--accent); stroke-linecap: round; opacity: .85; }
.edge.build { stroke: var(--build); }
.edge.untapped { stroke: #3a4a5c; stroke-dasharray: 3 4; }
.edge.flow { stroke-dasharray: 10 6; animation: flow 1s linear infinite; }
@keyframes flow { to { stroke-dashoffset: -16; } }
.rate { fill: var(--muted); font-size: 10.5px; font-family: var(--mono); paint-order: stroke; stroke: var(--bg); stroke-width: 4px; }
#charts { display: flex; flex: none; padding: 8px 16px 0; background: var(--panel); border-top: 1px solid var(--border); }
#chart-labels { width: 170px; flex: none; }
.chart-label { display: flex; flex-direction: column; justify-content: center; overflow: hidden; font-size: 12px; line-height: 1.25; }
.chart-label b {
	font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: .06em; color: var(--muted);
}
.chart-label span { font-family: var(--mono); white-space: nowrap; }
.chart-label .bad { color: var(--bad); }
#plot { flex: 1; min-width: 0; position: relative; cursor: crosshair; touch-action: none; }
#plot canvas { display: block; }
#cursor { position: absolute; top: 0; left: 0; width: 1px; background: #fff; pointer-events: none; }
</style>
</head>
<body>
<header>
	<h1>DuckDB Query Flow</h1>
	<select id="query" title="Query" hidden></select>
	<span id="chips"></span>
</header>
<pre id="sql" hidden></pre>
<div id="error" hidden></div>
<main>
	<div id="dag"></div>
	<aside>
		<h2>Frame</h2>
		<dl id="frame"></dl>
		<h2>Operator</h2>
		<div id="operator"></div>
		<h2>Legend</h2>
		<div class="legend">
			<svg width="28" height="10"><line x1="2" y1="5" x2="26" y2="5" stroke="#4fd1c5" stroke-width="6" stroke-linecap="round"/></svg>
			<span>Edge width: throughput, on a log scale (bytes/s when bytes are tracked, rows/s otherwise)</span>
			<svg width="28" height="10"><line x1="2" y1="5" x2="26" y2="5" stroke="#b794f4" stroke-width="3" stroke-linecap="round"/></svg>
			<span>Build side of a join</span>
			<svg width="28" height="10"><line x1="2" y1="5" x2="26" y2="5" stroke="#3a4a5c" stroke-width="2" stroke-dasharray="3 4"/></svg>
			<span>Edge without a tap</span>
			<svg width="28" height="14"><rect x="2" y="1" width="24" height="12" rx="3" fill="#2a2418" stroke="#f6ad55" stroke-width="2"/></svg>
			<span>Operator named by the stage; the badge counts the threads running in it</span>
			<svg width="28" height="12"><rect x="2" y="2" width="24" height="10" fill="#4fd1c5" fill-opacity=".35"/><line x1="2" y1="2" x2="26" y2="2" stroke="#4fd1c5" stroke-width="1.5"/></svg>
			<span>Buffer pool in use</span>
			<svg width="28" height="10"><line x1="2" y1="5" x2="26" y2="5" stroke="#fc8181" stroke-width="1.5"/></svg>
			<span>Bytes spilled since the statement began</span>
			<svg width="28" height="12"><rect x="2" y="2" width="24" height="10" fill="#63b3ed" fill-opacity=".35"/><line x1="2" y1="2" x2="26" y2="2" stroke="#63b3ed" stroke-width="1.5"/></svg>
			<span>CPU cores spent on the query; the dashed line is its thread count</span>
			<svg width="28" height="12"><rect x="2" y="2" width="8" height="10" fill="#4fd1c5" fill-opacity=".15"/><rect x="10" y="2" width="8" height="10" fill="#4fd1c5" fill-opacity=".55"/><rect x="18" y="2" width="8" height="10" fill="#4fd1c5"/></svg>
			<span>CPU of a thread, from idle to a full core</span>
			<svg width="28" height="12"><rect x="2.5" y="1.5" width="23" height="9" fill="#f6ad55" fill-opacity=".12" stroke="#f6ad55" stroke-dasharray="3 2"/></svg>
			<span>Flatline: at most one thread busy for a while</span>
			<svg width="28" height="12"><path d="M2,12 L12,2 M10,12 L20,2 M18,12 L28,2" stroke="#7d8b99" stroke-width="1"/></svg>
			<span>Sampling gap: frames further apart than 1.5 sample periods, never interpolated</span>
		</div>
	</aside>
</main>
<section id="charts" hidden>
	<div id="chart-labels">
		<div class="chart-label" id="memory-label">
			<b>Memory</b><span id="memory-value"></span><span id="spill-value"></span>
		</div>
		<div class="chart-label" id="cpu-label"><b>CPU</b><span id="cpu-value"></span></div>
		<div class="chart-label" id="threads-label" title="A thread is busy when it spent at least half a core on the query">
			<b>Threads</b><span id="threads-value"></span><span id="flatline-value" class="gap"></span>
		</div>
	</div>
	<div id="plot"><canvas id="chart-canvas"></canvas><div id="cursor"></div></div>
</section>
<footer id="controls" hidden>
	<button id="play" title="Play / pause (space)">&#9654;</button>
	<select id="speed" title="Playback speed"></select>
	<input id="slider" type="range" min="0" max="0" value="0" title="Frame (left / right arrows)">
	<span id="time"></span>
	<span id="stage"></span>
</footer>
<script type="application/x-ndjson" id="query-flow-trace">
)QF",
};

const char *const TAIL[] = {
R"QF(</script>
<script>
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

// Queries of the trace, each a query line and its frame lines
function parseTrace() {
	var queries = [];
	var current = null;
	var lines = byId('query-flow-trace').textContent.split('\n');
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
	for (var i = 0; i < frames.length; i++) {
		var frame = frames[i];
		var before = i > 0 ? frames[i - 1] : null;
		var ms = before ? frame.elapsed_ms - before.elapsed_ms : 0;
		frame.cores = before && ms > 0 ? Math.max(0, frame.cpu_time_ns - before.cpu_time_ns) / 1e6 / ms : null;
		frame.gap = before != null && ms > 1.5 * query.header.sample_ms;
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

var state = {
	queries: [], query: null, frame: 0, dag: null, dagStatement: null, selected: null, playing: false, speed: 1,
	fitDag: null, chart: null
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
)QF",
R"QF(	return counts;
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
)QF",
R"QF(			context.fillStyle = 'rgba(79, 209, 197, ' + (0.15 + 0.85 * use).toFixed(3) + ')';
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
	if (!query || !query.frames.length) return;
	var frame = query.frames[state.frame];
	if (state.dagStatement !== frame.statement_index) {
		state.dagStatement = frame.statement_index;
		buildDag(query, query.plans[frame.statement_index]);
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
	var frames = state.query.frames;
	if (frames.length < 2) return;
	if (state.frame >= frames.length - 1) setFrame(0);
	state.playing = true;
	byId('play').textContent = '\u275a\u275a';
	var startedAt = null, startElapsed = frames[state.frame].elapsed_ms;
	function step(now) {
		if (!state.playing) return;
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

function selectQuery(index) {
	pause();
	var query = state.queries[index];
	prepare(query);
	state.query = query;
	state.frame = 0;
	state.selected = null;
	state.dag = null;
	state.dagStatement = null;
	byId('dag').textContent = '';
	var header = query.header;
	var chips = byId('chips');
	chips.textContent = '';
	chips.appendChild(chip('query', header.query_id == null ? '\u2014' : '#' + header.query_id));
	chips.appendChild(chip('status', header.status, header.status));
	chips.appendChild(chip('mode', header.mode));
	chips.appendChild(chip('duration', fmtMs(header.duration_ms)));
	chips.appendChild(chip('statements', String(header.statement_count)));
	chips.appendChild(chip('frames', String(header.frame_count)));
	chips.appendChild(chip('sampled every', header.sample_ms + ' ms'));
	chips.appendChild(chip('hash', header.query_hash));
	byId('sql').hidden = header.query == null;
	byId('sql').textContent = header.query || '';
	byId('error').hidden = header.error == null;
	byId('error').textContent = header.error || '';
	var slider = byId('slider');
	slider.max = Math.max(0, query.frames.length - 1);
	var total = query.frames.length ? query.frames[query.frames.length - 1].elapsed_ms : 0;
	var speed = SPEEDS[0];
	SPEEDS.forEach(function (candidate) { if (total / candidate >= PLAYBACK_MS) speed = candidate; });
	state.speed = speed;
	byId('speed').value = String(speed);
	drawCharts();
	if (!query.frames.length) {
		byId('dag').appendChild(html('div', 'This query has no frames', 'empty'));
		return;
	}
	render();
}

function init() {
	try {
		state.queries = parseTrace();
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
	if (!state.queries.length) {
		byId('dag').appendChild(html('div', 'The trace holds no query', 'empty'));
		return;
	}
	byId('controls').hidden = false;
	var select = byId('query');
	state.queries.forEach(function (query, index) {
		var header = query.header;
		var label = (header.query_id == null ? '' : '#' + header.query_id + ' \u00b7 ') + header.status + ' \u00b7 ' +
		            fmtMs(header.duration_ms) + ' \u00b7 ' + clip((header.query || header.query_hash).replace(/\s+/g, ' '), 60);
		var option = html('option', label);
		option.value = String(index);
		select.appendChild(option);
	});
	select.hidden = state.queries.length < 2;
	select.addEventListener('change', function () { selectQuery(Number(select.value)); });
	byId('play').addEventListener('click', function () { if (state.playing) pause(); else play(); });
	window.addEventListener('resize', function () {
		drawCharts();
		if (state.fitDag) state.fitDag();
		if (state.query && state.query.frames.length) render();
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
	select.value = String(state.queries.length - 1);
	selectQuery(state.queries.length - 1);
}

init();
})();
</script>
</body>
</html>
)QF",
};
// clang-format on

template <idx_t N>
void WriteParts(WriteStream &out, const char *const (&parts)[N]) {
	for (auto part : parts) {
		out.WriteData(const_data_ptr_cast(part), strlen(part));
	}
}

} // namespace

void FlowHtmlTemplate::WriteHead(WriteStream &out) {
	WriteParts(out, HEAD);
}

void FlowHtmlTemplate::WriteTail(WriteStream &out) {
	WriteParts(out, TAIL);
}

} // namespace duckdb
