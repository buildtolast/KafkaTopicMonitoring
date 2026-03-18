/* ── Shared utilities ── */

/* ── Dynamic topic color palette ── */
var TOPIC_PALETTE = [
  '#f59e0b', '#a78bfa', '#34d399', '#38bdf8', '#fb923c',
  '#f472b6', '#22d3ee', '#a3e635', '#e879f9', '#facc15',
  '#2dd4bf', '#818cf8', '#fb7185', '#4ade80', '#c084fc'
];
var TOPIC_BG_PALETTE = [
  '#2a1a00', '#1a1530', '#05200f', '#0a1828', '#2a1200',
  '#2a0a1e', '#0a2028', '#1a2200', '#200a28', '#2a2200',
  '#052820', '#141830', '#2a0a14', '#0a2810', '#1a0a28'
];

var _topicColorMap = {};
var _topicColorIndex = 0;

function topicColor(topicId) {
  if (!_topicColorMap[topicId]) {
    _topicColorMap[topicId] = {
      color: TOPIC_PALETTE[_topicColorIndex % TOPIC_PALETTE.length],
      bg: TOPIC_BG_PALETTE[_topicColorIndex % TOPIC_BG_PALETTE.length]
    };
    _topicColorIndex++;
  }
  return _topicColorMap[topicId].color;
}

function topicBg(topicId) {
  topicColor(topicId); // ensure mapped
  return _topicColorMap[topicId].bg;
}

function resetTopicColors() {
  _topicColorMap = {};
  _topicColorIndex = 0;
}

function assignTopicColors(topics) {
  resetTopicColors();
  for (var i = 0; i < topics.length; i++) {
    topicColor(topics[i].id || topics[i]);
  }
}

/* ── Rate formatting ── */
function formatRate(n) {
  if (n == null) return '0/s';
  if (n >= 1000000) return (n / 1000000).toFixed(1) + 'M/s';
  if (n >= 1000) return (n / 1000).toFixed(1) + 'k/s';
  return Math.round(n) + '/s';
}

function formatRateShort(n) {
  if (n == null) return '0';
  if (n >= 1000000) return (n / 1000000).toFixed(1) + 'M';
  if (n >= 1000) return (n / 1000).toFixed(1) + 'k';
  return String(Math.round(n));
}

function formatBytes(n) {
  if (n == null) return '0 B/s';
  if (n >= 1073741824) return (n / 1073741824).toFixed(1) + ' GB/s';
  if (n >= 1048576) return (n / 1048576).toFixed(1) + ' MB/s';
  if (n >= 1024) return (n / 1024).toFixed(1) + ' KB/s';
  return Math.round(n) + ' B/s';
}

function formatNumber(n) {
  if (n == null) return '0';
  return n.toLocaleString();
}

/* ── Lag colors ── */
function lagColor(lag) {
  if (lag == null || lag === 0) return '#4ade80';
  if (lag > 1000) return '#fca5a5';
  if (lag > 50) return '#fbbf24';
  return '#4ade80';
}

function lagBg(lag) {
  if (lag == null || lag === 0) return '#052e16';
  if (lag > 1000) return '#450a0a';
  if (lag > 50) return '#422006';
  return '#052e16';
}

function lagClass(lag) {
  if (lag == null || lag === 0) return 'ok';
  if (lag > 1000) return 'crit';
  if (lag > 50) return 'warn';
  return 'ok';
}

function lagText(lag) {
  if (lag == null) return 'lag 0';
  if (lag > 999) return 'lag ' + (lag / 1000).toFixed(1) + 'k';
  return 'lag ' + lag;
}

/* ── Role colors ── */
function roleColor(node) {
  var meta = node.metadata || {};
  if (meta.auto_detected) return '#d97706';
  var produces = false, consumes = false;
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].source === node.id && edges[i].direction === 'produce') produces = true;
    if (edges[i].target === node.id && edges[i].direction === 'consume') consumes = true;
  }
  if (produces && consumes) return '#8b5cf6';
  if (produces) return '#3b82f6';
  return '#10b981';
}

function roleLabel(node) {
  var meta = node.metadata || {};
  if (meta.auto_detected) return 'P';
  var produces = false, consumes = false;
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].source === node.id && edges[i].direction === 'produce') produces = true;
    if (edges[i].target === node.id && edges[i].direction === 'consume') consumes = true;
  }
  if (produces && consumes) return 'P+C';
  if (produces) return 'P';
  return 'C';
}

function roleCssClass(node) {
  var label = roleLabel(node);
  if (label === 'P+C') return 'role-both';
  if (label === 'P') return 'role-producer';
  return 'role-consumer';
}

function roleFullLabel(node) {
  var meta = node.metadata || {};
  if (meta.auto_detected) return 'Unknown Producer';
  var label = roleLabel(node);
  if (label === 'P+C') return 'Producer + Consumer';
  if (label === 'P') return 'Producer';
  return 'Consumer';
}

/* ── DOM helpers ── */
function el(tag, attrs, children) {
  var e = document.createElement(tag);
  if (attrs) {
    for (var k in attrs) {
      if (k === 'className') e.className = attrs[k];
      else if (k === 'textContent') e.textContent = attrs[k];
      else if (k === 'innerHTML') e.innerHTML = attrs[k];
      else if (k.indexOf('on') === 0) e.addEventListener(k.slice(2).toLowerCase(), attrs[k]);
      else if (k === 'style' && typeof attrs[k] === 'object') {
        for (var s in attrs[k]) e.style[s] = attrs[k][s];
      }
      else e.setAttribute(k, attrs[k]);
    }
  }
  if (children) {
    if (typeof children === 'string') e.textContent = children;
    else if (Array.isArray(children)) {
      for (var i = 0; i < children.length; i++) {
        if (children[i]) e.appendChild(typeof children[i] === 'string' ? document.createTextNode(children[i]) : children[i]);
      }
    } else {
      e.appendChild(typeof children === 'string' ? document.createTextNode(children) : children);
    }
  }
  return e;
}

function svgEl(tag, attrs) {
  var e = document.createElementNS('http://www.w3.org/2000/svg', tag);
  if (attrs) {
    for (var k in attrs) e.setAttribute(k, attrs[k]);
  }
  return e;
}

function svgText(x, y, str, attrs) {
  var t = svgEl('text', Object.assign({ x: x, y: y }, attrs || {}));
  t.textContent = str;
  return t;
}

/* ── Compute node metrics from edges ── */
function computeProduceRate(node) {
  var total = 0;
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].source === node.id && edges[i].direction === 'produce') {
      total += (edges[i].metrics && edges[i].metrics.messages_per_sec) || 0;
    }
  }
  return total;
}

function computeConsumeRate(node) {
  var total = 0;
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].target === node.id && edges[i].direction === 'consume') {
      total += (edges[i].metrics && edges[i].metrics.messages_per_sec) || 0;
    }
  }
  return total;
}

function computeTotalLag(node) {
  var total = 0;
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].target === node.id && edges[i].direction === 'consume' && edges[i].metrics && edges[i].metrics.lag != null) {
      total += edges[i].metrics.lag;
    }
  }
  return total;
}

function computeTopicInRate(topicNode) {
  var total = 0;
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].target === topicNode.id && edges[i].direction === 'produce') {
      total += (edges[i].metrics && edges[i].metrics.messages_per_sec) || 0;
    }
  }
  return total;
}

function getProducersForTopic(topicId) {
  var result = [];
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].target === topicId && edges[i].direction === 'produce') {
      result.push(edges[i]);
    }
  }
  return result;
}

function getConsumersForTopic(topicId) {
  var result = [];
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].source === topicId && edges[i].direction === 'consume') {
      result.push(edges[i]);
    }
  }
  return result;
}

function getProducedTopics(appId) {
  var result = [];
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].source === appId && edges[i].direction === 'produce') {
      result.push(edges[i]);
    }
  }
  return result;
}

function getConsumedTopics(appId) {
  var result = [];
  var edges = State.topology.edges;
  for (var i = 0; i < edges.length; i++) {
    if (edges[i].target === appId && edges[i].direction === 'consume') {
      result.push(edges[i]);
    }
  }
  return result;
}

/* ── Loading progress screen (shown when topology is empty) ── */
function buildLoadingScreen() {
  var status = State.collectorStatus;
  var warnings = State.collectorWarnings || [];

  var wrapper = el('div', { className: 'loading-screen' });

  // Logo
  var logo = el('div', { className: 'loading-logo' });
  logo.innerHTML = 'KafkaWorkflow <span>Topology</span>';
  wrapper.appendChild(logo);

  // Status message
  var msg = el('div', { className: 'loading-message' });
  if (status) {
    msg.textContent = status.message;
  } else if (!State.connected) {
    msg.textContent = 'Connecting to server\u2026';
  } else {
    msg.textContent = 'Waiting for topology data\u2026';
  }
  wrapper.appendChild(msg);

  // Detail (sub-step progress like "42/120 topics")
  if (status && status.detail) {
    wrapper.appendChild(el('div', { className: 'loading-detail' }, status.detail));
  }

  // Progress bar — compute % from detail "N/M topics" if available,
  // otherwise fall back to step/total_steps
  if (status && status.total_steps > 0) {
    var pct = 0;
    var detailPct = parseDetailPercent(status.detail);
    if (detailPct >= 0) {
      // Weight: each step contributes (100 / total_steps)% — within the
      // current step, sub-progress fills that slice proportionally
      var stepWeight = 100 / status.total_steps;
      var completedSteps = status.step - 1; // steps fully done
      pct = Math.round(completedSteps * stepWeight + detailPct * stepWeight / 100);
    } else {
      pct = Math.round((status.step / status.total_steps) * 100);
    }
    pct = Math.min(pct, 100);

    var barOuter = el('div', { className: 'loading-bar' });
    var barInner = el('div', { className: 'loading-bar-fill' });
    barInner.style.width = pct + '%';
    barOuter.appendChild(barInner);
    wrapper.appendChild(barOuter);

    var stepLabel = el('div', { className: 'loading-step' },
      pct + '% \u2014 Step ' + status.step + ' of ' + status.total_steps);
    wrapper.appendChild(stepLabel);
  } else {
    // Indeterminate spinner dots when no step info available
    var dots = el('div', { className: 'loading-dots' });
    for (var d = 0; d < 3; d++) {
      var dot = el('div', { className: 'loading-dot' });
      dot.style.animationDelay = (d * 0.2) + 's';
      dots.appendChild(dot);
    }
    wrapper.appendChild(dots);
  }

  // Warnings (e.g. auth failures)
  if (warnings.length > 0) {
    var warnBox = el('div', { className: 'loading-warnings' });
    for (var w = 0; w < warnings.length; w++) {
      warnBox.appendChild(el('div', {}, '\u26A0 ' + warnings[w]));
    }
    wrapper.appendChild(warnBox);
  }

  return wrapper;
}

/* Parse "42/120 topics" detail string into 0-100 percent, or -1 if unparseable */
function parseDetailPercent(detail) {
  if (!detail) return -1;
  var m = detail.match(/^(\d+)\s*\/\s*(\d+)/);
  if (!m) return -1;
  var done = parseInt(m[1], 10);
  var total = parseInt(m[2], 10);
  if (total <= 0) return -1;
  return Math.round((done / total) * 100);
}
