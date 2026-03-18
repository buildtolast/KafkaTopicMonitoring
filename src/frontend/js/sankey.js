/* ── Sankey Flow renderer ── */

var Sankey = (function() {
  // Design-time reference width — all spatial constants are relative to this.
  // At runtime, the viewBox scales to the container's actual pixel width so
  // that 1 SVG unit ≈ 1 CSS pixel, keeping fonts crisp and screen-appropriate.
  var REF_W = 1050;

  // Strip node-ID prefix for display labels
  function stripPrefix(id) {
    if (id.indexOf('topic:') === 0) return id.substring(6);
    if (id.indexOf('app:') === 0) return id.substring(4);
    return id;
  }

  // Truncate text to fit within maxPx at given fontSize
  function truncSvg(str, maxPx, fontSize) {
    var charW = fontSize * 0.62;
    var maxChars = Math.floor(maxPx / charW);
    if (str.length <= maxChars) return str;
    if (maxChars <= 2) return str.charAt(0) + '\u2026';
    return str.substring(0, maxChars - 1) + '\u2026';
  }

  // Estimate SVG text width (px) for a string at a given fontSize
  function measureTextW(str, fontSize) {
    return str.length * fontSize * 0.62;
  }

  // Read / write zoom level (persisted in localStorage)
  function getZoom() {
    return parseFloat(localStorage.getItem('kfw_zoom') || '1');
  }
  function setZoom(z) {
    z = Math.max(0.5, Math.min(2.0, z));
    localStorage.setItem('kfw_zoom', z.toFixed(2));
    return z;
  }

  // Build the zoom control overlay (HTML, lives outside SVG)
  function buildZoomControls(target) {
    var wrap = document.createElement('div');
    wrap.className = 'sankey-zoom-controls';

    var zoom = getZoom();
    var pct = Math.round(zoom * 100);

    wrap.innerHTML =
      '<button class="sz-btn sz-minus" title="Zoom out (\u2212)">−</button>' +
      '<span class="sz-label">' + pct + '%</span>' +
      '<button class="sz-btn sz-plus" title="Zoom in (+)">+</button>' +
      '<button class="sz-btn sz-reset" title="Reset zoom">↺</button>';

    wrap.querySelector('.sz-minus').addEventListener('click', function() {
      setZoom(getZoom() - 0.1);
      Sankey.render(State.topology || { nodes: [], edges: [] });
    });
    wrap.querySelector('.sz-plus').addEventListener('click', function() {
      setZoom(getZoom() + 0.1);
      Sankey.render(State.topology || { nodes: [], edges: [] });
    });
    wrap.querySelector('.sz-reset').addEventListener('click', function() {
      setZoom(1.0);
      Sankey.render(State.topology || { nodes: [], edges: [] });
    });

    target.appendChild(wrap);
  }

  function renderSankey(topology) {
    var container = document.querySelector('.sankey-view');
    if (!container) return;
    var savedScrollTop = container.scrollTop;

    // Build new content offscreen to avoid flicker
    var frag = document.createDocumentFragment();

    // ── Zoom controls (always shown) ──
    buildZoomControls(frag);

    var nodes = topology.nodes || [];
    var edges = topology.edges || [];

    // ── Focus mode: filter to selected node's full data-flow path ──
    // Two-hop walk: selected app → connected topics → apps on the other side
    var focusNode = State.selectedNode;
    if (focusNode) {
      var neighborIds = {};
      neighborIds[focusNode] = true;

      // First hop: direct connections (topics this app produces/consumes)
      var connectedTopicIds = {};
      edges.forEach(function(e) {
        if (e.source === focusNode || e.target === focusNode) {
          neighborIds[e.source] = true;
          neighborIds[e.target] = true;
          // Track connected topics for second hop
          if (e.direction === 'produce' && e.source === focusNode) connectedTopicIds[e.target] = true;
          if (e.direction === 'consume' && e.target === focusNode) connectedTopicIds[e.source] = true;
        }
      });

      // Second hop: apps on the other side of connected topics
      // (producers if we selected a consumer, consumers if we selected a producer)
      edges.forEach(function(e) {
        if (e.direction === 'produce' && connectedTopicIds[e.target]) {
          neighborIds[e.source] = true; // producer feeding same topic
        }
        if (e.direction === 'consume' && connectedTopicIds[e.source]) {
          neighborIds[e.target] = true; // consumer reading same topic
        }
      });

      nodes = nodes.filter(function(n) { return neighborIds[n.id]; });
      edges = edges.filter(function(e) {
        return neighborIds[e.source] && neighborIds[e.target];
      });
    }

    if (nodes.length === 0) {
      // If we have a topic preview, render topics in center + progress overlay
      if (State.topicPreview && State.topicPreview.length > 0) {
        frag.appendChild(buildTopicPreview(State.topicPreview, container));
      } else {
        frag.appendChild(buildLoadingScreen());
      }
      container.innerHTML = '';
      container.appendChild(frag);
      return;
    }

    // ── Responsive viewBox: match container pixel width ──
    var containerW = container.clientWidth || 1200;
    var zoom = getZoom();
    var W = Math.round(containerW / zoom);
    // Spatial scale factor — responsive to container width (zoom-independent)
    // so card dimensions scale uniformly with fonts at any zoom level
    var s = containerW / REF_W;
    function S(v) { return v * s; }

    // Layout constants (proportional to W)
    var PAD_T = S(40), PAD_B = S(50), GAP = S(10);
    var CH = S(58);    // minimum app card height
    var TH = S(62);    // topic node height
    var H_MIN = focusNode ? 0 : S(680);

    // Assign topic colors from actual topic list
    var topics = nodes.filter(function(n) { return n.kind === 'topic'; });
    assignTopicColors(topics);

    // Classify nodes
    var apps = nodes.filter(function(n) { return n.kind === 'app'; });

    // Build producer/consumer lists based on edges
    var producerIds = {};
    var consumerIds = {};
    edges.forEach(function(e) {
      if (e.direction === 'produce') producerIds[e.source] = true;
      if (e.direction === 'consume') consumerIds[e.target] = true;
    });

    var leftApps = [];
    var rightApps = [];
    apps.forEach(function(app) {
      if (producerIds[app.id]) leftApps.push(app);
      if (consumerIds[app.id]) rightApps.push(app);
    });

    var byLabel = function(a, b) { return (a.label || a.id).localeCompare(b.label || b.id); };
    leftApps.sort(byLabel);
    rightApps.sort(byLabel);
    topics.sort(byLabel);

    // ── Topic connection maps (for vertical topic lists on cards) ──
    var producedTopicMap = {};
    var consumedTopicMap = {};
    edges.forEach(function(e) {
      if (e.direction === 'produce') {
        if (!producedTopicMap[e.source]) producedTopicMap[e.source] = [];
        producedTopicMap[e.source].push(e);
      }
      if (e.direction === 'consume') {
        if (!consumedTopicMap[e.target]) consumedTopicMap[e.target] = [];
        consumedTopicMap[e.target].push(e);
      }
    });

    // ── Dynamic column widths — fit cards to text content ──
    var MIN_CW = S(150), MAX_CW = S(280);
    var MIN_TW = S(145), MAX_TW = S(240);

    var CW_L = MIN_CW;
    leftApps.forEach(function(app) {
      var name = app.label || stripPrefix(app.id);
      var nameW = measureTextW(name, 12) + S(48);
      CW_L = Math.max(CW_L, nameW);
    });
    CW_L = Math.min(CW_L, MAX_CW);

    var TW_M = MIN_TW;
    topics.forEach(function(t) {
      var name = t.label || stripPrefix(t.id);
      var nameW = measureTextW(name, 13) + S(24);
      TW_M = Math.max(TW_M, nameW);
    });
    TW_M = Math.min(TW_M, MAX_TW);

    var CW_R = MIN_CW;
    rightApps.forEach(function(app) {
      var name = app.label || stripPrefix(app.id);
      var nameW = measureTextW(name, 12) + S(48);
      CW_R = Math.max(CW_R, nameW);
    });
    CW_R = Math.min(CW_R, MAX_CW);

    // Position columns dynamically with flow curve gaps
    var SIDE_PAD = S(20);
    var totalCardW = CW_L + TW_M + CW_R;
    var FLOW_GAP = Math.max(S(50), (W - totalCardW - 2 * SIDE_PAD) / 2);
    if (totalCardW + 2 * S(50) + 2 * SIDE_PAD > W) {
      W = Math.round(totalCardW + 2 * S(50) + 2 * SIDE_PAD);
      FLOW_GAP = S(50);
    }

    var COL_L = SIDE_PAD + CW_L / 2;
    var COL_M = SIDE_PAD + CW_L + FLOW_GAP + TW_M / 2;
    var COL_R = SIDE_PAD + CW_L + FLOW_GAP + TW_M + FLOW_GAP + CW_R / 2;

    // ── Per-card heights (dynamic based on topic connections) ──
    var CARD_TOP = S(44);      // name + rate area
    var TOPIC_LN = S(13);      // per-topic line height

    function appCardH(topicCount, hasLag) {
      var h = CARD_TOP + topicCount * TOPIC_LN + S(8);
      if (hasLag) h += S(18);
      return Math.max(CH, h);
    }

    var leftHeights = leftApps.map(function(app) {
      return appCardH((producedTopicMap[app.id] || []).length, false);
    });
    var rightHeights = rightApps.map(function(app) {
      return appCardH((consumedTopicMap[app.id] || []).length, computeTotalLag(app) > 0);
    });

    // Dynamic height — variable card heights
    function sumH(heights) {
      var t = 0;
      for (var i = 0; i < heights.length; i++) t += heights[i] + GAP;
      return heights.length > 0 ? t - GAP : 0;
    }
    var hL = PAD_T + PAD_B + sumH(leftHeights);
    var hT = PAD_T + PAD_B + topics.length * (TH + GAP);
    var hR = PAD_T + PAD_B + sumH(rightHeights);
    var H = Math.max(H_MIN, hL, hT, hR);

    // Create SVG
    var svg = svgEl('svg', {
      viewBox: '0 0 ' + W + ' ' + H,
      width: W, height: H,
      preserveAspectRatio: 'xMidYMin meet',
      class: 'sankey-svg'
    });

    // Defs (glow filter)
    var defs = svgEl('defs', {});
    defs.innerHTML = '<filter id="gl"><feGaussianBlur stdDeviation="3" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>';
    svg.appendChild(defs);

    // Position nodes — uniform height (for topics)
    function spreadPos(arr, cx, w, h) {
      var usable = H - PAD_T - PAD_B;
      var minSlot = h + GAP;
      var slotH = Math.max(minSlot, usable / Math.max(arr.length, 1));
      var pos = {};
      arr.forEach(function(n, i) {
        var cy = PAD_T + slotH * i + slotH / 2;
        pos[n.id] = { l: cx - w / 2, t: cy - h / 2, cx: cx, cy: cy, w: w, h: h };
      });
      return pos;
    }

    // Position nodes — variable height (for app cards)
    function spreadPosVar(arr, cx, w, heights) {
      var totalH = sumH(heights);
      var usable = H - PAD_T - PAD_B;
      var pos = {};
      var y = PAD_T;
      var extraGap = 0;
      if (totalH < usable && arr.length > 1) {
        extraGap = (usable - totalH) / (arr.length - 1);
      } else if (totalH < usable && arr.length === 1) {
        y = PAD_T + (usable - totalH) / 2;
      }
      arr.forEach(function(n, i) {
        var h = heights[i];
        pos[n.id] = { l: cx - w / 2, t: y, cx: cx, cy: y + h / 2, w: w, h: h };
        y += h + GAP + extraGap;
      });
      return pos;
    }

    var PP = spreadPosVar(leftApps, COL_L, CW_L, leftHeights);
    var TP = spreadPos(topics, COL_M, TW_M, TH);
    var CP = spreadPosVar(rightApps, COL_R, CW_R, rightHeights);

    // Column headers
    [[COL_L, 'PRODUCERS'], [COL_M, 'TOPICS'], [COL_R, 'CONSUMERS']].forEach(function(h) {
      svg.appendChild(svgText(h[0], PAD_T - S(16), h[1], {
        'text-anchor': 'middle', fill: '#334155', 'font-size': '11',
        'font-weight': '600', 'letter-spacing': '1.5', class: 'col-header'
      }));
    });

    // Subtle vertical guide lines
    var gg = svgEl('g', { opacity: '0.04' });
    [COL_L + CW_L/2 + S(12), COL_M - TW_M/2 - S(12), COL_M + TW_M/2 + S(12), COL_R - CW_R/2 - S(12)].forEach(function(x) {
      gg.appendChild(svgEl('line', {
        x1: x, y1: PAD_T - S(8), x2: x, y2: H - PAD_B + S(8),
        stroke: '#94a3b8', 'stroke-width': '1'
      }));
    });
    svg.appendChild(gg);

    // Port allocation
    var portCounts = {};
    var portIndices = {};
    edges.forEach(function(e) {
      if (e.direction === 'produce') {
        portCounts[e.source + 'R'] = (portCounts[e.source + 'R'] || 0) + 1;
        portCounts[e.target + 'L'] = (portCounts[e.target + 'L'] || 0) + 1;
      } else if (e.direction === 'consume') {
        portCounts[e.source + 'R'] = (portCounts[e.source + 'R'] || 0) + 1;
        portCounts[e.target + 'L'] = (portCounts[e.target + 'L'] || 0) + 1;
      }
    });
    function getPort(nodeId, side, nodeHeight) {
      var k = nodeId + side;
      portIndices[k] = (portIndices[k] || 0) + 1;
      return nodeHeight * portIndices[k] / ((portCounts[k] || 0) + 1);
    }

    // ── Build connectivity map for hover-highlight ──
    var connectedNodes = {};  // nodeId → Set of connected nodeIds
    edges.forEach(function(e) {
      if (!connectedNodes[e.source]) connectedNodes[e.source] = {};
      if (!connectedNodes[e.target]) connectedNodes[e.target] = {};
      connectedNodes[e.source][e.target] = true;
      connectedNodes[e.target][e.source] = true;
    });

    // ── Draw flows (each edge wrapped in a group for hover dimming) ──
    var flowsContainer = svgEl('g', {});
    svg.appendChild(flowsContainer);

    edges.forEach(function(e) {
      var edgeTopic = resolveEdgeTopic(e, nodes);
      var color = edgeTopic ? topicColor(edgeTopic) : '#64748b';
      var rate = (e.metrics && e.metrics.messages_per_sec) || 0;
      var lag = (e.metrics && e.metrics.lag != null) ? e.metrics.lag : undefined;

      var x1, y1, x2, y2, fromPos, toPos;

      if (e.direction === 'produce') {
        fromPos = PP[e.source]; toPos = TP[e.target];
        if (!fromPos || !toPos) return;
        x1 = fromPos.l + fromPos.w; y1 = fromPos.t + getPort(e.source, 'R', fromPos.h);
        x2 = toPos.l;              y2 = toPos.t + getPort(e.target, 'L', toPos.h);
      } else if (e.direction === 'consume') {
        fromPos = TP[e.source]; toPos = CP[e.target];
        if (!fromPos || !toPos) return;
        x1 = fromPos.l + fromPos.w; y1 = fromPos.t + getPort(e.source, 'R', fromPos.h);
        x2 = toPos.l;              y2 = toPos.t + getPort(e.target, 'L', toPos.h);
      } else { return; }

      // Wrap each edge in a group for hover-highlight targeting
      var fg = svgEl('g', {
        class: 'flow-group',
        'data-source': e.source,
        'data-target': e.target
      });

      var w = Math.max(2.5, 1.5 + 3 * Math.log(1 + rate / 200));
      var crit = lag != null && lag > 1000;
      var op = crit ? 0.7 : 0.4;
      var animClass = rate > 800 ? 'flow-line-fast' : 'flow-line';
      var dash = Math.round(w * 3) + ' ' + Math.round(w * 2);

      var pull = (x2 - x1) * 0.5;
      var d = 'M' + x1 + ',' + y1 + ' C' + (x1 + pull) + ',' + y1 + ' ' + (x2 - pull) + ',' + y2 + ' ' + x2 + ',' + y2;

      // Glow
      fg.appendChild(svgEl('path', {
        d: d, fill: 'none', stroke: color,
        'stroke-width': w + 5, 'stroke-opacity': op * 0.2,
        'stroke-linecap': 'round', filter: 'url(#gl)'
      }));
      // Main line
      fg.appendChild(svgEl('path', {
        d: d, fill: 'none', stroke: color,
        'stroke-width': w, 'stroke-opacity': op,
        'stroke-linecap': 'round', 'stroke-dasharray': dash,
        class: animClass
      }));
      // Endpoint dots
      fg.appendChild(svgEl('circle', {
        cx: x1, cy: y1, r: Math.min(3.5, w * 0.7),
        fill: color, opacity: Math.min(1, op + 0.35), class: 'endpoint-dot'
      }));
      fg.appendChild(svgEl('circle', {
        cx: x2, cy: y2, r: Math.min(3.5, w * 0.7),
        fill: color, opacity: Math.min(1, op + 0.35), class: 'endpoint-dot'
      }));

      // Rate label at midpoint
      var mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
      var rStr = formatRateShort(rate) + '/s';
      var rlw = rStr.length * 6.8 + 14;
      fg.appendChild(svgEl('rect', {
        x: mx - rlw / 2, y: my - 10, width: rlw, height: 20, rx: 10,
        fill: crit ? '#450a0a' : '#0d0d20', opacity: '.93',
        stroke: color, 'stroke-width': '.6', 'stroke-opacity': '.3'
      }));
      fg.appendChild(svgText(mx, my + 4, rStr, {
        'text-anchor': 'middle', fill: crit ? '#fca5a5' : color,
        'font-size': '10', 'font-weight': '500'
      }));

      // Lag badge (consume edges only)
      if (lag != null && lag > 0) {
        var ls = lagText(lag);
        var llw = ls.length * 5.8 + 10;
        var lx = mx + rlw / 2 + llw / 2 + 5;
        var lc = lagColor(lag);
        var lb = lagBg(lag);
        fg.appendChild(svgEl('rect', {
          x: lx - llw / 2, y: my - 9, width: llw, height: 18, rx: 9, fill: lb
        }));
        fg.appendChild(svgText(lx, my + 4, ls, {
          'text-anchor': 'middle', fill: lc, 'font-size': '9', 'font-weight': '600'
        }));
      }

      // Tiny topic-name label near endpoints
      if (e.direction === 'produce') {
        fg.appendChild(svgText(x2 - S(8), y2 - S(6), '\u2192 ' + stripPrefix(e.target), {
          'text-anchor': 'end', fill: color, 'font-size': '8', opacity: '.45',
          class: 'endpoint-label'
        }));
      } else {
        fg.appendChild(svgText(x2 - S(8), y2 - S(6), stripPrefix(e.source) + ' \u2192', {
          'text-anchor': 'end', fill: color, 'font-size': '8', opacity: '.45',
          class: 'endpoint-label'
        }));
      }

      flowsContainer.appendChild(fg);
    });

    // ── Draw producer cards (left column) ──
    leftApps.forEach(function(app) {
      var pos = PP[app.id];
      if (!pos) return;
      var g = svgEl('g', { class: 'sankey-node', 'data-node-id': app.id });
      var rc = roleColor(app);
      var rl = roleLabel(app);
      var rate = computeProduceRate(app);
      var isAutoDetected = app.metadata && app.metadata.auto_detected;

      // Card background — dashed stroke for auto-detected, solid for mapped
      var cardAttrs = {
        x: pos.l, y: pos.t, width: pos.w, height: pos.h, rx: S(8),
        fill: '#111127', stroke: rc, 'stroke-width': '1',
        'stroke-opacity': isAutoDetected ? '.5' : '.4'
      };
      if (isAutoDetected) cardAttrs['stroke-dasharray'] = '6 4';
      g.appendChild(svgEl('rect', cardAttrs));

      // Role badge
      if (isAutoDetected) {
        // "P" badge in amber for auto-detected producers
        var qW = S(20);
        g.appendChild(svgEl('rect', {
          x: pos.l + pos.w - qW - S(4), y: pos.t + S(5),
          width: qW, height: S(14), rx: S(7), fill: '#451a03'
        }));
        g.appendChild(svgText(pos.l + pos.w - qW / 2 - S(4), pos.t + S(14), 'P', {
          'text-anchor': 'middle', fill: '#fbbf24', 'font-size': '10', 'font-weight': '700'
        }));
      } else {
        var rbBg = rl === 'P+C' ? '#1e1b4b' : '#0c1a2e';
        var rbColor = rl === 'P+C' ? '#a78bfa' : '#60a5fa';
        var rbW = S(rl === 'P+C' ? 28 : 24);
        g.appendChild(svgEl('rect', {
          x: pos.l + pos.w - rbW - S(4), y: pos.t + S(5),
          width: rbW, height: S(14), rx: S(7), fill: rbBg
        }));
        g.appendChild(svgText(pos.l + pos.w - rbW / 2 - S(4), pos.t + S(14), rl, {
          'text-anchor': 'middle', fill: rbColor, 'font-size': '9', 'font-weight': '600'
        }));
      }

      // Name
      var badgeW = isAutoDetected ? S(20) : S(rl === 'P+C' ? 28 : 24);
      var prodMaxNameW = pos.w - S(12) - badgeW - S(12);
      g.appendChild(svgText(pos.l + S(12), pos.t + S(18), truncSvg(app.label || stripPrefix(app.id), prodMaxNameW, 12), {
        fill: isAutoDetected ? '#a8a29e' : '#e2e8f0', 'font-size': '12', 'font-weight': '500'
      }));

      // Rate
      var rateStr = formatNumber(Math.round(rate));
      g.appendChild(svgText(pos.l + S(12), pos.t + S(36), rateStr, {
        fill: rc, 'font-size': '15', 'font-weight': '600'
      }));
      g.appendChild(svgText(pos.l + S(12) + rateStr.length * 9.3 + 4, pos.t + S(36), 'msg/s out', {
        fill: '#52525b', 'font-size': '9', 'font-weight': '400'
      }));

      // Topic list (vertical) with per-topic rates
      var pEdges = producedTopicMap[app.id] || [];
      pEdges.forEach(function(pe, idx) {
        var tc = topicColor(pe.target);
        var tName = stripPrefix(pe.target);
        var lineY = pos.t + CARD_TOP + idx * TOPIC_LN + TOPIC_LN * 0.5;
        var edgeRate = (pe.metrics && pe.metrics.messages_per_sec) || 0;
        var rateLabel = formatRateShort(edgeRate);
        g.appendChild(svgEl('circle', {
          cx: pos.l + S(14), cy: lineY, r: S(3.5), fill: tc, opacity: '.7'
        }));
        g.appendChild(svgText(pos.l + S(24), lineY + 3, truncSvg(tName, pos.w - S(68), 8), {
          fill: tc, 'font-size': '8', opacity: '.6'
        }));
        g.appendChild(svgText(pos.l + pos.w - S(10), lineY + 3, rateLabel, {
          fill: tc, 'font-size': '8', opacity: '.5', 'text-anchor': 'end'
        }));
      });

      // Hint text for auto-detected (unknown) producers
      if (isAutoDetected) {
        var hintY = pos.t + pos.h - S(8);
        g.appendChild(svgText(pos.l + S(12), hintY, 'Map in app-mappings.yaml', {
          fill: '#78716c', 'font-size': '7', 'font-style': 'italic'
        }));
      }

      g.addEventListener('click', function() { State.selectNode(app.id); });
      svg.appendChild(g);
    });

    // ── Draw topic nodes (middle column) ──
    topics.forEach(function(topic) {
      var pos = TP[topic.id];
      if (!pos) return;
      var g = svgEl('g', { class: 'sankey-node', 'data-node-id': topic.id });
      var c = topicColor(topic.id);
      var bg = topicBg(topic.id);
      var meta = topic.metadata || {};
      var partitions = meta.partitions || 0;
      var rate = computeTopicInRate(topic);

      // Outer glow — subtle
      g.appendChild(svgEl('rect', {
        x: pos.l - S(2), y: pos.t - S(2), width: pos.w + S(4), height: pos.h + S(4),
        rx: S(12), fill: 'none', stroke: c, 'stroke-width': '0.8',
        'stroke-opacity': '.10', filter: 'url(#gl)', class: 'topic-glow'
      }));

      // Main rect — thinner border
      g.appendChild(svgEl('rect', {
        x: pos.l, y: pos.t, width: pos.w, height: pos.h,
        rx: S(10), fill: bg, stroke: c, 'stroke-width': '1.2'
      }));

      // Left color stripe
      g.appendChild(svgEl('rect', {
        x: pos.l, y: pos.t + S(10), width: S(4), height: pos.h - S(20),
        rx: S(2), fill: c, opacity: '.45'
      }));

      // Name
      var topicName = topic.label || stripPrefix(topic.id);
      g.appendChild(svgText(pos.cx, pos.t + S(20), truncSvg(topicName, pos.w - S(14), 13), {
        'text-anchor': 'middle', fill: c, 'font-size': '13', 'font-weight': '600'
      }));

      // Info line
      var infoStr = partitions + ' partitions';
      if (meta.replication) infoStr += ' \u00b7 RF ' + meta.replication;
      g.appendChild(svgText(pos.cx, pos.t + S(33), infoStr, {
        'text-anchor': 'middle', fill: c, 'font-size': '9', opacity: '.45'
      }));

      // Rate
      g.appendChild(svgText(pos.cx, pos.t + S(50), formatNumber(Math.round(rate)) + ' msg/s', {
        'text-anchor': 'middle', fill: c, 'font-size': '13', 'font-weight': '600'
      }));

      g.addEventListener('click', function() { State.selectNode(topic.id); });
      svg.appendChild(g);
    });

    // ── Draw consumer cards (right column) ──
    rightApps.forEach(function(app) {
      var pos = CP[app.id];
      if (!pos) return;
      var g = svgEl('g', { class: 'sankey-node', 'data-node-id': app.id });
      var rc = roleColor(app);
      var rl = roleLabel(app);
      var consumeRate = computeConsumeRate(app);
      var totalLag = computeTotalLag(app);
      var isCrit = totalLag > 1000;

      // Card background — thin stroke
      g.appendChild(svgEl('rect', {
        x: pos.l, y: pos.t, width: pos.w, height: pos.h, rx: S(8),
        fill: '#111127', stroke: isCrit ? '#7f1d1d' : rc,
        'stroke-width': '1', 'stroke-opacity': isCrit ? '.7' : '.4'
      }));

      // Role badge
      var rbBg = rl === 'P+C' ? '#1e1b4b' : '#052e16';
      var rbColor = rl === 'P+C' ? '#a78bfa' : '#6ee7b7';
      var rbW = S(rl === 'P+C' ? 28 : 24);
      g.appendChild(svgEl('rect', {
        x: pos.l + pos.w - rbW - S(4), y: pos.t + S(5),
        width: rbW, height: S(14), rx: S(7), fill: rbBg
      }));
      g.appendChild(svgText(pos.l + pos.w - rbW / 2 - S(4), pos.t + S(14), rl, {
        'text-anchor': 'middle', fill: rbColor, 'font-size': '9', 'font-weight': '600'
      }));

      // Name
      var consMaxNameW = pos.w - S(12) - rbW - S(12);
      g.appendChild(svgText(pos.l + S(12), pos.t + S(18), truncSvg(app.label || stripPrefix(app.id), consMaxNameW, 12), {
        fill: '#e2e8f0', 'font-size': '12', 'font-weight': '500'
      }));

      // Rate
      var rateStr = formatNumber(Math.round(consumeRate));
      g.appendChild(svgText(pos.l + S(12), pos.t + S(36), rateStr, {
        fill: rc, 'font-size': '15', 'font-weight': '600'
      }));
      g.appendChild(svgText(pos.l + S(12) + rateStr.length * 9.3 + 4, pos.t + S(36), 'msg/s in', {
        fill: '#52525b', 'font-size': '9', 'font-weight': '400'
      }));

      // Topic list (vertical) with per-topic rates
      var cEdges = consumedTopicMap[app.id] || [];
      cEdges.forEach(function(ce, idx) {
        var tc = topicColor(ce.source);
        var cName = stripPrefix(ce.source);
        var lineY = pos.t + CARD_TOP + idx * TOPIC_LN + TOPIC_LN * 0.5;
        var edgeRate = (ce.metrics && ce.metrics.messages_per_sec) || 0;
        var rateLabel = formatRateShort(edgeRate);
        g.appendChild(svgEl('circle', {
          cx: pos.l + S(14), cy: lineY, r: S(3.5), fill: tc, opacity: '.7'
        }));
        g.appendChild(svgText(pos.l + S(24), lineY + 3, truncSvg(cName, pos.w - S(68), 8), {
          fill: tc, 'font-size': '8', opacity: '.6'
        }));
        g.appendChild(svgText(pos.l + pos.w - S(10), lineY + 3, rateLabel, {
          fill: tc, 'font-size': '8', opacity: '.5', 'text-anchor': 'end'
        }));
      });

      // Lag badge on card (bottom-right)
      if (totalLag > 0) {
        var ls = lagText(totalLag);
        var llw = ls.length * 6 + 12;
        var lc = lagColor(totalLag);
        var lb = lagBg(totalLag);
        g.appendChild(svgEl('rect', {
          x: pos.l + pos.w - llw - S(8), y: pos.t + pos.h - S(18),
          width: llw, height: S(14), rx: S(7), fill: lb
        }));
        g.appendChild(svgText(pos.l + pos.w - llw / 2 - S(8), pos.t + pos.h - S(8), ls, {
          'text-anchor': 'middle', fill: lc, 'font-size': '9', 'font-weight': '600'
        }));
      }

      g.addEventListener('click', function() { State.selectNode(app.id); });
      svg.appendChild(g);
    });

    // Legend moved to standalone HTML panel (see app.js updateTopicLegend)

    // Highlight selected node
    if (State.selectedNode) {
      highlightNode(svg, State.selectedNode);
    }

    // ── Hover-highlight: dim unrelated nodes and flows ──
    function applyHover(nodeId) {
      svg.classList.add('hover-active');
      // Mark connected nodes
      var allNodes = svg.querySelectorAll('.sankey-node');
      for (var ni = 0; ni < allNodes.length; ni++) {
        var nid = allNodes[ni].getAttribute('data-node-id');
        if (nid === nodeId || (connectedNodes[nodeId] && connectedNodes[nodeId][nid])) {
          allNodes[ni].classList.add('hover-connected');
        } else {
          allNodes[ni].classList.remove('hover-connected');
        }
      }
      // Mark connected flows
      var allFlows = svg.querySelectorAll('.flow-group');
      for (var fi = 0; fi < allFlows.length; fi++) {
        var src = allFlows[fi].getAttribute('data-source');
        var tgt = allFlows[fi].getAttribute('data-target');
        if (src === nodeId || tgt === nodeId) {
          allFlows[fi].classList.add('hover-connected');
        } else {
          allFlows[fi].classList.remove('hover-connected');
        }
      }
    }
    function clearHover() {
      svg.classList.remove('hover-active');
      var items = svg.querySelectorAll('.hover-connected');
      for (var ci = 0; ci < items.length; ci++) {
        items[ci].classList.remove('hover-connected');
      }
    }
    // Attach to all node groups
    var allNodeGroups = svg.querySelectorAll('.sankey-node');
    for (var hi = 0; hi < allNodeGroups.length; hi++) {
      (function(g) {
        g.addEventListener('mouseenter', function() {
          applyHover(g.getAttribute('data-node-id'));
        });
        g.addEventListener('mouseleave', function() {
          clearHover();
        });
      })(allNodeGroups[hi]);
    }

    frag.appendChild(svg);

    // ── Focus mode overlay indicator ──
    if (focusNode) {
      var focusBar = document.createElement('div');
      focusBar.className = 'sankey-focus-bar';
      var focusNodeData = State.getNode(focusNode);
      var focusName = focusNodeData
        ? (focusNodeData.label || stripPrefix(focusNodeData.id))
        : stripPrefix(focusNode);
      var connCount = 0;
      for (var k in connectedNodes[focusNode] || {}) connCount++;
      focusBar.innerHTML =
        '<span class="sfb-icon">◉</span>' +
        '<span class="sfb-label">Focus:</span> ' +
        '<span class="sfb-name">' + focusName + '</span>' +
        '<span class="sfb-count">' + connCount + ' connected</span>' +
        '<button class="sfb-clear" title="Show all nodes">✕ Show all</button>';
      focusBar.querySelector('.sfb-clear').addEventListener('mousedown', function(ev) {
        ev.stopPropagation();
        ev.preventDefault();
        State.deselectNode();
      });
      frag.appendChild(focusBar);
    }

    // Atomic swap — single repaint instead of incremental rebuild
    container.innerHTML = '';
    container.appendChild(frag);

    // Restore scroll position after re-render (wait for browser layout)
    requestAnimationFrame(function() {
      var maxScroll = container.scrollHeight - container.clientHeight;
      container.scrollTop = Math.min(savedScrollTop, Math.max(0, maxScroll));
    });
  }

  function resolveEdgeTopic(edge, nodes) {
    if (edge.direction === 'produce') return edge.target;
    if (edge.direction === 'consume') return edge.source;
    return null;
  }

  function highlightNode(svg, nodeId) {
    // Build the set of all nodes in the data flow path
    var highlightSet = {};
    highlightSet[nodeId] = true;

    var topo = State.topology;
    var edges = topo.edges || [];

    // Find topics connected to this node (both produce and consume edges)
    var connectedTopicIds = {};
    for (var i = 0; i < edges.length; i++) {
      var e = edges[i];
      if (e.direction === 'produce' && e.source === nodeId) {
        connectedTopicIds[e.target] = true;
        highlightSet[e.target] = true;
      }
      if (e.direction === 'consume' && e.target === nodeId) {
        connectedTopicIds[e.source] = true;
        highlightSet[e.source] = true;
      }
    }

    // Find all apps on the OTHER side of those topics
    // (producers if we selected a consumer, consumers if we selected a producer)
    for (var j = 0; j < edges.length; j++) {
      var e2 = edges[j];
      if (e2.direction === 'produce' && connectedTopicIds[e2.target]) {
        highlightSet[e2.source] = true; // producer feeding same topic
      }
      if (e2.direction === 'consume' && connectedTopicIds[e2.source]) {
        highlightSet[e2.target] = true; // consumer reading same topic
      }
    }

    // Apply selection-active dimming to SVG
    svg.classList.add('selection-active');

    // Highlight matching nodes
    var nodeGroups = svg.querySelectorAll('.sankey-node');
    for (var ni = 0; ni < nodeGroups.length; ni++) {
      var g = nodeGroups[ni];
      var nid = g.getAttribute('data-node-id');
      if (nid === nodeId) {
        g.classList.add('selected');
        g.classList.add('selection-connected');
      } else if (highlightSet[nid]) {
        g.classList.remove('selected');
        g.classList.add('selection-connected');
      } else {
        g.classList.remove('selected');
        g.classList.remove('selection-connected');
      }
    }

    // Highlight matching flows
    var allFlows = svg.querySelectorAll('.flow-group');
    for (var fi = 0; fi < allFlows.length; fi++) {
      var src = allFlows[fi].getAttribute('data-source');
      var tgt = allFlows[fi].getAttribute('data-target');
      if (highlightSet[src] && highlightSet[tgt]) {
        allFlows[fi].classList.add('selection-connected');
      } else {
        allFlows[fi].classList.remove('selection-connected');
      }
    }
  }

  /* ── Topic preview: render topic nodes in center column while still loading ── */
  function buildTopicPreview(topics, container) {
    var wrapper = el('div', { className: 'topic-preview-wrapper' });

    // Progress overlay at top
    var status = State.collectorStatus;
    var overlay = el('div', { className: 'topic-preview-status' });
    if (status) {
      var dot = el('div', { className: 'collector-dot' });
      overlay.appendChild(dot);
      var text = el('span', {}, status.detail || status.message);
      overlay.appendChild(text);
      // Compact progress bar
      if (status.total_steps > 0) {
        var detailPct = parseDetailPercent(status.detail);
        var stepWeight = 100 / status.total_steps;
        var completedSteps = status.step - 1;
        var pct = detailPct >= 0
          ? Math.round(completedSteps * stepWeight + detailPct * stepWeight / 100)
          : Math.round((status.step / status.total_steps) * 100);
        pct = Math.min(pct, 100);
        var bar = el('div', { className: 'topic-preview-bar' });
        var barFill = el('div', { className: 'topic-preview-bar-fill' });
        barFill.style.width = pct + '%';
        bar.appendChild(barFill);
        overlay.appendChild(bar);
        overlay.appendChild(el('span', { className: 'topic-preview-pct' }, pct + '%'));
      }
    } else {
      overlay.appendChild(el('span', {}, 'Discovering topology\u2026'));
    }
    wrapper.appendChild(overlay);

    // SVG with topic nodes centered
    var containerW = container.clientWidth || 1200;
    var s = containerW / REF_W;
    function S(v) { return v * s; }

    var TW = S(200);         // topic card width
    var TH_CARD = S(50);     // topic card height
    var GAP = S(8);          // gap between topic cards
    var PAD_T = S(60);       // top padding (below status overlay)
    var PAD_LR = S(20);      // left/right padding

    // Sort topics alphabetically
    var sorted = topics.slice().sort(function(a, b) {
      return a.name.localeCompare(b.name);
    });

    // Assign colors
    for (var ci = 0; ci < sorted.length; ci++) {
      topicColor(sorted[ci].name);
    }

    // Compute SVG height
    var totalH = PAD_T + sorted.length * (TH_CARD + GAP) + S(20);
    var svgW = containerW;

    var svg = svgEl('svg', {
      class: 'sankey-svg topic-preview-svg',
      viewBox: '0 0 ' + svgW + ' ' + totalH,
      width: '100%',
      preserveAspectRatio: 'xMidYMin meet'
    });

    var centerX = svgW / 2 - TW / 2;

    for (var i = 0; i < sorted.length; i++) {
      var t = sorted[i];
      var y = PAD_T + i * (TH_CARD + GAP);
      var tc = topicColor(t.name);
      var bg = topicBg(t.name);

      var g = svgEl('g', { class: 'topic-preview-node' });

      // Card background
      g.appendChild(svgEl('rect', {
        x: centerX, y: y, width: TW, height: TH_CARD,
        rx: 6, ry: 6,
        fill: bg, stroke: tc, 'stroke-width': 1, 'stroke-opacity': 0.5,
        opacity: 0.7
      }));

      // Topic name
      var nameText = svgText(centerX + S(10), y + S(20), truncSvg(t.name, TW - S(20), 12), {
        fill: tc, 'font-size': '12', 'font-weight': '500'
      });
      g.appendChild(nameText);

      // Partitions/replication info
      var info = t.partitions + 'p / ' + t.replication_factor + 'r';
      g.appendChild(svgText(centerX + S(10), y + S(36), info, {
        fill: '#64748b', 'font-size': '10'
      }));

      // Placeholder connecting lines (dashed, subtle)
      var lineY = y + TH_CARD / 2;
      g.appendChild(svgEl('line', {
        x1: centerX - S(40), y1: lineY,
        x2: centerX, y2: lineY,
        stroke: '#1e293b', 'stroke-width': 1, 'stroke-dasharray': '4,4'
      }));
      g.appendChild(svgEl('line', {
        x1: centerX + TW, y1: lineY,
        x2: centerX + TW + S(40), y2: lineY,
        stroke: '#1e293b', 'stroke-width': 1, 'stroke-dasharray': '4,4'
      }));

      svg.appendChild(g);
    }

    wrapper.appendChild(svg);
    return wrapper;
  }

  return {
    render: renderSankey
  };
})();
