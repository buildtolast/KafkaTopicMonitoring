/* ── Sankey Flow renderer ── */

var Sankey = (function() {
  var W = 1050, H_MIN = 680;
  var PAD_T = 40, PAD_B = 50;
  var GAP = 10;             // minimum gap between nodes
  var COL_L = W * 0.15;
  var COL_M = W * 0.50;
  var COL_R = W * 0.85;
  var CW = 150, CH = 58;   // app card size
  var TW = 145, TH = 62;   // topic node size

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

  // Compute the minimum viewBox height so no column overlaps
  function computeHeight(nLeft, nTopics, nRight) {
    var hLeft  = PAD_T + PAD_B + nLeft   * (CH + GAP);
    var hTopic = PAD_T + PAD_B + nTopics * (TH + GAP);
    var hRight = PAD_T + PAD_B + nRight  * (CH + GAP);
    return Math.max(H_MIN, hLeft, hTopic, hRight);
  }

  function renderSankey(topology) {
    var container = document.querySelector('.sankey-view');
    if (!container) return;
    container.innerHTML = '';

    var nodes = topology.nodes || [];
    var edges = topology.edges || [];
    if (nodes.length === 0) {
      container.innerHTML = '<div style="color:#64748b;text-align:center;margin-top:120px;font-size:13px;">Waiting for topology data...</div>';
      return;
    }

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

    // Split apps into columns: producers (left), consumers (right)
    // Apps that are both go to left column for producing, right for consuming
    var leftApps = [];  // producer appearances
    var rightApps = []; // consumer appearances

    apps.forEach(function(app) {
      var isProd = producerIds[app.id];
      var isCons = consumerIds[app.id];
      if (isProd) leftApps.push(app);
      if (isCons) rightApps.push(app);
    });

    // Sort all columns alphabetically for stable, deterministic positioning.
    // Without this, HashMap iteration order in the backend causes nodes to
    // shuffle vertically on every topology refresh.
    var byLabel = function(a, b) { return (a.label || a.id).localeCompare(b.label || b.id); };
    leftApps.sort(byLabel);
    rightApps.sort(byLabel);
    topics.sort(byLabel);

    // Dynamic height: grow the canvas when columns need more room
    var H = computeHeight(leftApps.length, topics.length, rightApps.length);

    // Create SVG — use xMidYMin so content aligns to top when scrolling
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

    // Position nodes
    var PP = spreadPositions(leftApps, COL_L, CW, CH, H);
    var TP = spreadPositions(topics, COL_M, TW, TH, H);
    var CP = spreadPositions(rightApps, COL_R, CW, CH, H);

    // Column headers
    var headers = [
      [COL_L, 'PRODUCERS'],
      [COL_M, 'TOPICS'],
      [COL_R, 'CONSUMERS']
    ];
    headers.forEach(function(h) {
      svg.appendChild(svgText(h[0], PAD_T - 16, h[1], {
        'text-anchor': 'middle', fill: '#334155', 'font-size': '10',
        'font-weight': '700', 'letter-spacing': '1.5', class: 'col-header'
      }));
    });

    // Subtle vertical guide lines
    var gg = svgEl('g', { opacity: '0.04' });
    [COL_L + CW/2 + 12, COL_M - TW/2 - 12, COL_M + TW/2 + 12, COL_R - CW/2 - 12].forEach(function(x) {
      gg.appendChild(svgEl('line', {
        x1: x, y1: PAD_T - 8, x2: x, y2: H - PAD_B + 8,
        stroke: '#94a3b8', 'stroke-width': '1'
      }));
    });
    svg.appendChild(gg);

    // Build port allocation map
    var portCounts = {};
    var portIndices = {};

    // Produce edges: source app (right side) -> target topic (left side)
    // Consume edges: source topic (right side) -> target app (left side)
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

    // Draw flows
    var flowGroup = svgEl('g', {});
    svg.appendChild(flowGroup);

    edges.forEach(function(e) {
      var edgeTopic = resolveEdgeTopic(e, nodes);
      var color = edgeTopic ? topicColor(edgeTopic) : '#64748b';
      var rate = (e.metrics && e.metrics.messages_per_sec) || 0;
      var lag = (e.metrics && e.metrics.lag != null) ? e.metrics.lag : undefined;

      var x1, y1, x2, y2, fromPos, toPos;

      if (e.direction === 'produce') {
        fromPos = PP[e.source];
        toPos = TP[e.target];
        if (!fromPos || !toPos) return;
        x1 = fromPos.l + fromPos.w;
        y1 = fromPos.t + getPort(e.source, 'R', fromPos.h);
        x2 = toPos.l;
        y2 = toPos.t + getPort(e.target, 'L', toPos.h);
      } else if (e.direction === 'consume') {
        fromPos = TP[e.source];
        toPos = CP[e.target];
        if (!fromPos || !toPos) return;
        x1 = fromPos.l + fromPos.w;
        y1 = fromPos.t + getPort(e.source, 'R', fromPos.h);
        x2 = toPos.l;
        y2 = toPos.t + getPort(e.target, 'L', toPos.h);
      } else {
        return;
      }

      var w = Math.max(2.5, 1.5 + 3 * Math.log(1 + rate / 200));
      var crit = lag != null && lag > 1000;
      var op = crit ? 0.7 : 0.4;
      var animClass = rate > 800 ? 'flow-line-fast' : 'flow-line';
      var dash = Math.round(w * 3) + ' ' + Math.round(w * 2);

      // Bezier with 50% pull
      var pull = (x2 - x1) * 0.5;
      var d = 'M' + x1 + ',' + y1 + ' C' + (x1 + pull) + ',' + y1 + ' ' + (x2 - pull) + ',' + y2 + ' ' + x2 + ',' + y2;

      // Glow
      flowGroup.appendChild(svgEl('path', {
        d: d, fill: 'none', stroke: color,
        'stroke-width': w + 5, 'stroke-opacity': op * 0.2,
        'stroke-linecap': 'round', filter: 'url(#gl)'
      }));

      // Main line
      var mainPath = svgEl('path', {
        d: d, fill: 'none', stroke: color,
        'stroke-width': w, 'stroke-opacity': op,
        'stroke-linecap': 'round', 'stroke-dasharray': dash,
        class: animClass
      });
      flowGroup.appendChild(mainPath);

      // Endpoint dots
      flowGroup.appendChild(svgEl('circle', {
        cx: x1, cy: y1, r: Math.min(3.5, w * 0.7),
        fill: color, opacity: Math.min(1, op + 0.35),
        class: 'endpoint-dot'
      }));
      flowGroup.appendChild(svgEl('circle', {
        cx: x2, cy: y2, r: Math.min(3.5, w * 0.7),
        fill: color, opacity: Math.min(1, op + 0.35),
        class: 'endpoint-dot'
      }));

      // Rate label at midpoint
      var mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
      var rStr = formatRateShort(rate) + '/s';
      var lw = rStr.length * 6.2 + 14;
      flowGroup.appendChild(svgEl('rect', {
        x: mx - lw / 2, y: my - 9, width: lw, height: 18, rx: 9,
        fill: crit ? '#450a0a' : '#0d0d20', opacity: '.93',
        stroke: color, 'stroke-width': '.8', 'stroke-opacity': '.3'
      }));
      flowGroup.appendChild(svgText(mx, my + 4, rStr, {
        'text-anchor': 'middle', fill: crit ? '#fca5a5' : color,
        'font-size': '9', 'font-weight': '700'
      }));

      // Lag badge (consume edges only)
      if (lag != null && lag > 0) {
        var ls = lagText(lag);
        var llw = ls.length * 5.2 + 10;
        var lx = mx + lw / 2 + llw / 2 + 5;
        var lc = lagColor(lag);
        var lb = lagBg(lag);
        flowGroup.appendChild(svgEl('rect', {
          x: lx - llw / 2, y: my - 8, width: llw, height: 16, rx: 8, fill: lb
        }));
        flowGroup.appendChild(svgText(lx, my + 4, ls, {
          'text-anchor': 'middle', fill: lc, 'font-size': '8', 'font-weight': '700'
        }));
      }

      // Tiny topic-name label near endpoints (strip node ID prefix)
      if (e.direction === 'produce') {
        flowGroup.appendChild(svgText(x2 - 8, y2 - 6, '\u2192 ' + stripPrefix(e.target), {
          'text-anchor': 'end', fill: color, 'font-size': '7', opacity: '.5',
          class: 'endpoint-label'
        }));
      } else {
        flowGroup.appendChild(svgText(x2 - 8, y2 - 6, stripPrefix(e.source) + ' \u2192', {
          'text-anchor': 'end', fill: color, 'font-size': '7', opacity: '.5',
          class: 'endpoint-label'
        }));
      }
    });

    // Draw producer cards (left column)
    leftApps.forEach(function(app) {
      var pos = PP[app.id];
      if (!pos) return;
      var g = svgEl('g', { class: 'sankey-node', 'data-node-id': app.id });
      var rc = roleColor(app);
      var rl = roleLabel(app);
      var rate = computeProduceRate(app);

      // Card background
      g.appendChild(svgEl('rect', {
        x: pos.l, y: pos.t, width: pos.w, height: pos.h, rx: 8,
        fill: '#111127', stroke: rc, 'stroke-width': '1.5', 'stroke-opacity': '.5'
      }));

      // Role badge
      var rbBg = rl === 'P+C' ? '#1e1b4b' : '#0c1a2e';
      var rbColor = rl === 'P+C' ? '#a78bfa' : '#60a5fa';
      var rbW = rl === 'P+C' ? 28 : 24;
      g.appendChild(svgEl('rect', {
        x: pos.l + pos.w - rbW - 4, y: pos.t + 5,
        width: rbW, height: 14, rx: 7, fill: rbBg
      }));
      g.appendChild(svgText(pos.l + pos.w - rbW / 2 - 4, pos.t + 15, rl, {
        'text-anchor': 'middle', fill: rbColor, 'font-size': '8', 'font-weight': '700'
      }));

      // Name — truncate to leave room for role badge
      var prodMaxNameW = pos.w - 12 - rbW - 12;
      g.appendChild(svgText(pos.l + 12, pos.t + 18, truncSvg(app.label || stripPrefix(app.id), prodMaxNameW, 12), {
        fill: '#e2e8f0', 'font-size': '12', 'font-weight': '600'
      }));

      // Rate
      var rateStr = formatNumber(Math.round(rate));
      g.appendChild(svgText(pos.l + 12, pos.t + 37, rateStr, {
        fill: rc, 'font-size': '17', 'font-weight': '700'
      }));
      g.appendChild(svgText(pos.l + 12 + rateStr.length * 10 + 3, pos.t + 37, 'msg/s out', {
        fill: '#52525b', 'font-size': '9'
      }));

      // Topic color dots — strip prefix and clamp to card width
      var producedEdges = getProducedTopics(app.id);
      var dx = pos.l + 12;
      var maxDx = pos.l + pos.w - 8;
      producedEdges.forEach(function(pe) {
        if (dx > maxDx - 12) return; // no room for another dot
        var tc = topicColor(pe.target);
        var tName = stripPrefix(pe.target);
        g.appendChild(svgEl('circle', {
          cx: dx + 4, cy: pos.t + pos.h - 8, r: 4, fill: tc, opacity: '.7'
        }));
        var remainW = maxDx - dx - 14;
        if (remainW > 18) {
          g.appendChild(svgText(dx + 12, pos.t + pos.h - 5, truncSvg(tName, remainW, 7), {
            fill: tc, 'font-size': '7', opacity: '.6'
          }));
        }
        dx += Math.min(tName.length * 4.5 + 22, remainW + 14);
      });

      g.addEventListener('click', function() { State.selectNode(app.id); });
      svg.appendChild(g);
    });

    // Draw topic nodes (middle column)
    topics.forEach(function(topic) {
      var pos = TP[topic.id];
      if (!pos) return;
      var g = svgEl('g', { class: 'sankey-node', 'data-node-id': topic.id });
      var c = topicColor(topic.id);
      var bg = topicBg(topic.id);
      var meta = topic.metadata || {};
      var partitions = meta.partitions || 0;
      var rate = computeTopicInRate(topic);

      // Outer glow
      g.appendChild(svgEl('rect', {
        x: pos.l - 2, y: pos.t - 2, width: pos.w + 4, height: pos.h + 4,
        rx: 12, fill: 'none', stroke: c, 'stroke-width': '1',
        'stroke-opacity': '.12', filter: 'url(#gl)', class: 'topic-glow'
      }));

      // Main rect
      g.appendChild(svgEl('rect', {
        x: pos.l, y: pos.t, width: pos.w, height: pos.h,
        rx: 10, fill: bg, stroke: c, 'stroke-width': '2'
      }));

      // Left color stripe
      g.appendChild(svgEl('rect', {
        x: pos.l, y: pos.t + 10, width: 4, height: pos.h - 20,
        rx: 2, fill: c, opacity: '.5'
      }));

      // Name — truncate to fit box width (centered text)
      var topicName = topic.label || stripPrefix(topic.id);
      g.appendChild(svgText(pos.cx, pos.t + 20, truncSvg(topicName, pos.w - 14, 13), {
        'text-anchor': 'middle', fill: c, 'font-size': '13', 'font-weight': '700'
      }));

      // Info line
      var infoStr = partitions + ' partitions';
      if (meta.replication) infoStr += ' \u00b7 RF ' + meta.replication;
      g.appendChild(svgText(pos.cx, pos.t + 33, infoStr, {
        'text-anchor': 'middle', fill: c, 'font-size': '8', opacity: '.5'
      }));

      // Rate
      g.appendChild(svgText(pos.cx, pos.t + 50, formatNumber(Math.round(rate)) + ' msg/s', {
        'text-anchor': 'middle', fill: c, 'font-size': '14', 'font-weight': '700'
      }));

      g.addEventListener('click', function() { State.selectNode(topic.id); });
      svg.appendChild(g);
    });

    // Draw consumer cards (right column)
    rightApps.forEach(function(app) {
      var pos = CP[app.id];
      if (!pos) return;
      var g = svgEl('g', { class: 'sankey-node', 'data-node-id': app.id });
      var rc = roleColor(app);
      var rl = roleLabel(app);
      var consumeRate = computeConsumeRate(app);
      var totalLag = computeTotalLag(app);
      var isCrit = totalLag > 1000;

      // Card background
      g.appendChild(svgEl('rect', {
        x: pos.l, y: pos.t, width: pos.w, height: pos.h, rx: 8,
        fill: '#111127', stroke: isCrit ? '#7f1d1d' : rc,
        'stroke-width': '1.5', 'stroke-opacity': isCrit ? '.8' : '.5'
      }));

      // Role badge
      var rbBg = rl === 'P+C' ? '#1e1b4b' : '#052e16';
      var rbColor = rl === 'P+C' ? '#a78bfa' : '#6ee7b7';
      var rbW = rl === 'P+C' ? 28 : 24;
      g.appendChild(svgEl('rect', {
        x: pos.l + pos.w - rbW - 4, y: pos.t + 5,
        width: rbW, height: 14, rx: 7, fill: rbBg
      }));
      g.appendChild(svgText(pos.l + pos.w - rbW / 2 - 4, pos.t + 15, rl, {
        'text-anchor': 'middle', fill: rbColor, 'font-size': '8', 'font-weight': '700'
      }));

      // Name — truncate to leave room for role badge
      var consMaxNameW = pos.w - 12 - rbW - 12;
      g.appendChild(svgText(pos.l + 12, pos.t + 18, truncSvg(app.label || stripPrefix(app.id), consMaxNameW, 12), {
        fill: '#e2e8f0', 'font-size': '12', 'font-weight': '600'
      }));

      // Rate
      var rateStr = formatNumber(Math.round(consumeRate));
      g.appendChild(svgText(pos.l + 12, pos.t + 37, rateStr, {
        fill: rc, 'font-size': '17', 'font-weight': '700'
      }));
      g.appendChild(svgText(pos.l + 12 + rateStr.length * 10 + 3, pos.t + 37, 'msg/s in', {
        fill: '#52525b', 'font-size': '9'
      }));

      // Source topic color dots — strip prefix and clamp to card width
      var consumedEdges = getConsumedTopics(app.id);
      var dx = pos.l + 12;
      var maxDx = pos.l + pos.w - 8;
      consumedEdges.forEach(function(ce) {
        if (dx > maxDx - 12) return; // no room for another dot
        var tc = topicColor(ce.source);
        var cName = stripPrefix(ce.source);
        g.appendChild(svgEl('circle', {
          cx: dx + 4, cy: pos.t + pos.h - 8, r: 4, fill: tc, opacity: '.7'
        }));
        var remainW = maxDx - dx - 14;
        if (remainW > 18) {
          g.appendChild(svgText(dx + 12, pos.t + pos.h - 5, truncSvg(cName, remainW, 7), {
            fill: tc, 'font-size': '7', opacity: '.6'
          }));
        }
        dx += Math.min(cName.length * 4.5 + 22, remainW + 14);
      });

      // Lag badge on card
      if (totalLag > 0) {
        var ls = lagText(totalLag);
        var llw = ls.length * 5.5 + 10;
        var lc = lagColor(totalLag);
        var lb = lagBg(totalLag);
        g.appendChild(svgEl('rect', {
          x: pos.l + pos.w - llw - 8, y: pos.t + pos.h - 18,
          width: llw, height: 14, rx: 7, fill: lb
        }));
        g.appendChild(svgText(pos.l + pos.w - llw / 2 - 8, pos.t + pos.h - 8, ls, {
          'text-anchor': 'middle', fill: lc, 'font-size': '8', 'font-weight': '700'
        }));
      }

      g.addEventListener('click', function() { State.selectNode(app.id); });
      svg.appendChild(g);
    });

    // Legend (bottom-left) — cap at 12 topics to avoid overlap
    if (topics.length > 0) {
      var MAX_LEGEND = 12;
      var legendTopics = topics.slice(0, MAX_LEGEND);
      var moreCount = topics.length - MAX_LEGEND;
      var legendRows = legendTopics.length + (moreCount > 0 ? 1 : 0);
      var legendH = 14 + legendRows * 11 + 6;
      var lg = svgEl('g', { transform: 'translate(12,' + (H - legendH - 6) + ')', class: 'sankey-legend' });
      lg.appendChild(svgEl('rect', {
        x: 0, y: 0, width: 145, height: legendH, rx: 7,
        fill: '#0d0d20', stroke: '#1e1e3a', 'stroke-width': '1', opacity: '.95',
        class: 'legend-bg'
      }));
      lg.appendChild(svgText(10, 13, 'TOPIC COLORS', {
        fill: '#334155', 'font-size': '8', 'font-weight': '700', 'letter-spacing': '.8'
      }));
      var ly = 25;
      legendTopics.forEach(function(t) {
        var c = topicColor(t.id);
        lg.appendChild(svgEl('rect', {
          x: 10, y: ly, width: 14, height: 3.5, rx: 2, fill: c
        }));
        lg.appendChild(svgText(30, ly + 4, truncSvg(t.label || stripPrefix(t.id), 105, 9), {
          fill: '#94a3b8', 'font-size': '9'
        }));
        ly += 11;
      });
      if (moreCount > 0) {
        lg.appendChild(svgText(10, ly + 4, '+' + moreCount + ' more', {
          fill: '#64748b', 'font-size': '8', 'font-style': 'italic'
        }));
      }
      svg.appendChild(lg);
    }

    // Highlight selected node
    if (State.selectedNode) {
      highlightNode(svg, State.selectedNode);
    }

    container.appendChild(svg);
  }

  function spreadPositions(arr, cx, w, h, viewH) {
    var usable = viewH - PAD_T - PAD_B;
    var minSlot = h + GAP;
    var slotH = Math.max(minSlot, usable / Math.max(arr.length, 1));
    var pos = {};
    arr.forEach(function(n, i) {
      var cy = PAD_T + slotH * i + slotH / 2;
      pos[n.id] = { l: cx - w / 2, t: cy - h / 2, cx: cx, cy: cy, w: w, h: h };
    });
    return pos;
  }

  function resolveEdgeTopic(edge, nodes) {
    // For Produce edges, the target IS the topic
    if (edge.direction === 'produce') return edge.target;
    // For Consume edges, the source IS the topic
    if (edge.direction === 'consume') return edge.source;
    return null;
  }

  function highlightNode(svg, nodeId) {
    var nodeGroups = svg.querySelectorAll('.sankey-node');
    for (var i = 0; i < nodeGroups.length; i++) {
      var g = nodeGroups[i];
      if (g.getAttribute('data-node-id') === nodeId) {
        g.classList.add('selected');
      } else {
        g.classList.remove('selected');
      }
    }
  }

  return {
    render: renderSankey
  };
})();
