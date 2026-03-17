/* ── Dashboard Grid renderer ── */

var Dashboard = (function() {

  function renderDashboard(topology) {
    var container = document.querySelector('.dashboard-view');
    if (!container) return;
    var savedScrollTop = container.scrollTop;

    var nodes = topology.nodes || [];
    var edges = topology.edges || [];
    if (nodes.length === 0) {
      var status = State.collectorStatus;
      var statusMsg = status ? status.message : 'Waiting for topology data\u2026';
      var progressHtml = '';
      if (status && status.total_steps > 0) {
        var pct = Math.round((status.step / status.total_steps) * 100);
        progressHtml = '<div style="margin:12px auto;width:200px;height:4px;background:#1e293b;border-radius:2px;overflow:hidden">' +
          '<div style="width:' + pct + '%;height:100%;background:#3b82f6;border-radius:2px;transition:width 0.3s"></div></div>' +
          '<div style="color:#475569;font-size:11px">Step ' + status.step + ' of ' + status.total_steps + '</div>';
      }
      container.innerHTML = '<div style="color:#71717a;text-align:center;margin-top:80px;font-size:13px;">' + statusMsg + progressHtml + '</div>';
      return;
    }

    // Build new content offscreen to avoid flicker
    var frag = document.createDocumentFragment();

    var apps = nodes.filter(function(n) { return n.kind === 'app'; });
    var topics = nodes.filter(function(n) { return n.kind === 'topic'; });

    // Assign topic colors
    assignTopicColors(topics);

    // Compute aggregate metrics
    var totalRate = 0;
    var totalLag = 0;
    var producerCount = 0;
    var consumerCount = 0;
    var producerSet = {};
    var consumerSet = {};

    edges.forEach(function(e) {
      if (e.direction === 'produce') {
        totalRate += (e.metrics && e.metrics.messages_per_sec) || 0;
        producerSet[e.source] = true;
      }
      if (e.direction === 'consume') {
        if (e.metrics && e.metrics.lag != null) totalLag += e.metrics.lag;
        consumerSet[e.target] = true;
      }
    });
    producerCount = Object.keys(producerSet).length;
    consumerCount = Object.keys(consumerSet).length;

    // ── Summary Row ──
    var summaryRow = el('div', { className: 'summary-row' });
    summaryRow.appendChild(summaryCard('Total Throughput',
      formatNumber(Math.round(totalRate)),
      'msg/s',
      topics.length + ' topics active',
      null
    ));
    summaryRow.appendChild(summaryCard('Total Consumer Lag',
      formatNumber(totalLag),
      null,
      'across ' + consumerCount + ' consumers',
      null,
      totalLag > 1000 ? '#fca5a5' : null
    ));
    summaryRow.appendChild(summaryCard('Active Producers',
      String(producerCount),
      null,
      'sending to ' + topics.length + ' topics',
      null
    ));
    summaryRow.appendChild(summaryCard('Active Consumers',
      String(consumerCount),
      null,
      'across ' + consumerCount + ' consumer groups',
      null
    ));
    frag.appendChild(summaryRow);

    // ── Applications ──
    frag.appendChild(el('div', { className: 'section-title' }, 'Applications'));
    var appGrid = el('div', { className: 'app-grid' });

    apps.forEach(function(app) {
      appGrid.appendChild(renderAppCard(app, edges, topics));
    });
    frag.appendChild(appGrid);

    // ── Topics ──
    frag.appendChild(el('div', { className: 'section-title' }, 'Topics'));
    var topicGrid = el('div', { className: 'topic-grid' });

    // Find max topic rate for bar scaling
    var maxTopicRate = 1;
    topics.forEach(function(t) {
      var rate = computeTopicInRate(t);
      if (rate > maxTopicRate) maxTopicRate = rate;
    });

    topics.forEach(function(topic) {
      topicGrid.appendChild(renderTopicCard(topic, edges, maxTopicRate));
    });
    frag.appendChild(topicGrid);

    // Atomic swap — single repaint instead of incremental rebuild
    container.innerHTML = '';
    container.appendChild(frag);

    // Restore scroll position after re-render (wait for browser layout)
    requestAnimationFrame(function() {
      var maxScroll = container.scrollHeight - container.clientHeight;
      container.scrollTop = Math.min(savedScrollTop, Math.max(0, maxScroll));
    });
  }

  function summaryCard(label, value, unit, sub, trend, valueColor) {
    var card = el('div', { className: 'summary-card' });
    card.appendChild(el('div', { className: 'sc-label' }, label));

    var valDiv = el('div', { className: 'sc-val' });
    if (valueColor) valDiv.style.color = valueColor;
    valDiv.textContent = value;
    if (unit) {
      valDiv.appendChild(el('span', { className: 'sc-val-unit' }, ' ' + unit));
    }
    card.appendChild(valDiv);

    var subDiv = el('div', { className: 'sc-sub' });
    subDiv.textContent = sub || '';
    card.appendChild(subDiv);

    return card;
  }

  function renderAppCard(app, edges, topics) {
    var produceRate = computeProduceRate(app);
    var consumeRate = computeConsumeRate(app);
    var totalLag = computeTotalLag(app);
    var rc = roleColor(app);
    var rl = roleLabel(app);
    var isCrit = totalLag > 1000;

    var isAutoDetected = app.metadata && app.metadata.auto_detected;
    var cardClass = 'app-card' + (isCrit ? ' lag-critical' : '') + (isAutoDetected ? ' auto-detected' : '');
    var card = el('div', { className: cardClass });
    card.addEventListener('click', function() { State.selectNode(app.id); });

    // Header
    var header = el('div', { className: 'ac-header' });
    var name = el('div', { className: 'ac-name' });
    name.appendChild(el('div', { className: 'dot', style: { background: rc } }));
    name.appendChild(document.createTextNode(app.label || app.id));
    header.appendChild(name);
    header.appendChild(el('div', { className: 'ac-role ' + roleCssClass(app) }, roleFullLabel(app)));
    card.appendChild(header);

    // Metrics
    var metrics = el('div', { className: 'ac-metrics' });
    var isProd = produceRate > 0;
    var isCons = consumeRate > 0;

    if (isProd) {
      var prodMetric = el('div', { className: 'ac-metric' + (!isCons ? ' span-2' : '') });
      prodMetric.appendChild(el('div', { className: 'am-label' }, 'Producing'));
      var pVal = el('div', { className: 'am-value', style: { color: '#93c5fd' } });
      pVal.textContent = formatNumber(Math.round(produceRate)) + ' ';
      pVal.appendChild(el('span', { className: 'am-unit' }, 'msg/s'));
      prodMetric.appendChild(pVal);
      metrics.appendChild(prodMetric);
    }

    if (isCons) {
      var consMetric = el('div', { className: 'ac-metric' + (!isProd ? ' span-2' : '') });
      consMetric.appendChild(el('div', { className: 'am-label' }, 'Consuming'));
      var cVal = el('div', { className: 'am-value', style: { color: '#6ee7b7' } });
      cVal.textContent = formatNumber(Math.round(consumeRate)) + ' ';
      cVal.appendChild(el('span', { className: 'am-unit' }, 'msg/s'));
      consMetric.appendChild(cVal);
      metrics.appendChild(consMetric);
    }

    if (!isProd && !isCons) {
      var emptyMetric = el('div', { className: 'ac-metric span-2' });
      emptyMetric.appendChild(el('div', { className: 'am-label' }, 'Rate'));
      emptyMetric.appendChild(el('div', { className: 'am-value', style: { color: '#71717a' } }, '0 msg/s'));
      metrics.appendChild(emptyMetric);
    }
    card.appendChild(metrics);

    // Sparkline placeholder
    var spark = el('div', { className: 'ac-spark' });
    var sparkSvg = renderSparkline(rc, app.id + '-spark');
    spark.appendChild(sparkSvg);
    card.appendChild(spark);

    // Topic tags
    var tagsDiv = el('div', { className: 'ac-topics' });
    var producedEdges = getProducedTopics(app.id);
    producedEdges.forEach(function(pe) {
      var r = (pe.metrics && pe.metrics.messages_per_sec) || 0;
      var tag = el('div', { className: 'ac-topic-tag producing' },
        pe.target + ' (' + formatRate(r) + ' out)');
      tagsDiv.appendChild(tag);
    });
    var consumedEdges = getConsumedTopics(app.id);
    consumedEdges.forEach(function(ce) {
      var r = (ce.metrics && ce.metrics.messages_per_sec) || 0;
      var tag = el('div', { className: 'ac-topic-tag consuming' },
        ce.source + ' (' + formatRate(r) + ' in)');
      tagsDiv.appendChild(tag);
    });
    card.appendChild(tagsDiv);

    // Lag indicator (only for consumers)
    if (consumeRate > 0 || totalLag > 0) {
      var lagDiv = el('div', { className: 'ac-lag' });
      lagDiv.appendChild(el('div', { className: 'lag-dot lag-' + lagClass(totalLag) }));
      lagDiv.appendChild(el('span', { style: { color: '#71717a' } }, 'Lag: '));
      lagDiv.appendChild(el('span', {
        style: { fontWeight: '600', color: lagColor(totalLag) }
      }, formatNumber(totalLag)));
      card.appendChild(lagDiv);
    }

    // Hint for auto-detected (unknown) producers
    if (isAutoDetected) {
      card.appendChild(el('div', { className: 'ac-hint' },
        'Unknown producer \u2014 configure in app-mappings.yaml'));
    }

    return card;
  }

  function renderTopicCard(topic, edges, maxRate) {
    var meta = topic.metadata || {};
    var partitions = meta.partitions || 0;
    var rate = computeTopicInRate(topic);
    var tc = topicColor(topic.id);

    var card = el('div', { className: 'topic-card' });
    card.addEventListener('click', function() { State.selectNode(topic.id); });

    // Name (colored by topic color)
    card.appendChild(el('div', { className: 'tc-name', style: { color: tc } },
      topic.label || topic.id));

    // Info
    var info = partitions + ' partitions';
    if (meta.replication) info += ' \u00b7 RF ' + meta.replication;
    card.appendChild(el('div', { className: 'tc-info' }, info));

    // Rate
    var rateDiv = el('div', { className: 'tc-rate' });
    rateDiv.textContent = formatNumber(Math.round(rate)) + ' ';
    rateDiv.appendChild(el('span', { className: 'tc-unit' }, 'msg/s'));
    card.appendChild(rateDiv);

    // Throughput bar
    var barPct = maxRate > 0 ? Math.round(rate / maxRate * 100) : 0;
    var bar = el('div', { className: 'tc-bar' });
    bar.appendChild(el('div', {
      className: 'tc-bar-fill',
      style: {
        width: barPct + '%',
        background: 'linear-gradient(90deg, ' + tc + ', ' + tc + '99)'
      }
    }));
    card.appendChild(bar);

    // Partition health strip
    if (partitions > 0) {
      var strip = el('div', { className: 'tc-partitions' });
      for (var i = 0; i < partitions; i++) {
        // Default to healthy; real lag data would come from partition-level metrics
        strip.appendChild(el('div', {
          className: 'tc-part',
          style: { background: '#052e16' }
        }));
      }
      card.appendChild(strip);
    }

    return card;
  }

  function renderSparkline(color, gradientId) {
    var svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('viewBox', '0 0 320 36');
    svg.setAttribute('preserveAspectRatio', 'none');

    // Generate a gentle random sparkline
    var points = [];
    var y = 28;
    for (var x = 0; x <= 320; x += 15) {
      y = Math.max(3, Math.min(33, y + (Math.random() - 0.55) * 6));
      points.push(x + ',' + Math.round(y));
    }
    var line = points.join(' ');

    var defs = document.createElementNS('http://www.w3.org/2000/svg', 'defs');
    var grad = document.createElementNS('http://www.w3.org/2000/svg', 'linearGradient');
    grad.setAttribute('id', gradientId);
    grad.setAttribute('x1', '0'); grad.setAttribute('y1', '0');
    grad.setAttribute('x2', '0'); grad.setAttribute('y2', '1');
    var s1 = document.createElementNS('http://www.w3.org/2000/svg', 'stop');
    s1.setAttribute('offset', '0%'); s1.setAttribute('stop-color', color); s1.setAttribute('stop-opacity', '.3');
    var s2 = document.createElementNS('http://www.w3.org/2000/svg', 'stop');
    s2.setAttribute('offset', '100%'); s2.setAttribute('stop-color', color); s2.setAttribute('stop-opacity', '0');
    grad.appendChild(s1); grad.appendChild(s2);
    defs.appendChild(grad);
    svg.appendChild(defs);

    // Fill area
    var area = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    area.setAttribute('d', 'M' + line + ' L320,36 0,36Z');
    area.setAttribute('fill', 'url(#' + gradientId + ')');
    svg.appendChild(area);

    // Stroke line
    var stroke = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    stroke.setAttribute('d', 'M' + line);
    stroke.setAttribute('fill', 'none');
    stroke.setAttribute('stroke', color);
    stroke.setAttribute('stroke-width', '1.5');
    svg.appendChild(stroke);

    return svg;
  }

  return {
    render: renderDashboard
  };
})();
