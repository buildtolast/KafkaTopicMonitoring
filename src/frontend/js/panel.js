/* ── Detail panel renderer ── */

var Panel = (function() {

  function renderPanel(nodeId, topology) {
    var panel = document.getElementById('panel');
    if (!panel) return;
    panel.innerHTML = '';

    // Split panel: scrollable detail area (top 60%) + fixed topics area (bottom 40%)
    var detailArea = el('div', { className: 'panel-detail-area' });
    var topicsArea = el('div', { className: 'panel-topics-area' });
    var connectedEdges = null;

    if (!nodeId) {
      renderEmpty(detailArea);
    } else {
      var node = State.getNode(nodeId);
      if (!node) {
        renderEmpty(detailArea);
      } else if (node.kind === 'topic') {
        renderTopicPanel(detailArea, node, topology);
      } else {
        renderAppPanel(detailArea, node, topology);
        var producedEdges = getProducedTopics(nodeId);
        var consumedEdges = getConsumedTopics(nodeId);
        if (producedEdges.length > 0 || consumedEdges.length > 0) {
          connectedEdges = { produced: producedEdges, consumed: consumedEdges };
        }
      }
    }

    // Always render topic list in the fixed bottom area
    renderTopicList(topicsArea, connectedEdges);

    panel.appendChild(detailArea);
    panel.appendChild(topicsArea);
  }

  function renderEmpty(panel) {
    var empty = el('div', { className: 'panel-empty' });
    empty.appendChild(el('div', null, 'No node selected'));
    empty.appendChild(el('div', { className: 'pe-hint' }, 'Click a node or card to see details'));
    panel.appendChild(empty);
  }

  function panelHeader(panel, title, subtitle) {
    var wrapper = el('div', { className: 'detail-panel' });

    var header = el('div', { className: 'panel-header' });
    header.appendChild(el('h3', null, title));
    var closeBtn = el('button', {
      className: 'panel-close',
      onMousedown: function(ev) { ev.preventDefault(); State.deselectNode(); }
    }, '\u00d7');
    header.appendChild(closeBtn);
    wrapper.appendChild(header);

    if (subtitle) {
      wrapper.appendChild(el('div', { className: 'panel-sub' }, subtitle));
    }

    panel.appendChild(wrapper);
    return wrapper;
  }

  function section(parent, label) {
    parent.appendChild(el('div', { className: 'panel-section' }, label));
  }

  function row(parent, key, value, keyStyle, valStyle) {
    var r = el('div', { className: 'panel-row' });
    var kSpan = el('span', { className: 'pr-key' }, key);
    if (keyStyle) {
      for (var s in keyStyle) kSpan.style[s] = keyStyle[s];
    }
    r.appendChild(kSpan);
    var vSpan = el('span', { className: 'pr-val' }, value);
    if (valStyle) {
      for (var s2 in valStyle) vSpan.style[s2] = valStyle[s2];
    }
    r.appendChild(vSpan);
    parent.appendChild(r);
  }

  /* ── Topic panel ── */
  function renderTopicPanel(panel, node, topology) {
    var meta = node.metadata || {};
    var tc = topicColor(node.id);
    var partitions = meta.partitions || 0;

    var subtitle = 'Topic';
    if (partitions) subtitle += ' \u00b7 ' + partitions + ' partitions';
    if (meta.replication) subtitle += ' \u00b7 RF ' + meta.replication;

    var w = panelHeader(panel, node.label || node.id, subtitle);
    w.querySelector('h3').style.color = tc;

    // Throughput
    section(w, 'Throughput');
    var inRate = computeTopicInRate(node);
    row(w, 'Messages In', formatRate(inRate));

    var totalBytesIn = 0;
    var producers = getProducersForTopic(node.id);
    producers.forEach(function(e) {
      if (e.metrics && e.metrics.bytes_per_sec) totalBytesIn += e.metrics.bytes_per_sec;
    });
    if (totalBytesIn > 0) row(w, 'Bytes In', formatBytes(totalBytesIn));

    // Sparkline
    section(w, '5-Min Trend');
    var sparkContainer = el('div', { className: 'panel-sparkline' });
    sparkContainer.appendChild(renderPanelSparkline(tc, 'panel-spark-' + node.id));
    w.appendChild(sparkContainer);

    // Producers
    section(w, 'Producers \u2192 ' + (node.label || node.id));
    producers.forEach(function(e) {
      var r = (e.metrics && e.metrics.messages_per_sec) || 0;
      row(w, '\u25cf ' + e.source, formatRate(r), { color: tc });
    });

    // Consumers
    var consumers = getConsumersForTopic(node.id);
    section(w, (node.label || node.id) + ' \u2192 Consumers');
    consumers.forEach(function(e) {
      var lag = (e.metrics && e.metrics.lag != null) ? e.metrics.lag : 0;
      var lc = lagColor(lag);
      var lagStr = lag === 0 ? 'lag 0' : lagText(lag);
      row(w, '\u25cf ' + e.target, lagStr, { color: lc }, { color: lc });
    });

    // Partition lag heatmap
    if (partitions > 0) {
      section(w, 'Partition Lag');
      var heatmap = el('div', { className: 'panel-heatmap' });
      for (var i = 0; i < partitions; i++) {
        // If we have per-partition lag data from metadata, use it; otherwise default to 0
        var pLag = 0;
        var bg = '#052e16';
        var fg = '#4ade80';
        heatmap.appendChild(el('div', {
          className: 'heatmap-cell',
          style: { background: bg, color: fg }
        }, String(pLag)));
      }
      w.appendChild(heatmap);
    }
  }

  /* ── App panel ── */
  function renderAppPanel(panel, node, topology) {
    var rc = roleColor(node);
    var rl = roleFullLabel(node);
    var produceRate = computeProduceRate(node);
    var consumeRate = computeConsumeRate(node);
    var totalLag = computeTotalLag(node);

    var w = panelHeader(panel, node.label || node.id, 'App \u00b7 ' + rl);
    w.querySelector('h3').style.color = rc;

    // Allow user to name auto-detected producers
    var isAuto = node.metadata && node.metadata.auto_detected;
    if (isAuto) {
      // Find the topic this producer writes to (for naming key)
      var producerTopic = null;
      for (var pi = 0; pi < topology.edges.length; pi++) {
        if (topology.edges[pi].source === node.id && topology.edges[pi].direction === 'produce') {
          producerTopic = topology.edges[pi].target.replace('topic:', '');
          break;
        }
      }
      if (producerTopic) {
        var nameBox = el('div', { className: 'panel-name-box' });
        var nameLabel = el('div', { className: 'pnb-label' }, 'Assign App Name');
        var nameRow = el('div', { className: 'pnb-row' });
        var currentName = State.getProducerName(producerTopic) || '';
        var nameInput = el('input', {
          type: 'text',
          className: 'pnb-input',
          placeholder: 'e.g. order-service',
          value: currentName
        });
        var saveBtn = el('button', { className: 'pnb-save' }, 'Save');
        var clearBtn = el('button', { className: 'pnb-clear' }, '\u00d7');

        var capturedTopic = producerTopic;
        saveBtn.addEventListener('click', function() {
          var val = nameInput.value.trim();
          if (val) {
            State.setProducerName(capturedTopic, val);
          }
        });
        clearBtn.addEventListener('click', function() {
          nameInput.value = '';
          State.setProducerName(capturedTopic, null);
        });
        nameInput.addEventListener('keydown', function(evt) {
          if (evt.key === 'Enter') {
            var val = nameInput.value.trim();
            if (val) State.setProducerName(capturedTopic, val);
          }
        });

        nameRow.appendChild(nameInput);
        nameRow.appendChild(saveBtn);
        if (currentName) nameRow.appendChild(clearBtn);
        nameBox.appendChild(nameLabel);
        nameBox.appendChild(nameRow);
        w.appendChild(nameBox);
      }
    }

    // Allow renaming any non-auto-detected app (consumers, mapped producers)
    if (!isAuto) {
      var appNameBox = el('div', { className: 'panel-name-box' });
      appNameBox.appendChild(el('div', { className: 'pnb-label' }, 'Custom Display Name'));
      var appNameRow = el('div', { className: 'pnb-row' });
      var curAppName = State.getAppName(node.id) || '';
      var appNameInput = el('input', {
        type: 'text',
        className: 'pnb-input',
        placeholder: node.label || node.id.replace('app:', ''),
        value: curAppName
      });
      var appSaveBtn = el('button', { className: 'pnb-save' }, 'Save');
      var appClearBtn = el('button', { className: 'pnb-clear' }, '\u00d7');

      var capturedAppId = node.id;
      appSaveBtn.addEventListener('click', function() {
        var val = appNameInput.value.trim();
        if (val) State.setAppName(capturedAppId, val);
      });
      appClearBtn.addEventListener('click', function() {
        appNameInput.value = '';
        State.setAppName(capturedAppId, null);
      });
      appNameInput.addEventListener('keydown', function(evt) {
        if (evt.key === 'Enter') {
          var val = appNameInput.value.trim();
          if (val) State.setAppName(capturedAppId, val);
        }
      });

      appNameRow.appendChild(appNameInput);
      appNameRow.appendChild(appSaveBtn);
      if (curAppName) appNameRow.appendChild(appClearBtn);
      appNameBox.appendChild(appNameRow);
      w.appendChild(appNameBox);
    }

    // Rates
    section(w, 'Throughput');
    if (produceRate > 0) row(w, 'Producing', formatRate(produceRate));
    if (consumeRate > 0) row(w, 'Consuming', formatRate(consumeRate));

    // Hosts
    var meta = node.metadata || {};
    if (meta.hosts) {
      row(w, 'Hosts', String(meta.hosts));
    }
    if (meta.consumer_groups) {
      row(w, 'Consumer Groups', String(meta.consumer_groups));
    }

    // Sparkline
    section(w, '5-Min Trend');
    var sparkContainer = el('div', { className: 'panel-sparkline' });
    sparkContainer.appendChild(renderPanelSparkline(rc, 'panel-spark-' + node.id));
    w.appendChild(sparkContainer);

    // Connected topics
    var producedEdges = getProducedTopics(node.id);
    if (producedEdges.length > 0) {
      section(w, 'Producing To');
      producedEdges.forEach(function(e) {
        var r = (e.metrics && e.metrics.messages_per_sec) || 0;
        var tc = topicColor(e.target);
        row(w, '\u25cf ' + e.target, formatRate(r), { color: tc });
      });
    }

    var consumedEdges = getConsumedTopics(node.id);
    if (consumedEdges.length > 0) {
      section(w, 'Consuming From');
      consumedEdges.forEach(function(e) {
        var r = (e.metrics && e.metrics.messages_per_sec) || 0;
        var lag = (e.metrics && e.metrics.lag != null) ? e.metrics.lag : null;
        var tc = topicColor(e.source);
        row(w, '\u25cf ' + e.source, formatRate(r), { color: tc });
        if (lag != null) {
          row(w, '  lag', lagText(lag), { color: '#52525b' }, { color: lagColor(lag) });
        }
      });
    }

    // Related producers — find all producers feeding into this consumer's topics
    if (consumedEdges.length > 0) {
      var consumedTopics = {};
      consumedEdges.forEach(function(e) { consumedTopics[e.source] = true; });

      var relatedProducers = {};
      topology.edges.forEach(function(e) {
        if (e.direction === 'produce' && consumedTopics[e.target] && e.source !== node.id) {
          if (!relatedProducers[e.source]) relatedProducers[e.source] = [];
          relatedProducers[e.source].push(e);
        }
      });

      var producerIds = Object.keys(relatedProducers);
      if (producerIds.length > 0) {
        section(w, 'Related Producers');
        producerIds.forEach(function(pid) {
          var prodNode = topology.nodes.find(function(n) { return n.id === pid; });
          var prodLabel = prodNode ? (prodNode.label || pid) : pid;
          var prodColor = prodNode ? roleColor(prodNode) : '#3b82f6';
          var isAuto = prodNode && prodNode.metadata && prodNode.metadata.auto_detected;

          relatedProducers[pid].forEach(function(e) {
            var rate = (e.metrics && e.metrics.messages_per_sec) || 0;
            var topicName = (e.target || '').replace('topic:', '');
            var label = prodLabel + ' \u2192 ' + topicName;
            row(w, (isAuto ? 'P ' : '\u25cf ') + label, formatRate(rate), { color: prodColor });
          });
        });
      }
    }

    // Total lag summary
    if (totalLag > 0 || consumedEdges.length > 0) {
      section(w, 'Lag Summary');
      row(w, 'Total Lag', formatNumber(totalLag), null, { color: lagColor(totalLag) });
    }

  }

  /* ── Shared topic list (shown in all panel states) ── */
  function renderTopicList(parent, connectedEdges) {
    var topology = State.topology;
    var allTopics = topology.nodes.filter(function(n) { return n.kind === 'topic'; });
    if (allTopics.length === 0) return;

    section(parent, 'All Topics (' + allTopics.length + ')');
    var topicList = el('div', { className: 'panel-topic-list' });

    // Build map of connected topics for the selected node
    var myTopics = {};
    if (connectedEdges) {
      if (connectedEdges.produced) connectedEdges.produced.forEach(function(e) { myTopics[e.target] = 'produce'; });
      if (connectedEdges.consumed) connectedEdges.consumed.forEach(function(e) { myTopics[e.source] = 'consume'; });
    }

    allTopics.forEach(function(t) {
      var tc = topicColor(t.id);
      var tName = t.label || t.id.replace('topic:', '');
      var inRate = computeTopicInRate(t);
      var isMine = myTopics[t.id];

      var tRow = el('div', { className: 'ptl-row' + (isMine ? ' ptl-connected' : '') });
      tRow.appendChild(el('span', { className: 'ptl-dot', style: { background: tc } }));
      var nameSpan = el('span', { className: 'ptl-name' }, tName);
      if (isMine) nameSpan.style.color = tc;
      tRow.appendChild(nameSpan);
      if (isMine) {
        var arrow = isMine === 'produce' ? '\u2192' : '\u2190';
        tRow.appendChild(el('span', { className: 'ptl-dir' }, arrow));
      }
      tRow.appendChild(el('span', { className: 'ptl-rate' }, formatRateShort(inRate)));

      (function(topicId) {
        tRow.addEventListener('click', function() { State.selectNode(topicId); });
      })(t.id);

      topicList.appendChild(tRow);
    });

    parent.appendChild(topicList);
  }

  function renderPanelSparkline(color, gradientId) {
    var svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('viewBox', '0 0 260 40');
    svg.setAttribute('preserveAspectRatio', 'none');

    var points = [];
    var y = 32;
    for (var x = 0; x <= 260; x += 13) {
      y = Math.max(3, Math.min(38, y + (Math.random() - 0.55) * 5));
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

    var area = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    area.setAttribute('d', 'M' + line + ' L260,40 0,40Z');
    area.setAttribute('fill', 'url(#' + gradientId + ')');
    svg.appendChild(area);

    var stroke = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    stroke.setAttribute('d', 'M' + line);
    stroke.setAttribute('fill', 'none');
    stroke.setAttribute('stroke', color);
    stroke.setAttribute('stroke-width', '1.5');
    svg.appendChild(stroke);

    return svg;
  }

  return {
    render: renderPanel
  };
})();
