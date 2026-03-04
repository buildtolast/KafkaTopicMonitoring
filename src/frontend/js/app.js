/* ── Application wiring ── */

var App = (function() {

  function initApp() {
    // Build the topbar
    buildTopbar();

    // Build the canvas containers (sankey + dashboard)
    buildCanvas();

    // Install resizable panel handle
    initPanelResize();

    // Fetch server config for default layout
    fetchConfig(function(config) {
      var savedView = null;
      try { savedView = localStorage.getItem('kw_view'); } catch(e) {}
      var defaultView = savedView || (config && config.default_layout) || 'sankey';
      State.setView(defaultView);
    });

    // ── Event listeners ──
    State.on('topologyChanged', function(topo) {
      rerender(topo);
      updateTopbarStats(topo);
      updateTopicLegend(topo);
      // Re-render detail panel so it stays in sync (e.g. after producer rename/merge)
      if (State.selectedNode) {
        Panel.render(State.selectedNode, topo);
      }
    });

    State.on('viewChanged', function(view) {
      switchView(view);
      // Re-render the active view
      rerender(State.topology);
    });

    State.on('nodeSelected', function(nodeId) {
      // Close broker panel if node is selected
      if (nodeId && BrokerPanel.isVisible()) {
        BrokerPanel.hide();
        updateGearIcon(false);
      }
      Panel.render(nodeId, State.topology);
      // Re-render sankey to apply/remove focus mode
      if (State.currentView === 'sankey') {
        Sankey.render(State.topology || { nodes: [], edges: [] });
      }
    });

    State.on('connectionChanged', function(connected) {
      updateConnectionStatus(connected);
    });

    // Escape key deselects the current node
    document.addEventListener('keydown', function(ev) {
      if (ev.key === 'Escape' && State.selectedNode) {
        State.deselectNode();
      }
    });

    // Fetch current broker config
    BrokerPanel.fetchCurrentBroker();

    // Show empty panel initially
    Panel.render(null, State.topology);
  }

  function buildTopbar() {
    var topbar = document.getElementById('topbar');
    if (!topbar) return;

    // Logo
    var logo = el('div', { className: 'topbar-logo' });
    logo.innerHTML = 'KafkaWorkflow <span>Topology</span>';
    topbar.appendChild(logo);

    // Cluster badge
    topbar.appendChild(el('div', { className: 'topbar-cluster', id: 'cluster-badge' }, '...'));

    // Tabs
    var tabs = el('div', { className: 'topbar-tabs' });
    var sankeyTab = el('div', {
      className: 'topbar-tab',
      id: 'tab-sankey',
      onClick: function() { State.setView('sankey'); }
    }, 'Sankey');
    var dashTab = el('div', {
      className: 'topbar-tab',
      id: 'tab-dashboard',
      onClick: function() { State.setView('dashboard'); }
    }, 'Dashboard');
    tabs.appendChild(sankeyTab);
    tabs.appendChild(dashTab);
    topbar.appendChild(tabs);

    // Spacer
    topbar.appendChild(el('div', { className: 'topbar-spacer' }));

    // Stats
    topbar.appendChild(statEl('stat-apps', '0', 'Apps'));
    topbar.appendChild(statEl('stat-topics', '0', 'Topics'));
    topbar.appendChild(statEl('stat-rate', '0', 'msg/s'));

    // Live indicator
    var live = el('div', { className: 'topbar-live', id: 'live-indicator' });
    live.appendChild(el('div', { className: 'live-dot disconnected', id: 'live-dot' }));
    live.appendChild(document.createTextNode('LIVE'));
    topbar.appendChild(live);

    // Gear icon (broker settings)
    var gear = el('button', {
      className: 'topbar-gear',
      id: 'topbar-gear',
      title: 'Broker Connection Settings',
      onClick: function() {
        BrokerPanel.toggle();
        updateGearIcon(BrokerPanel.isVisible());
      }
    }, '\u2699');
    topbar.appendChild(gear);
  }

  function updateGearIcon(active) {
    var gear = document.getElementById('topbar-gear');
    if (!gear) return;
    if (active) {
      gear.classList.add('active');
    } else {
      gear.classList.remove('active');
    }
  }

  function statEl(id, value, label) {
    var s = el('div', { className: 'topbar-stat' });
    s.appendChild(el('div', { className: 'stat-value', id: id }, value));
    s.appendChild(el('div', { className: 'stat-label' }, label));
    return s;
  }

  function buildCanvas() {
    var canvas = document.getElementById('canvas');
    if (!canvas) return;

    // Sankey container
    canvas.appendChild(el('div', { className: 'sankey-view', id: 'sankey-container' }));

    // Dashboard container
    canvas.appendChild(el('div', { className: 'dashboard-view view-hidden', id: 'dashboard-container' }));

    // Topic legend panel (bottom-right, outside view containers)
    canvas.appendChild(el('div', { className: 'topic-legend-panel', id: 'topic-legend' }));
  }

  function switchView(view) {
    var sankeyEl = document.getElementById('sankey-container');
    var dashEl = document.getElementById('dashboard-container');
    var sankeyTab = document.getElementById('tab-sankey');
    var dashTab = document.getElementById('tab-dashboard');

    if (!sankeyEl || !dashEl) return;

    if (view === 'sankey') {
      sankeyEl.classList.remove('view-hidden');
      dashEl.classList.add('view-hidden');
      if (sankeyTab) sankeyTab.classList.add('active');
      if (dashTab) dashTab.classList.remove('active');
    } else {
      sankeyEl.classList.add('view-hidden');
      dashEl.classList.remove('view-hidden');
      if (sankeyTab) sankeyTab.classList.remove('active');
      if (dashTab) dashTab.classList.add('active');
    }
  }

  function rerender(topology) {
    if (State.currentView === 'sankey') {
      Sankey.render(topology);
    } else {
      Dashboard.render(topology);
    }
  }

  function updateTopbarStats(topology) {
    var apps = topology.nodes.filter(function(n) { return n.kind === 'app'; });
    var topics = topology.nodes.filter(function(n) { return n.kind === 'topic'; });
    var totalRate = 0;
    topology.edges.forEach(function(e) {
      if (e.direction === 'produce') {
        totalRate += (e.metrics && e.metrics.messages_per_sec) || 0;
      }
    });

    var appsEl = document.getElementById('stat-apps');
    var topicsEl = document.getElementById('stat-topics');
    var rateEl = document.getElementById('stat-rate');
    if (appsEl) appsEl.textContent = String(apps.length);
    if (topicsEl) topicsEl.textContent = String(topics.length);
    if (rateEl) rateEl.textContent = formatNumber(Math.round(totalRate));
  }

  function updateTopicLegend(topology) {
    var panel = document.getElementById('topic-legend');
    if (!panel) return;
    var topics = topology.nodes.filter(function(n) { return n.kind === 'topic'; });
    if (topics.length === 0) { panel.innerHTML = ''; return; }

    var MAX = 15;
    var shown = topics.slice(0, MAX);
    var more = topics.length - MAX;

    var html = '<div class="tl-header">TOPICS</div>';
    shown.forEach(function(t) {
      var c = topicColor(t.id);
      var rate = (t.metadata && t.metadata.messages_in_sec) || 0;
      html += '<div class="tl-row">'
        + '<span class="tl-dot" style="background:' + c + '"></span>'
        + '<span class="tl-name">' + (t.label || t.id.replace('topic:', '')) + '</span>'
        + '<span class="tl-rate">' + formatRateShort(rate) + '</span>'
        + '</div>';
    });
    if (more > 0) html += '<div class="tl-more">+' + more + ' more</div>';
    panel.innerHTML = html;
  }

  function updateConnectionStatus(connected) {
    var dot = document.getElementById('live-dot');
    var indicator = document.getElementById('live-indicator');
    if (dot) {
      if (connected) {
        dot.classList.remove('disconnected');
      } else {
        dot.classList.add('disconnected');
      }
    }
    if (indicator) {
      indicator.style.color = connected ? '#22c55e' : '#ef4444';
    }
  }

  /* ── Resizable panel ── */
  function initPanelResize() {
    var main = document.getElementById('main');
    var panel = document.getElementById('panel');
    if (!main || !panel) return;

    // Restore persisted width
    var savedW = null;
    try { savedW = localStorage.getItem('kfw_panel_w'); } catch(e) {}
    if (savedW) {
      var w = parseInt(savedW, 10);
      if (w >= 180 && w <= 500) {
        panel.style.width = w + 'px';
      }
    }

    // Insert resize handle before #panel
    var handle = document.createElement('div');
    handle.className = 'panel-resize-handle';
    main.insertBefore(handle, panel);

    var startX = 0;
    var startW = 0;
    var lastClientX = 0;
    var rafId = null;

    function computeWidth(clientX) {
      var dx = startX - clientX;
      return Math.max(180, Math.min(500, startW + dx));
    }

    function onMouseDown(e) {
      e.preventDefault();
      startX = e.clientX;
      lastClientX = e.clientX;
      startW = panel.offsetWidth;
      handle.classList.add('dragging');
      document.body.classList.add('panel-resizing');
      document.addEventListener('mousemove', onMouseMove);
      document.addEventListener('mouseup', onMouseUp);
    }

    function onMouseMove(e) {
      lastClientX = e.clientX;
      if (rafId) return;
      rafId = requestAnimationFrame(function() {
        panel.style.width = computeWidth(lastClientX) + 'px';
        rafId = null;
      });
    }

    function onMouseUp(e) {
      handle.classList.remove('dragging');
      document.body.classList.remove('panel-resizing');
      document.removeEventListener('mousemove', onMouseMove);
      document.removeEventListener('mouseup', onMouseUp);
      if (rafId) { cancelAnimationFrame(rafId); rafId = null; }

      // Apply final width from last known mouse position
      var finalW = computeWidth(e.clientX);
      panel.style.width = finalW + 'px';

      // Persist and re-render sankey to pick up new container width
      try { localStorage.setItem('kfw_panel_w', String(finalW)); } catch(e2) {}
      if (State.currentView === 'sankey') {
        Sankey.render(State.topology || { nodes: [], edges: [] });
      }
    }

    handle.addEventListener('mousedown', onMouseDown);

    // Double-click handle to reset to default
    handle.addEventListener('dblclick', function() {
      panel.style.width = '';
      try { localStorage.removeItem('kfw_panel_w'); } catch(e) {}
      if (State.currentView === 'sankey') {
        Sankey.render(State.topology || { nodes: [], edges: [] });
      }
    });
  }

  function fetchConfig(callback) {
    try {
      var xhr = new XMLHttpRequest();
      xhr.open('GET', '/api/config', true);
      xhr.timeout = 3000;
      xhr.onload = function() {
        if (xhr.status === 200) {
          try {
            var config = JSON.parse(xhr.responseText);
            callback(config);
          } catch(e) {
            callback(null);
          }
        } else {
          callback(null);
        }
      };
      xhr.onerror = function() { callback(null); };
      xhr.ontimeout = function() { callback(null); };
      xhr.send();
    } catch(e) {
      callback(null);
    }
  }

  return {
    init: initApp
  };
})();
