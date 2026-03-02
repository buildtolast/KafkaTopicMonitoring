/* ── Application wiring ── */

var App = (function() {

  function initApp() {
    // Build the topbar
    buildTopbar();

    // Build the canvas containers (sankey + dashboard)
    buildCanvas();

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
    });

    State.on('viewChanged', function(view) {
      switchView(view);
      // Re-render the active view
      rerender(State.topology);
    });

    State.on('nodeSelected', function(nodeId) {
      Panel.render(nodeId, State.topology);
      // Update selected state on sankey nodes
      var svg = document.querySelector('.sankey-svg');
      if (svg) {
        var groups = svg.querySelectorAll('.sankey-node');
        for (var i = 0; i < groups.length; i++) {
          if (groups[i].getAttribute('data-node-id') === nodeId) {
            groups[i].classList.add('selected');
          } else {
            groups[i].classList.remove('selected');
          }
        }
      }
    });

    State.on('connectionChanged', function(connected) {
      updateConnectionStatus(connected);
    });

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
