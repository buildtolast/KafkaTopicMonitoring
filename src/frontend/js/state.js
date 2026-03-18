/* ── Global reactive state ── */
var State = (function() {
  var listeners = {};

  /* ── Sticky auto-detected producer inventory (localStorage) ── */
  var PRODUCER_INVENTORY_KEY = 'kfw_auto_producers';
  function loadProducerInventory() {
    try { return JSON.parse(localStorage.getItem(PRODUCER_INVENTORY_KEY)) || {}; }
    catch(e) { return {}; }
  }
  function saveProducerInventory(inv) {
    try { localStorage.setItem(PRODUCER_INVENTORY_KEY, JSON.stringify(inv)); }
    catch(e) {}
  }

  /* ── User-assigned producer names (topic → app name) ── */
  var PRODUCER_NAMES_KEY = 'kfw_producer_names';
  function loadProducerNames() {
    try { return JSON.parse(localStorage.getItem(PRODUCER_NAMES_KEY)) || {}; }
    catch(e) { return {}; }
  }
  function saveProducerNames(names) {
    try { localStorage.setItem(PRODUCER_NAMES_KEY, JSON.stringify(names)); }
    catch(e) {}
  }

  /* ── User-assigned consumer/app names (appId → custom name) ── */
  var APP_NAMES_KEY = 'kfw_app_names';
  function loadAppNames() {
    try { return JSON.parse(localStorage.getItem(APP_NAMES_KEY)) || {}; }
    catch(e) { return {}; }
  }
  function saveAppNames(names) {
    try { localStorage.setItem(APP_NAMES_KEY, JSON.stringify(names)); }
    catch(e) {}
  }

  // Merge auto-detected producers that share the same label
  function mergeAutoProducers(nodes, edges) {
    var autoByLabel = {};
    for (var mi = 0; mi < nodes.length; mi++) {
      var mn = nodes[mi];
      if (!(mn.metadata && mn.metadata.auto_detected)) continue;
      if (!autoByLabel[mn.label]) autoByLabel[mn.label] = [];
      autoByLabel[mn.label].push(mn);
    }
    var merged = false;
    for (var mergeLabel in autoByLabel) {
      var group = autoByLabel[mergeLabel];
      if (group.length < 2) continue;
      var keepId = group[0].id;
      var removeIds = {};
      for (var gi = 1; gi < group.length; gi++) {
        removeIds[group[gi].id] = true;
      }
      for (var ei = 0; ei < edges.length; ei++) {
        if (removeIds[edges[ei].source]) edges[ei].source = keepId;
        if (removeIds[edges[ei].target]) edges[ei].target = keepId;
      }
      nodes = nodes.filter(function(n) { return !removeIds[n.id]; });
      merged = true;
    }
    return { nodes: nodes, edges: edges, merged: merged };
  }

  var state = {
    topology: { nodes: [], edges: [] },
    selectedNode: null,
    currentView: 'sankey',
    connected: false,
    lastUpdated: null,
    collectorStatus: null, // { message, step, total_steps }
    collectorWarnings: [], // array of warning strings
    topicPreview: null,    // early topic list before full topology

    /* ── Event system ── */
    on: function(event, callback) {
      if (!listeners[event]) listeners[event] = [];
      listeners[event].push(callback);
    },

    emit: function(event, data) {
      var cbs = listeners[event] || [];
      for (var i = 0; i < cbs.length; i++) {
        try { cbs[i](data); } catch(e) { console.error('State event error:', event, e); }
      }
    },

    /* ── Mutators ── */
    setTopology: function(graph) {
      var nodes = graph.nodes || [];
      var edges = graph.edges || [];

      // --- Sticky auto-detected producers ---
      var inventory = loadProducerInventory();
      var producerNames = loadProducerNames();
      var invChanged = false;

      // 1. Save any new auto-detected producers to inventory
      //    Also apply user-assigned names to auto-detected nodes
      for (var ni = 0; ni < nodes.length; ni++) {
        var n = nodes[ni];
        if (!(n.metadata && n.metadata.auto_detected)) continue;
        for (var ei = 0; ei < edges.length; ei++) {
          var e = edges[ei];
          if (e.source === n.id && e.direction === 'produce') {
            var topic = e.target.replace('topic:', '');
            if (!inventory[topic]) {
              inventory[topic] = { nodeId: n.id, label: n.label, firstSeen: Date.now() };
            }
            inventory[topic].lastSeen = Date.now();
            inventory[topic].lastRate = (e.metrics && e.metrics.messages_per_sec) || 0;
            invChanged = true;
            // Apply user-assigned name if present
            if (producerNames[topic]) {
              n.label = producerNames[topic];
              inventory[topic].label = producerNames[topic];
            }
          }
        }
      }

      // 2. Detect topics that now have a REAL (non-auto-detected) producer
      var topicsWithRealProducers = {};
      for (var ri = 0; ri < edges.length; ri++) {
        if (edges[ri].direction !== 'produce') continue;
        for (var rn = 0; rn < nodes.length; rn++) {
          if (nodes[rn].id === edges[ri].source && !(nodes[rn].metadata && nodes[rn].metadata.auto_detected)) {
            topicsWithRealProducers[edges[ri].target.replace('topic:', '')] = true;
            break;
          }
        }
      }

      // 3. Build lookup of current node IDs and topic IDs
      var nodeIds = {};
      var topicIds = {};
      for (var li = 0; li < nodes.length; li++) {
        nodeIds[nodes[li].id] = true;
        if (nodes[li].kind === 'topic') topicIds[nodes[li].id] = true;
      }

      // 4. Re-inject missing inventory entries or prune stale ones
      for (var invTopic in inventory) {
        if (topicsWithRealProducers[invTopic]) {
          delete inventory[invTopic];
          invChanged = true;
          continue;
        }
        var entry = inventory[invTopic];
        if (nodeIds[entry.nodeId]) continue; // already present
        if (!topicIds['topic:' + invTopic]) {
          delete inventory[invTopic]; // topic removed from cluster
          invChanged = true;
          continue;
        }
        // Re-inject the saved producer node + edge (use user name if assigned)
        var reLabel = producerNames[invTopic] || entry.label;
        nodes.push({
          id: entry.nodeId,
          kind: 'app',
          label: reLabel,
          metadata: { auto_detected: true }
        });
        edges.push({
          source: entry.nodeId,
          target: 'topic:' + invTopic,
          direction: 'produce',
          metrics: { messages_per_sec: 0, bytes_per_sec: 0, lag: null, partitions: [] }
        });
      }

      if (invChanged) saveProducerInventory(inventory);

      // 5. Apply user-assigned app names (consumers and non-auto producers)
      var appNames = loadAppNames();
      for (var ani = 0; ani < nodes.length; ani++) {
        var an = nodes[ani];
        if (an.kind === 'app' && appNames[an.id]) {
          an.label = appNames[an.id];
        }
      }

      // 6. Merge auto-detected producers that share the same user-assigned name
      var merged = mergeAutoProducers(nodes, edges);
      nodes = merged.nodes;
      edges = merged.edges;

      state.topology = { nodes: nodes, edges: edges };
      state.lastUpdated = new Date();
      state.topicPreview = null; // full topology supersedes preview
      // Clear stale selectedNode if the node was removed by merge
      if (state.selectedNode) {
        var stillExists = false;
        for (var si = 0; si < nodes.length; si++) {
          if (nodes[si].id === state.selectedNode) { stillExists = true; break; }
        }
        if (!stillExists) state.selectedNode = null;
      }
      state.emit('topologyChanged', state.topology);
    },

    setView: function(view) {
      if (view !== 'sankey' && view !== 'dashboard') return;
      state.currentView = view;
      try { localStorage.setItem('kw_view', view); } catch(e) {}
      state.emit('viewChanged', view);
    },

    selectNode: function(nodeId) {
      // Toggle off if re-selecting same node
      if (state.selectedNode === nodeId) {
        state.selectedNode = null;
      } else {
        state.selectedNode = nodeId;
      }
      state.emit('nodeSelected', state.selectedNode);
    },

    deselectNode: function() {
      state.selectedNode = null;
      state.emit('nodeSelected', null);
    },

    setConnected: function(val) {
      state.connected = !!val;
      state.emit('connectionChanged', state.connected);
    },

    setCollectorStatus: function(status) {
      state.collectorStatus = status; // null to clear
      state.emit('collectorStatusChanged', status);
    },

    setCollectorWarnings: function(warnings) {
      state.collectorWarnings = warnings || [];
      state.emit('collectorWarningsChanged', warnings);
    },

    setTopicPreview: function(topics) {
      state.topicPreview = topics;
      state.emit('topicPreviewChanged', topics);
    },

    /* ── Broker & topic state ── */
    brokerConfig: null,
    availableTopics: [],
    trackedTopics: [],

    setBrokerConfig: function(config) {
      state.brokerConfig = config;
      state.emit('brokerConfigChanged', config);
    },

    setAvailableTopics: function(topics) {
      state.availableTopics = topics || [];
      state.emit('availableTopicsChanged', state.availableTopics);
    },

    setTrackedTopics: function(topics) {
      state.trackedTopics = topics || [];
      state.emit('trackedTopicsChanged', state.trackedTopics);
    },

    /* ── Producer naming ── */
    setProducerName: function(topic, name) {
      var names = loadProducerNames();
      if (name) {
        names[topic] = name;
      } else {
        delete names[topic];
      }
      saveProducerNames(names);
      // Also update inventory label so re-injection uses it
      var inv = loadProducerInventory();
      if (inv[topic]) {
        inv[topic].label = name || inv[topic].label;
        saveProducerInventory(inv);
      }
      // Re-apply to current topology nodes
      var topo = state.topology;
      var topoNodes = topo.nodes;
      var topoEdges = topo.edges;
      for (var i = 0; i < topoNodes.length; i++) {
        var n = topoNodes[i];
        if (n.metadata && n.metadata.auto_detected) {
          for (var j = 0; j < topoEdges.length; j++) {
            var e = topoEdges[j];
            if (e.source === n.id && e.direction === 'produce') {
              var t = e.target.replace('topic:', '');
              if (t === topic) {
                n.label = name || n.label;
              }
            }
          }
        }
      }
      // Merge producers that now share the same name
      var merged = mergeAutoProducers(topoNodes, topoEdges);
      state.topology = { nodes: merged.nodes, edges: merged.edges };
      // If selected node was removed by merge, deselect it
      if (state.selectedNode) {
        var found = false;
        for (var si = 0; si < merged.nodes.length; si++) {
          if (merged.nodes[si].id === state.selectedNode) { found = true; break; }
        }
        if (!found) state.selectedNode = null;
      }
      state.emit('topologyChanged', state.topology);
    },

    getProducerName: function(topic) {
      var names = loadProducerNames();
      return names[topic] || null;
    },

    /* ── App/consumer naming ── */
    setAppName: function(appId, name) {
      var names = loadAppNames();
      if (name) {
        names[appId] = name;
      } else {
        delete names[appId];
      }
      saveAppNames(names);
      // Re-apply to current topology
      var topo = state.topology;
      for (var i = 0; i < topo.nodes.length; i++) {
        if (topo.nodes[i].id === appId) {
          topo.nodes[i].label = name || topo.nodes[i].id.replace('app:', '');
        }
      }
      state.topology = { nodes: topo.nodes, edges: topo.edges };
      state.emit('topologyChanged', state.topology);
    },

    getAppName: function(appId) {
      var names = loadAppNames();
      return names[appId] || null;
    },

    /* ── Derived helpers ── */
    getNode: function(id) {
      var nodes = state.topology.nodes;
      for (var i = 0; i < nodes.length; i++) {
        if (nodes[i].id === id) return nodes[i];
      }
      return null;
    },

    getEdgesForNode: function(id) {
      var edges = state.topology.edges;
      var result = [];
      for (var i = 0; i < edges.length; i++) {
        if (edges[i].source === id || edges[i].target === id) result.push(edges[i]);
      }
      return result;
    },

    getApps: function() {
      return state.topology.nodes.filter(function(n) { return n.kind === 'app'; });
    },

    getTopics: function() {
      return state.topology.nodes.filter(function(n) { return n.kind === 'topic'; });
    }
  };

  return state;
})();
