/* ── Global reactive state ── */
var State = (function() {
  var listeners = {};

  var state = {
    topology: { nodes: [], edges: [] },
    selectedNode: null,
    currentView: 'sankey',
    connected: false,
    lastUpdated: null,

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
      state.topology = {
        nodes: graph.nodes || [],
        edges: graph.edges || []
      };
      state.lastUpdated = new Date();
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
