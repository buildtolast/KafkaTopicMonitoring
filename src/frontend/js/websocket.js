/* ── WebSocket client with auto-reconnect ── */
var WS = (function() {
  var ws = null;
  var reconnectDelay = 1000;
  var maxDelay = 30000;
  var reconnectTimer = null;
  var wasConnected = false;
  var reconnectAttempts = 0;

  function connect() {
    var protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
    var url = protocol + '//' + location.host + '/ws';

    try {
      ws = new WebSocket(url);
    } catch(e) {
      if (reconnectAttempts === 0) console.error('WebSocket creation failed:', e);
      scheduleReconnect();
      return;
    }

    ws.onopen = function() {
      if (wasConnected || reconnectAttempts > 0) {
        console.log('WebSocket reconnected after ' + reconnectAttempts + ' attempts');
      } else {
        console.log('WebSocket connected');
      }
      reconnectDelay = 1000;
      reconnectAttempts = 0;
      wasConnected = true;
      State.setConnected(true);
    };

    ws.onmessage = function(evt) {
      try {
        var msg = JSON.parse(evt.data);
        handleMessage(msg);
      } catch(e) {
        console.error('WebSocket message parse error:', e);
      }
    };

    ws.onclose = function(evt) {
      if (reconnectAttempts === 0) {
        console.log('WebSocket disconnected, retrying every ' + Math.round(reconnectDelay / 1000) + 's…');
      }
      State.setConnected(false);
      scheduleReconnect();
    };

    ws.onerror = function() {
      // Suppress — onclose will handle reconnect
    };
  }

  function handleMessage(msg) {
    switch (msg.type) {
      case 'topology_snapshot':
        if (msg.graph) {
          State.setCollectorStatus(null); // clear status once data arrives
          State.setTopology(msg.graph);
        }
        break;

      case 'metrics_update':
        // Apply incremental metrics updates to existing topology
        applyMetricsUpdate(msg);
        break;

      case 'collector_status':
        State.setCollectorStatus({
          message: msg.message,
          step: msg.step,
          total_steps: msg.total_steps,
          detail: msg.detail || null
        });
        break;

      case 'topic_preview':
        // Early topic list — render topic nodes in the center column
        // while watermarks/groups are still being fetched.
        // Only apply if we don't have a full topology yet.
        if (msg.topics && msg.topics.length > 0 && State.topology.nodes.length === 0) {
          State.setTopicPreview(msg.topics);
        }
        break;

      case 'collector_warnings':
        if (msg.warnings && msg.warnings.length > 0) {
          State.setCollectorWarnings(msg.warnings);
        }
        break;

      default:
        console.log('Unknown WS message type:', msg.type);
    }
  }

  function applyMetricsUpdate(msg) {
    var topo = State.topology;
    var changed = false;

    // Update node metrics
    if (msg.node_metrics) {
      for (var nodeId in msg.node_metrics) {
        for (var i = 0; i < topo.nodes.length; i++) {
          if (topo.nodes[i].id === nodeId) {
            var updates = msg.node_metrics[nodeId];
            if (!topo.nodes[i].metadata) topo.nodes[i].metadata = {};
            for (var k in updates) {
              topo.nodes[i].metadata[k] = updates[k];
            }
            changed = true;
            break;
          }
        }
      }
    }

    // Update edge metrics
    if (msg.edge_metrics) {
      for (var edgeKey in msg.edge_metrics) {
        // edgeKey format: "source->target"
        var parts = edgeKey.split('->');
        if (parts.length === 2) {
          for (var j = 0; j < topo.edges.length; j++) {
            if (topo.edges[j].source === parts[0] && topo.edges[j].target === parts[1]) {
              var mUpdates = msg.edge_metrics[edgeKey];
              if (!topo.edges[j].metrics) topo.edges[j].metrics = {};
              for (var mk in mUpdates) {
                topo.edges[j].metrics[mk] = mUpdates[mk];
              }
              changed = true;
              break;
            }
          }
        }
      }
    }

    if (changed) {
      State.lastUpdated = new Date();
      State.emit('topologyChanged', topo);
    }
  }

  function scheduleReconnect() {
    if (reconnectTimer) return;
    reconnectAttempts++;
    reconnectTimer = setTimeout(function() {
      reconnectTimer = null;
      reconnectDelay = Math.min(reconnectDelay * 2, maxDelay);
      connect();
    }, reconnectDelay);
  }

  return {
    connect: connect
  };
})();
