/* ── Broker Connection & Topic Selection Panel ── */

var BrokerPanel = (function() {
  var visible = false;
  var connecting = false;
  var loadingTopics = false;

  function toggle() {
    visible = !visible;
    render();
  }

  function show() { visible = true; render(); }
  function hide() { visible = false; render(); }
  function isVisible() { return visible; }

  function render() {
    var panel = document.getElementById('panel');
    if (!panel) return;

    if (!visible) {
      // Restore default panel content
      Panel.render(State.selectedNode, State.topology);
      return;
    }

    panel.innerHTML = '';
    var container = el('div', { className: 'broker-panel' });

    // Header
    var header = el('div', { className: 'panel-header' });
    var title = document.createElement('h3');
    title.textContent = 'Broker Connection';
    header.appendChild(title);
    var closeBtn = el('button', { className: 'panel-close', onClick: hide }, '\u00d7');
    header.appendChild(closeBtn);
    container.appendChild(header);
    container.appendChild(el('div', { className: 'panel-sub' }, 'Configure Kafka broker and SASL credentials'));

    // Connection form
    container.appendChild(buildConnectionForm());

    // Divider
    container.appendChild(el('hr', { className: 'broker-divider' }));

    // Topic selection
    container.appendChild(buildTopicSection());

    panel.appendChild(container);
  }

  function buildConnectionForm() {
    var form = el('div', { className: 'broker-form' });

    // Load saved config
    var saved = loadSavedConfig();

    // Cluster Name
    form.appendChild(el('div', { className: 'panel-section' }, 'Cluster Name'));
    form.appendChild(el('input', {
      type: 'text',
      className: 'broker-input',
      id: 'broker-cluster-name',
      placeholder: 'e.g. production, staging (optional)',
      value: saved.cluster_name || ''
    }));

    // Bootstrap Servers
    form.appendChild(el('div', { className: 'panel-section' }, 'Bootstrap Servers'));
    var brokersInput = el('input', {
      type: 'text',
      className: 'broker-input',
      id: 'broker-servers',
      placeholder: 'e.g. pkc-xxx.confluent.cloud:9092',
      value: saved.brokers || ''
    });
    form.appendChild(brokersInput);

    // Security Protocol
    form.appendChild(el('div', { className: 'panel-section' }, 'Security Protocol'));
    var protocolSelect = document.createElement('select');
    protocolSelect.className = 'broker-select';
    protocolSelect.id = 'broker-protocol';
    ['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'].forEach(function(p) {
      var opt = document.createElement('option');
      opt.value = p;
      opt.textContent = p;
      if (p === (saved.security_protocol || 'PLAINTEXT')) opt.selected = true;
      protocolSelect.appendChild(opt);
    });
    protocolSelect.addEventListener('change', function() { toggleSaslFields(); });
    form.appendChild(protocolSelect);

    // SASL fields container
    var saslFields = el('div', { id: 'sasl-fields', className: 'broker-sasl-fields' });

    // SASL Mechanism
    saslFields.appendChild(el('div', { className: 'panel-section' }, 'SASL Mechanism'));
    var mechSelect = document.createElement('select');
    mechSelect.className = 'broker-select';
    mechSelect.id = 'broker-mechanism';
    ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'].forEach(function(m) {
      var opt = document.createElement('option');
      opt.value = m;
      opt.textContent = m;
      if (m === (saved.sasl_mechanism || 'PLAIN')) opt.selected = true;
      mechSelect.appendChild(opt);
    });
    saslFields.appendChild(mechSelect);

    // Username (API Key)
    saslFields.appendChild(el('div', { className: 'panel-section' }, 'API Key / Username'));
    saslFields.appendChild(el('input', {
      type: 'text',
      className: 'broker-input',
      id: 'broker-username',
      placeholder: 'API Key',
      value: saved.sasl_username || ''
    }));

    // Password (API Secret)
    saslFields.appendChild(el('div', { className: 'panel-section' }, 'API Secret / Password'));
    saslFields.appendChild(el('input', {
      type: 'password',
      className: 'broker-input',
      id: 'broker-password',
      placeholder: 'API Secret'
    }));

    form.appendChild(saslFields);

    // Connect button
    var btnRow = el('div', { className: 'broker-btn-row' });
    var connectBtn = el('button', {
      className: 'broker-connect-btn',
      id: 'broker-connect-btn',
      onClick: doConnect
    }, 'Connect');
    btnRow.appendChild(connectBtn);
    form.appendChild(btnRow);

    // Status message area
    form.appendChild(el('div', { className: 'broker-status', id: 'broker-status' }));

    // Show/hide SASL fields based on current protocol after DOM build
    setTimeout(toggleSaslFields, 0);

    return form;
  }

  function toggleSaslFields() {
    var protocol = document.getElementById('broker-protocol');
    var saslFields = document.getElementById('sasl-fields');
    if (!protocol || !saslFields) return;
    var isSasl = protocol.value.startsWith('SASL');
    saslFields.style.display = isSasl ? 'block' : 'none';
  }

  function doConnect() {
    if (connecting) return;

    var brokers = (document.getElementById('broker-servers') || {}).value || '';
    var protocol = (document.getElementById('broker-protocol') || {}).value || 'PLAINTEXT';
    var mechanism = (document.getElementById('broker-mechanism') || {}).value || 'PLAIN';
    var username = (document.getElementById('broker-username') || {}).value || '';
    var password = (document.getElementById('broker-password') || {}).value || '';
    var clusterName = (document.getElementById('broker-cluster-name') || {}).value || '';

    if (!brokers.trim()) {
      showStatus('Enter a broker address', 'error');
      return;
    }

    var body = { brokers: brokers.trim() };
    if (clusterName.trim()) {
      body.cluster_name = clusterName.trim();
    }
    if (protocol !== 'PLAINTEXT') {
      body.security_protocol = protocol;
    }
    if (protocol.startsWith('SASL')) {
      body.sasl_mechanism = mechanism;
      body.sasl_username = username;
      body.sasl_password = password;
    }

    connecting = true;
    updateConnectBtn();
    showStatus('Connecting...', 'info');

    var xhr = new XMLHttpRequest();
    xhr.open('POST', '/api/broker', true);
    xhr.setRequestHeader('Content-Type', 'application/json');
    xhr.timeout = 15000;
    xhr.onload = function() {
      connecting = false;
      updateConnectBtn();
      if (xhr.status === 200) {
        try {
          var resp = JSON.parse(xhr.responseText);
          showStatus('Connected to ' + resp.brokers, 'success');
          saveConfig(body);
          State.emit('brokerChanged', resp);
          // Auto-load topics after successful connect
          loadAvailableTopics();
        } catch(e) {
          showStatus('Connected (response parse error)', 'success');
        }
      } else {
        try {
          var err = JSON.parse(xhr.responseText);
          showStatus(err.error || 'Connection failed', 'error');
        } catch(e) {
          showStatus('Connection failed (' + xhr.status + ')', 'error');
        }
      }
    };
    xhr.onerror = function() {
      connecting = false;
      updateConnectBtn();
      showStatus('Network error', 'error');
    };
    xhr.ontimeout = function() {
      connecting = false;
      updateConnectBtn();
      showStatus('Connection timed out', 'error');
    };
    xhr.send(JSON.stringify(body));
  }

  function updateConnectBtn() {
    var btn = document.getElementById('broker-connect-btn');
    if (!btn) return;
    btn.textContent = connecting ? 'Connecting...' : 'Connect';
    btn.disabled = connecting;
  }

  function showStatus(msg, type) {
    var el = document.getElementById('broker-status');
    if (!el) return;
    el.textContent = msg;
    el.className = 'broker-status broker-status-' + (type || 'info');
  }

  // ── Topic Selection ──

  function buildTopicSection() {
    var section = el('div', { className: 'broker-topics' });
    section.appendChild(el('div', { className: 'panel-section' }, 'Topic Filter'));

    var desc = el('div', { className: 'broker-topics-desc' },
      'Select topics to display in the topology. Empty = show all.');
    section.appendChild(desc);

    // Refresh button
    var refreshRow = el('div', { className: 'broker-btn-row' });
    refreshRow.appendChild(el('button', {
      className: 'broker-topic-btn',
      id: 'topic-refresh-btn',
      onClick: loadAvailableTopics
    }, 'Load Topics'));
    refreshRow.appendChild(el('button', {
      className: 'broker-topic-btn broker-topic-btn-clear',
      onClick: clearTopicFilter
    }, 'Clear Filter'));
    section.appendChild(refreshRow);

    // Topic list container
    section.appendChild(el('div', { className: 'broker-topic-list', id: 'topic-list' }));

    // Apply button
    section.appendChild(el('div', { className: 'broker-btn-row' },
      el('button', {
        className: 'broker-connect-btn broker-apply-btn',
        id: 'topic-apply-btn',
        onClick: applyTopicFilter
      }, 'Apply Filter')
    ));

    return section;
  }

  function loadAvailableTopics() {
    if (loadingTopics) return;
    loadingTopics = true;

    var list = document.getElementById('topic-list');
    if (list) list.innerHTML = '<div class="broker-topics-loading">Loading topics...</div>';

    var xhr = new XMLHttpRequest();
    xhr.open('GET', '/api/topics/available', true);
    xhr.timeout = 10000;
    xhr.onload = function() {
      loadingTopics = false;
      if (xhr.status === 200) {
        try {
          var resp = JSON.parse(xhr.responseText);
          renderTopicList(resp.available || [], resp.tracked || []);
          State.setAvailableTopics(resp.available || []);
          State.setTrackedTopics(resp.tracked || []);
        } catch(e) {
          if (list) list.innerHTML = '<div class="broker-topics-loading">Parse error</div>';
        }
      } else {
        if (list) {
          try {
            var err = JSON.parse(xhr.responseText);
            list.innerHTML = '<div class="broker-topics-loading">' + (err.error || 'Error') + '</div>';
          } catch(e) {
            list.innerHTML = '<div class="broker-topics-loading">Error loading topics</div>';
          }
        }
      }
    };
    xhr.onerror = function() {
      loadingTopics = false;
      if (list) list.innerHTML = '<div class="broker-topics-loading">Network error</div>';
    };
    xhr.ontimeout = function() {
      loadingTopics = false;
      if (list) list.innerHTML = '<div class="broker-topics-loading">Timeout</div>';
    };
    xhr.send();
  }

  function renderTopicList(available, tracked) {
    var list = document.getElementById('topic-list');
    if (!list) return;
    list.innerHTML = '';

    if (available.length === 0) {
      list.appendChild(el('div', { className: 'broker-topics-loading' }, 'No topics found'));
      return;
    }

    // Select All / Deselect All
    var controls = el('div', { className: 'broker-topic-controls' });
    controls.appendChild(el('span', {
      className: 'broker-topic-link',
      onClick: function() { setAllCheckboxes(true); }
    }, 'Select All'));
    controls.appendChild(document.createTextNode(' | '));
    controls.appendChild(el('span', {
      className: 'broker-topic-link',
      onClick: function() { setAllCheckboxes(false); }
    }, 'Deselect All'));
    controls.appendChild(el('span', { className: 'broker-topic-count' },
      available.length + ' topic' + (available.length !== 1 ? 's' : '')));
    list.appendChild(controls);

    var trackedSet = {};
    tracked.forEach(function(t) { trackedSet[t] = true; });

    available.forEach(function(topic) {
      var row = el('label', { className: 'broker-topic-row' });
      var cb = document.createElement('input');
      cb.type = 'checkbox';
      cb.className = 'broker-topic-cb';
      cb.value = topic;
      cb.checked = !!trackedSet[topic];
      row.appendChild(cb);
      row.appendChild(document.createTextNode(' ' + topic));
      list.appendChild(row);
    });
  }

  function setAllCheckboxes(checked) {
    var cbs = document.querySelectorAll('.broker-topic-cb');
    for (var i = 0; i < cbs.length; i++) {
      cbs[i].checked = checked;
    }
  }

  function applyTopicFilter() {
    var cbs = document.querySelectorAll('.broker-topic-cb');
    var selected = [];
    var unselected = [];
    for (var i = 0; i < cbs.length; i++) {
      if (cbs[i].checked) {
        selected.push(cbs[i].value);
      } else {
        unselected.push(cbs[i].value);
      }
    }

    // If all are selected or none are selected, clear the filter (show all)
    if (selected.length === 0 || selected.length === cbs.length) {
      clearTopicFilter();
      return;
    }

    // Send the selected topics as the filter
    var xhr = new XMLHttpRequest();
    xhr.open('POST', '/api/topics/filter', true);
    xhr.setRequestHeader('Content-Type', 'application/json');
    xhr.onload = function() {
      if (xhr.status === 200) {
        showStatus('Topic filter applied (' + selected.length + ' topics)', 'success');
        try {
          var resp = JSON.parse(xhr.responseText);
          State.setTrackedTopics(resp.tracked || []);
        } catch(e) {}
      }
    };
    // First clear the existing filter, then set selected ones
    var clearXhr = new XMLHttpRequest();
    clearXhr.open('POST', '/api/topics/filter', true);
    clearXhr.setRequestHeader('Content-Type', 'application/json');
    clearXhr.onload = function() {
      // Now add the selected topics
      xhr.send(JSON.stringify({ topics: selected, enabled: true }));
    };
    clearXhr.send(JSON.stringify({ topics: unselected.concat(selected), enabled: false }));
  }

  function clearTopicFilter() {
    // Get all topics currently in the filter and disable them
    var cbs = document.querySelectorAll('.broker-topic-cb');
    var all = [];
    for (var i = 0; i < cbs.length; i++) {
      all.push(cbs[i].value);
      cbs[i].checked = false;
    }

    if (all.length === 0) return;

    var xhr = new XMLHttpRequest();
    xhr.open('POST', '/api/topics/filter', true);
    xhr.setRequestHeader('Content-Type', 'application/json');
    xhr.onload = function() {
      showStatus('Filter cleared — showing all topics', 'success');
      State.setTrackedTopics([]);
    };
    xhr.send(JSON.stringify({ topics: all, enabled: false }));
  }

  // ── LocalStorage persistence ──

  function saveConfig(body) {
    try {
      var toSave = {
        brokers: body.brokers,
        cluster_name: body.cluster_name || null,
        security_protocol: body.security_protocol || 'PLAINTEXT',
        sasl_mechanism: body.sasl_mechanism || null,
        sasl_username: body.sasl_username || null
        // Never save password
      };
      localStorage.setItem('kfw_broker_config', JSON.stringify(toSave));
    } catch(e) {}
  }

  function loadSavedConfig() {
    try {
      var raw = localStorage.getItem('kfw_broker_config');
      if (raw) return JSON.parse(raw);
    } catch(e) {}
    return {};
  }

  // ── Fetch current broker config on init ──
  function fetchCurrentBroker() {
    var xhr = new XMLHttpRequest();
    xhr.open('GET', '/api/broker', true);
    xhr.timeout = 3000;
    xhr.onload = function() {
      if (xhr.status === 200) {
        try {
          var resp = JSON.parse(xhr.responseText);
          State.setBrokerConfig(resp);
        } catch(e) {}
      }
    };
    xhr.send();
  }

  return {
    toggle: toggle,
    show: show,
    hide: hide,
    isVisible: isVisible,
    render: render,
    fetchCurrentBroker: fetchCurrentBroker,
    loadAvailableTopics: loadAvailableTopics
  };
})();
