/* ── Startup Wizard ── */

var Wizard = (function() {

  var onComplete = null;
  var connecting = false;
  var loadingTopics = false;

  /* ── Topology flow logo SVG ── */
  var LOGO_SVG = [
    '<svg viewBox="0 0 120 80" fill="none" xmlns="http://www.w3.org/2000/svg">',
    // Producer circles (left)
    '<circle cx="12" cy="16" r="6" stroke="#a78bfa" stroke-width="1.5" fill="#1e1b4b"/>',
    '<circle cx="12" cy="40" r="6" stroke="#a78bfa" stroke-width="1.5" fill="#1e1b4b"/>',
    '<circle cx="12" cy="64" r="6" stroke="#a78bfa" stroke-width="1.5" fill="#1e1b4b"/>',
    // Central hexagon (Kafka broker)
    '<polygon points="60,18 74,27 74,45 60,54 46,45 46,27" stroke="#a78bfa" stroke-width="1.8" fill="#1e1b4b"/>',
    '<text x="60" y="40" text-anchor="middle" font-size="12" font-weight="700" fill="#a78bfa">K</text>',
    // Consumer circles (right)
    '<circle cx="108" cy="16" r="6" stroke="#a78bfa" stroke-width="1.5" fill="#1e1b4b"/>',
    '<circle cx="108" cy="40" r="6" stroke="#a78bfa" stroke-width="1.5" fill="#1e1b4b"/>',
    '<circle cx="108" cy="64" r="6" stroke="#a78bfa" stroke-width="1.5" fill="#1e1b4b"/>',
    // Arrow paths: producers → hexagon
    '<path d="M18,16 Q32,16 46,30" stroke="#a78bfa" stroke-width="1.2" opacity="0.6" fill="none"/>',
    '<path d="M18,40 L46,36" stroke="#a78bfa" stroke-width="1.2" opacity="0.6" fill="none"/>',
    '<path d="M18,64 Q32,64 46,42" stroke="#a78bfa" stroke-width="1.2" opacity="0.6" fill="none"/>',
    // Arrow paths: hexagon → consumers
    '<path d="M74,30 Q88,16 102,16" stroke="#a78bfa" stroke-width="1.2" opacity="0.6" fill="none" marker-end="url(#arrow)"/>',
    '<path d="M74,36 L102,40" stroke="#a78bfa" stroke-width="1.2" opacity="0.6" fill="none" marker-end="url(#arrow)"/>',
    '<path d="M74,42 Q88,64 102,64" stroke="#a78bfa" stroke-width="1.2" opacity="0.6" fill="none" marker-end="url(#arrow)"/>',
    // Arrow marker
    '<defs><marker id="arrow" markerWidth="6" markerHeight="4" refX="5" refY="2" orient="auto">',
    '<path d="M0,0 L6,2 L0,4" fill="#a78bfa" opacity="0.6"/></marker></defs>',
    // Subtle animated pulse on hexagon
    '<circle cx="60" cy="36" r="20" fill="none" stroke="#a78bfa" stroke-width="0.5" opacity="0.2">',
    '<animate attributeName="r" values="20;26;20" dur="3s" repeatCount="indefinite"/>',
    '<animate attributeName="opacity" values="0.2;0;0.2" dur="3s" repeatCount="indefinite"/>',
    '</circle>',
    '</svg>'
  ].join('');

  /* ── Public: should the wizard show? ── */
  function shouldShow() {
    try {
      var raw = localStorage.getItem('kfw_broker_config');
      if (raw) {
        var cfg = JSON.parse(raw);
        return !cfg.brokers;
      }
    } catch(e) {}
    return true;
  }

  /* ── Public: show the wizard ── */
  function show(callback) {
    onComplete = callback;
    renderStep1();
  }

  /* ── Step 1: Connect to broker ── */
  function renderStep1() {
    removeOverlay();
    var overlay = el('div', { className: 'wizard-overlay', id: 'wizard-overlay' });
    var card = el('div', { className: 'wizard-card' });

    // Logo
    var logo = el('div', { className: 'wizard-logo' });
    var svgWrap = document.createElement('div');
    svgWrap.innerHTML = LOGO_SVG;
    logo.appendChild(svgWrap.firstChild);
    var title = el('div', { className: 'wizard-logo-title' });
    title.innerHTML = 'KafkaWorkflow <span>Topology</span>';
    logo.appendChild(title);
    logo.appendChild(el('div', { className: 'wizard-logo-subtitle' }, 'Real-time Kafka topology visualization'));
    card.appendChild(logo);

    // Step indicator
    card.appendChild(buildStepIndicator(1));

    // Load saved config for pre-fill
    var saved = loadSavedConfig();

    // Bootstrap Servers
    card.appendChild(el('label', { className: 'wizard-label' }, 'Bootstrap Servers'));
    card.appendChild(el('input', {
      type: 'text',
      className: 'wizard-input',
      id: 'wiz-brokers',
      placeholder: 'e.g. localhost:9092 or pkc-xxx.confluent.cloud:9092',
      value: saved.brokers || ''
    }));

    // Security Protocol
    card.appendChild(el('label', { className: 'wizard-label' }, 'Security Protocol'));
    var protocolSelect = document.createElement('select');
    protocolSelect.className = 'wizard-select';
    protocolSelect.id = 'wiz-protocol';
    ['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'].forEach(function(p) {
      var opt = document.createElement('option');
      opt.value = p;
      opt.textContent = p;
      if (p === (saved.security_protocol || 'PLAINTEXT')) opt.selected = true;
      protocolSelect.appendChild(opt);
    });
    protocolSelect.addEventListener('change', function() { toggleSaslFields(); });
    card.appendChild(protocolSelect);

    // SASL fields
    var saslFields = el('div', { id: 'wiz-sasl', className: 'wizard-sasl-fields' });

    saslFields.appendChild(el('label', { className: 'wizard-label' }, 'SASL Mechanism'));
    var mechSelect = document.createElement('select');
    mechSelect.className = 'wizard-select';
    mechSelect.id = 'wiz-mechanism';
    ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'].forEach(function(m) {
      var opt = document.createElement('option');
      opt.value = m;
      opt.textContent = m;
      if (m === (saved.sasl_mechanism || 'PLAIN')) opt.selected = true;
      mechSelect.appendChild(opt);
    });
    saslFields.appendChild(mechSelect);

    saslFields.appendChild(el('label', { className: 'wizard-label' }, 'API Key / Username'));
    saslFields.appendChild(el('input', {
      type: 'text',
      className: 'wizard-input',
      id: 'wiz-username',
      placeholder: 'API Key',
      value: saved.sasl_username || ''
    }));

    saslFields.appendChild(el('label', { className: 'wizard-label' }, 'API Secret / Password'));
    saslFields.appendChild(el('input', {
      type: 'password',
      className: 'wizard-input',
      id: 'wiz-password',
      placeholder: 'API Secret'
    }));

    card.appendChild(saslFields);

    // Connect button
    card.appendChild(el('button', {
      className: 'wizard-btn-primary',
      id: 'wiz-connect-btn',
      onClick: doConnect
    }, 'Connect'));

    // Status
    card.appendChild(el('div', { className: 'wizard-status', id: 'wiz-status' }));

    // Skip link
    card.appendChild(el('button', {
      className: 'wizard-btn-secondary',
      onClick: function() { dismiss(); }
    }, 'Skip \u2014 use default (localhost:9092)'));

    overlay.appendChild(card);
    document.body.appendChild(overlay);

    // Toggle SASL visibility after DOM insert
    setTimeout(toggleSaslFields, 0);
  }

  /* ── Step 2: Topic selection ── */
  function renderStep2(brokerAddr) {
    var card = document.querySelector('.wizard-card');
    if (!card) return;

    card.innerHTML = '';

    // Logo (compact)
    var logo = el('div', { className: 'wizard-logo' });
    var svgWrap = document.createElement('div');
    svgWrap.innerHTML = LOGO_SVG;
    var svg = svgWrap.firstChild;
    svg.style.width = '56px';
    svg.style.height = '56px';
    logo.appendChild(svg);
    card.appendChild(logo);

    // Step indicator
    card.appendChild(buildStepIndicator(2));

    // Connected badge
    var connected = el('div', { className: 'wizard-connected' });
    connected.appendChild(el('div', { className: 'wizard-connected-dot' }));
    connected.appendChild(document.createTextNode('Connected to ' + brokerAddr));
    card.appendChild(connected);

    // Description
    card.appendChild(el('label', { className: 'wizard-label' }, 'Select Topics'));
    card.appendChild(el('div', {
      style: { fontSize: '11px', color: '#64748b', marginBottom: '8px' }
    }, 'Choose which Kafka topics to monitor, or keep all selected.'));

    // Topic list container
    card.appendChild(el('div', { className: 'wizard-topic-list', id: 'wiz-topic-list' },
      el('div', { className: 'wizard-topics-loading' }, 'Loading topics...')));

    // Launch button
    card.appendChild(el('button', {
      className: 'wizard-btn-primary',
      id: 'wiz-launch-btn',
      onClick: doLaunch
    }, 'Launch Dashboard'));

    // Skip topics link
    card.appendChild(el('button', {
      className: 'wizard-btn-secondary',
      onClick: function() { dismiss(); }
    }, 'Skip \u2014 show all topics'));

    // Load topics
    loadTopics();
  }

  /* ── Connect to broker ── */
  function doConnect() {
    if (connecting) return;

    var brokers = (document.getElementById('wiz-brokers') || {}).value || '';
    var protocol = (document.getElementById('wiz-protocol') || {}).value || 'PLAINTEXT';
    var mechanism = (document.getElementById('wiz-mechanism') || {}).value || 'PLAIN';
    var username = (document.getElementById('wiz-username') || {}).value || '';
    var password = (document.getElementById('wiz-password') || {}).value || '';

    if (!brokers.trim()) {
      showStatus('Enter a broker address', 'error');
      return;
    }

    var body = { brokers: brokers.trim() };
    if (protocol !== 'PLAINTEXT') body.security_protocol = protocol;
    if (protocol.indexOf('SASL') === 0) {
      body.sasl_mechanism = mechanism;
      body.sasl_username = username;
      body.sasl_password = password;
    }

    connecting = true;
    var btn = document.getElementById('wiz-connect-btn');
    if (btn) { btn.textContent = 'Connecting...'; btn.disabled = true; }
    showStatus('Connecting to ' + brokers.trim() + '...', 'info');

    var xhr = new XMLHttpRequest();
    xhr.open('POST', '/api/broker', true);
    xhr.setRequestHeader('Content-Type', 'application/json');
    xhr.timeout = 15000;
    xhr.onload = function() {
      connecting = false;
      if (xhr.status === 200) {
        try {
          var resp = JSON.parse(xhr.responseText);
          saveBrokerConfig(body);
          State.emit('brokerChanged', resp);
          renderStep2(resp.brokers || brokers.trim());
        } catch(e) {
          renderStep2(brokers.trim());
        }
      } else {
        if (btn) { btn.textContent = 'Connect'; btn.disabled = false; }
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
      if (btn) { btn.textContent = 'Connect'; btn.disabled = false; }
      showStatus('Network error \u2014 is the server running?', 'error');
    };
    xhr.ontimeout = function() {
      connecting = false;
      if (btn) { btn.textContent = 'Connect'; btn.disabled = false; }
      showStatus('Connection timed out', 'error');
    };
    xhr.send(JSON.stringify(body));
  }

  /* ── Load available topics ── */
  function loadTopics() {
    loadingTopics = true;
    var xhr = new XMLHttpRequest();
    xhr.open('GET', '/api/topics/available', true);
    xhr.timeout = 10000;
    xhr.onload = function() {
      loadingTopics = false;
      if (xhr.status === 200) {
        try {
          var resp = JSON.parse(xhr.responseText);
          renderTopicList(resp.available || [], resp.tracked || []);
        } catch(e) {
          showTopicMessage('Failed to parse topics');
        }
      } else {
        showTopicMessage('Failed to load topics');
      }
    };
    xhr.onerror = function() {
      loadingTopics = false;
      showTopicMessage('Network error loading topics');
    };
    xhr.ontimeout = function() {
      loadingTopics = false;
      showTopicMessage('Timed out loading topics');
    };
    xhr.send();
  }

  function showTopicMessage(msg) {
    var list = document.getElementById('wiz-topic-list');
    if (list) list.innerHTML = '<div class="wizard-topics-empty">' + msg + '</div>';
  }

  function renderTopicList(available, tracked) {
    var list = document.getElementById('wiz-topic-list');
    if (!list) return;
    list.innerHTML = '';

    if (available.length === 0) {
      list.appendChild(el('div', { className: 'wizard-topics-empty' }, 'No topics found'));
      return;
    }

    // Controls
    var controls = el('div', { className: 'wizard-topic-controls' });
    controls.appendChild(el('span', {
      className: 'wizard-topic-link',
      onClick: function() { setAllWizardCheckboxes(true); }
    }, 'Select All'));
    controls.appendChild(document.createTextNode(' | '));
    controls.appendChild(el('span', {
      className: 'wizard-topic-link',
      onClick: function() { setAllWizardCheckboxes(false); }
    }, 'Deselect All'));
    controls.appendChild(el('span', { className: 'wizard-topic-count' },
      available.length + ' topic' + (available.length !== 1 ? 's' : '')));
    list.appendChild(controls);

    // Default: all checked (tracked is empty = show all)
    var hasFilter = tracked.length > 0;
    var trackedSet = {};
    if (hasFilter) tracked.forEach(function(t) { trackedSet[t] = true; });

    available.forEach(function(topic) {
      var row = el('label', { className: 'wizard-topic-row' });
      var cb = document.createElement('input');
      cb.type = 'checkbox';
      cb.className = 'wizard-topic-cb';
      cb.value = topic;
      cb.checked = hasFilter ? !!trackedSet[topic] : true;
      row.appendChild(cb);
      row.appendChild(document.createTextNode(' ' + topic));
      list.appendChild(row);
    });
  }

  function setAllWizardCheckboxes(checked) {
    var cbs = document.querySelectorAll('.wizard-topic-cb');
    for (var i = 0; i < cbs.length; i++) cbs[i].checked = checked;
  }

  /* ── Launch dashboard ── */
  function doLaunch() {
    var cbs = document.querySelectorAll('.wizard-topic-cb');
    var selected = [];
    var total = cbs.length;
    for (var i = 0; i < cbs.length; i++) {
      if (cbs[i].checked) selected.push(cbs[i].value);
    }

    // Apply topic filter only if a subset is selected
    if (selected.length > 0 && selected.length < total) {
      var xhr = new XMLHttpRequest();
      xhr.open('POST', '/api/topics/filter', true);
      xhr.setRequestHeader('Content-Type', 'application/json');
      xhr.onload = function() { dismiss(); };
      xhr.onerror = function() { dismiss(); };
      xhr.send(JSON.stringify({ topics: selected, enabled: true }));
    } else {
      dismiss();
    }
  }

  /* ── Dismiss wizard and start app ── */
  function dismiss() {
    var overlay = document.getElementById('wizard-overlay');
    if (overlay) {
      overlay.classList.add('fade-out');
      setTimeout(function() {
        removeOverlay();
        if (onComplete) onComplete();
      }, 300);
    } else {
      if (onComplete) onComplete();
    }
  }

  /* ── Helpers ── */

  function removeOverlay() {
    var existing = document.getElementById('wizard-overlay');
    if (existing) existing.remove();
  }

  function buildStepIndicator(currentStep) {
    var steps = el('div', { className: 'wizard-steps' });
    var dot1 = el('div', { className: 'wizard-step-dot' + (currentStep === 1 ? ' active' : ' done') });
    var line = el('div', { className: 'wizard-step-line' + (currentStep > 1 ? ' done' : '') });
    var dot2 = el('div', { className: 'wizard-step-dot' + (currentStep === 2 ? ' active' : '') });
    steps.appendChild(dot1);
    steps.appendChild(line);
    steps.appendChild(dot2);
    return steps;
  }

  function toggleSaslFields() {
    var protocol = document.getElementById('wiz-protocol');
    var sasl = document.getElementById('wiz-sasl');
    if (!protocol || !sasl) return;
    if (protocol.value.indexOf('SASL') === 0) {
      sasl.classList.add('visible');
    } else {
      sasl.classList.remove('visible');
    }
  }

  function showStatus(msg, type) {
    var statusEl = document.getElementById('wiz-status');
    if (!statusEl) return;
    statusEl.textContent = msg;
    statusEl.className = 'wizard-status wizard-status-' + (type || 'info');
  }

  function saveBrokerConfig(body) {
    try {
      localStorage.setItem('kfw_broker_config', JSON.stringify({
        brokers: body.brokers,
        security_protocol: body.security_protocol || 'PLAINTEXT',
        sasl_mechanism: body.sasl_mechanism || null,
        sasl_username: body.sasl_username || null
      }));
    } catch(e) {}
  }

  function loadSavedConfig() {
    try {
      var raw = localStorage.getItem('kfw_broker_config');
      if (raw) return JSON.parse(raw);
    } catch(e) {}
    return {};
  }

  return {
    shouldShow: shouldShow,
    show: show,
    dismiss: dismiss
  };
})();
