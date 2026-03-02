/* ── Bootstrap ── */
window.addEventListener('DOMContentLoaded', function() {
  // Initialize application (builds topbar, canvas, wires events)
  App.init();

  // Connect WebSocket for live topology data
  WS.connect();
});
