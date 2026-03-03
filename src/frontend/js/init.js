/* ── Bootstrap ── */
window.addEventListener('DOMContentLoaded', function() {
  if (Wizard.shouldShow()) {
    // First launch: show startup wizard, then bootstrap
    Wizard.show(function() {
      App.init();
      WS.connect();
    });
  } else {
    // Returning user: bootstrap directly
    App.init();
    WS.connect();
  }
});
