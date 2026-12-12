// Integrate into a site-owned backend. Never put the agent credential here.
function report(error, kind) {
  const payload = JSON.stringify({ id: crypto.randomUUID(), kind,
    timestamp: new Date().toISOString(), release: window.APP_RELEASE,
    message: String(error?.message || error).slice(0, 4096) });
  fetch('/telemetry/frontend', { method: 'POST', headers: {'Content-Type': 'application/json', 'X-Apex-Telemetry': '1'},
    body: payload, keepalive: true, credentials: 'same-origin' }).catch(() => {});
}
window.addEventListener('error', e => report(e.error || e.message, 'error'));
window.addEventListener('unhandledrejection', e => report(e.reason, 'unhandledrejection'));
// Delivery before backend persistence is best effort. The backend must enforce
// same-origin/CSRF policy, byte/rate limits, redaction and trusted site identity.
