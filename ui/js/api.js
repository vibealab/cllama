// cllama admin API client.
//
// Wraps every endpoint the dashboard talks to plus the /admin/events SSE
// stream. Exposes a single global: API.
window.API = (() => {
  "use strict";

  async function getJSON(path) {
    const res = await fetch(path, { cache: "no-store" });
    if (!res.ok) throw new Error(path + " -> HTTP " + res.status);
    return res.json();
  }

  async function sendJSON(method, path, body) {
    const res = await fetch(path, {
      method,
      headers: { "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    let data = {};
    try { data = await res.json(); } catch (_) {}
    if (!res.ok) throw new Error(data.error || ("HTTP " + res.status));
    return data;
  }

  const enc = encodeURIComponent;

  return {
    // Reads
    queue:      () => getJSON("/admin/queue"),
    models:     () => getJSON("/admin/models"),
    backends:   () => getJSON("/admin/backends"),
    parents:    () => getJSON("/admin/parents"),
    config:     () => getJSON("/admin/config"),

    // Backends
    registerBackend:   (backend) => sendJSON("POST", "/admin/backends", backend),
    // Per-model serving choice: pin a model's new requests to one backend
    // (empty backendId = automatic: child tunnels first, then round-robin).
    setModelBackend:   (model, backendId) => sendJSON("POST", "/admin/models/backend", { model, backend_id: backendId }),
    setBackendEnabled: (id, enabled) => sendJSON("POST", `/admin/backends/${enc(id)}/enabled`, { enabled }),
    setBackendRateLimit: (id, rateLimit) => sendJSON("POST", `/admin/backends/${enc(id)}/ratelimit`, { rate_limit: rateLimit }),
    unregisterBackend: (id) => sendJSON("DELETE", `/admin/backends/${enc(id)}`),

    // Parent connections (child side)
    connectParent:    (url) => sendJSON("POST", "/admin/parents", { url }),
    disconnectParent: (id) => sendJSON("DELETE", `/admin/parents/${enc(id)}`),

    // Request queue
    removeQueued: (id) => sendJSON("DELETE", `/admin/queue/${enc(id)}`),
    // Manual handling (takeaway flow): pin a pending request, release it
    // back to pending, answer it by hand, or proxy its payload to a backend.
    takeoverQueued: (id) => sendJSON("POST", `/admin/queue/${enc(id)}/takeover`),
    releaseQueued: (id) => sendJSON("POST", `/admin/queue/${enc(id)}/pending`),
    resolveQueued: (id, content) => sendJSON("POST", `/admin/queue/${enc(id)}/resolve`, { content }),
    proxyQueued: (id, backendId) => sendJSON("POST", `/admin/queue/${enc(id)}/proxy`, { backend_id: backendId }),

    // System settings (in-memory config)
    updateConfig:   (cfg) => sendJSON("PUT", "/admin/config", cfg),
    configSecret:   (name) => getJSON("/admin/config/secret/" + enc(name)),

    // Temporary tokens (-tmptoken IP rules)
    tmpTokens:      () => getJSON("/admin/tmptoken"),
    createTmpToken: (ttlSec) => sendJSON("POST", "/admin/tmptoken", ttlSec ? { ttl_sec: ttlSec } : {}),
    deleteTmpToken: (id) => sendJSON("DELETE", "/admin/tmptoken/" + enc(id)),

    // Live updates: onTopic receives "hello" | "queue" | "backends" |
    // "parents". Returns the EventSource so callers can hook open/error.
    events: (onTopic) => {
      const es = new EventSource("/admin/events");
      es.onmessage = (ev) => onTopic(ev.data, es);
      return es;
    },
  };
})();
