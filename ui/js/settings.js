// cllama web console — settings tab.
//
// Renders the server's in-memory system configuration (GET /admin/config),
// one row-div per setting; every setting is editable inline (✏️) and saved
// to the server with a partial PUT /admin/config, applying immediately.
// app.js drives refresh() on "hello" and "config" SSE topics; the tab also
// has a manual refresh.
//
// Auth tokens display masked (••••): 👁 reveals the plain text (fetched
// lazily from /admin/config/secret/<name>), 🙈 masks it again; editing a
// token accepts an empty value to disable the respective auth.
// Exposes a single global: Settings.
window.Settings = (() => {
  "use strict";

  const el = UI.el;
  const badge = UI.badge;

  // ── value formatters ────────────────────────────────────────────────────
  // Retentions are whole seconds on the wire:
  // -1 = stay in the queue forever (manual removal only),
  //  0 = leave the queue immediately,
  // >0 = stay in the queue that long, then get purged.
  function fmtRetention(sec) {
    if (sec === -1) return badge("forever (manual removal)", "warn");
    if (sec === 0) return badge("0 s (no stay in queue)", "muted");
    return badge(sec + " s", "ok");
  }

  // Generation timeout: 0 = no timeout, >0 = abort upstream after N seconds.
  function fmtTimeout(sec) {
    if (sec <= 0) return badge("no timeout", "muted");
    return badge(sec + " s", "ok");
  }

  // ── setting definitions ─────────────────────────────────────────────────
  const SETTINGS = [
    {
      kind: "int",
      key: "max_queue",
      label: "Max queue size",
      min: 0,
      desc: "Requests held while no backend serves their model (0 disables queueing).",
      fmt: (v) => (v === 0 ? badge("queueing off", "muted") : String(v)),
    },
    {
      kind: "int",
      key: "done_retention_sec",
      label: "Done retention",
      min: -1,
      desc: "How long completed requests stay in the queue: -1 forever (manual removal), 0 no stay (default), >0 seconds to keep.",
      fmt: fmtRetention,
    },
    {
      kind: "int",
      key: "failed_retention_sec",
      label: "Failed retention",
      min: -1,
      desc: "Same semantics for failed requests.",
      fmt: fmtRetention,
    },
    {
      kind: "int",
      key: "gen_timeout_sec",
      label: "Generation timeout",
      min: 0,
      desc: "Abort an upstream generation request after this many seconds (0 = no timeout). Applies to clients of backends registered after a change.",
      fmt: fmtTimeout,
    },
    {
      kind: "secret",
      key: "api_token",
      flag: "has_api_token",
      label: "API token",
      placeholder: "new token (empty disables auth)",
      desc: "Bearer token required on LLM API and model-list requests (seeds from -token). Empty disables auth; changes apply immediately.",
    },
    {
      kind: "secret",
      key: "parent_auth",
      flag: "has_parent_auth",
      label: "Parent auth token",
      placeholder: "new token (empty disables tunnel auth)",
      desc: "Token child cllama servers must present to tunnel into this server (seeds from -parentauth). Empty disables tunnel auth.",
    },
    {
      kind: "text",
      key: "tmptoken_rules",
      label: "Tmp token IP rules",
      placeholder: "e.g. 10.111.123.0/24;192.168.1.100 (empty disables)",
      desc: 'Source-IP rules (";"-separated IPs/CIDRs, "-" prefix = exclude rule, most specific rule wins) whose clients must present a temporary token below instead of the API token. Exclude matches fall back to the API token; with only exclude rules, every non-matching IP also needs a temporary token. Reads X-Forwarded-For first, then the socket IP. Seeds from -tmptoken; empty disables.',
      fmt: (v) => {
        const rules = String(v || "").split(";").map((s) => s.trim()).filter(Boolean);
        if (!rules.length) return badge("tmp-token auth off", "muted");
        const frag = document.createDocumentFragment();
        for (const r of rules) {
          frag.appendChild(badge(r, r.startsWith("-") ? "warn" : "ok"));
          frag.appendChild(document.createTextNode(" "));
        }
        return frag;
      },
    },
  ];

  // Icon action button (emoji glyph, meaning in the tooltip).
  function iconButton(glyph, title, handler) {
    const b = el("button", "icon-btn", glyph);
    b.type = "button";
    b.title = title;
    b.addEventListener("click", handler);
    return b;
  }

  // ── API-surface toggles ───────────────────────────────────────────────
  // Master switches for the API surfaces cllama itself exposes. Rendered
  // above the numeric/secret settings; flipping one PUTs just that key and
  // applies immediately (disabled surfaces answer 404).
  const API_TOGGLES = [
    {
      key: "enable_ollama_api",
      label: "Ollama API",
      desc: "Expose the Ollama-format endpoints (/api/chat, /api/generate, /api/embed*, /api/tags, …). Disabled: they answer 404.",
    },
    {
      key: "enable_openai_api",
      label: "OpenAI API",
      desc: "Expose the OpenAI-format endpoints (/api/openai/v1/chat/completions, /v1/embeddings, /v1/models). Disabled: they answer 404.",
    },
    {
      key: "enable_anthropic_api",
      label: "Anthropic API",
      desc: "Expose the Anthropic-format endpoints (/api/anthropic/v1/messages). Disabled: they answer 404.",
    },
  ];

  function renderToggle(cfg, def) {
    const root = el("div", "setting");

    const nameCell = el("div", "setting-name");
    nameCell.textContent = def.label;

    const body = el("div", "setting-body");
    const valueRow = el("div", "setting-value");
    const desc = el("p", "setting-desc");
    desc.textContent = def.desc;
    body.append(valueRow, desc);
    root.append(nameCell, body);

    const enabled = !!cfg[def.key];

    // iOS-style switch built on a checkbox.
    const label = el("label", "switch");
    const input = el("input");
    input.type = "checkbox";
    input.checked = enabled;
    input.title = enabled ? "Click to disable" : "Click to enable";
    const knob = el("span", "switch-track");
    label.append(input, knob);

    valueRow.append(label, enabled ? badge("enabled", "ok") : badge("disabled", "bad"));

    input.addEventListener("change", async () => {
      input.disabled = true; // one in-flight PUT per switch
      try {
        await API.updateConfig({ [def.key]: input.checked });
        UI.toast(def.label + " " + (input.checked ? "enabled" : "disabled"));
      } catch (err) {
        UI.toast("toggle failed: " + err.message, "bad");
      }
      refresh(); // repaint from the server's state (also re-enables the switch)
    });

    return root;
  }

  // ── one row-div per setting, inline editing ─────────────────────────────
  function renderSetting(cfg, def) {
    const root = el("div", "setting");

    const nameCell = el("div", "setting-name");
    nameCell.textContent = def.label;

    const body = el("div", "setting-body");
    const valueRow = el("div", "setting-value mono");
    const desc = el("p", "setting-desc");
    desc.textContent = def.desc;
    body.append(valueRow, desc);
    root.append(nameCell, body);

    let revealed = null; // cached plain token text while 👁 is active; null = masked

    async function toggleReveal() {
      if (revealed !== null) {
        revealed = null; // mask again
        paintView();
        return;
      }
      try {
        const data = await API.configSecret(def.key);
        revealed = data.value || "";
      } catch (err) {
        UI.toast("reveal failed: " + err.message, "bad");
        return;
      }
      paintView();
    }

    function paintView() {
      valueRow.replaceChildren();
      valueRow.appendChild(iconButton("✏️", "Edit", startEdit));
      if (def.kind === "secret") {
        if (!cfg[def.flag]) {
          valueRow.appendChild(badge("no token (auth off)", "muted"));
        } else {
          valueRow.appendChild(
            iconButton(revealed === null ? "👁️" : "🙈", revealed === null ? "Reveal" : "Hide", toggleReveal)
          );
          const display = el("span");
          display.textContent = revealed === null ? "••••••••" : revealed || "(empty)";
          valueRow.appendChild(display);
        }
      } else {
        const rendered = def.fmt(cfg[def.key]);
        if (rendered instanceof Node) valueRow.appendChild(rendered);
        else valueRow.appendChild(document.createTextNode(String(rendered)));
      }
    }

    function startEdit() {
      const form = el("div", "setting-edit");
      const input = el("input");
      if (def.kind === "int") {
        input.type = "number";
        input.min = String(def.min);
        input.step = "1";
        input.value = String(cfg[def.key]);
      } else {
        input.type = "text";
        input.autocomplete = "new-password";
        input.spellcheck = false;
        input.placeholder = def.placeholder;
      }
      const saveBtn = el("button", "primary", "💾 Save");
      saveBtn.type = "button";
      const cancelBtn = el("button", null, "Cancel");
      cancelBtn.type = "button";
      form.append(saveBtn, cancelBtn, input);
      valueRow.replaceChildren(form);
      input.focus();
      input.select();

      async function doSave() {
        let value;
        if (def.kind === "int") {
          value = Number.parseInt(input.value, 10);
          if (!Number.isInteger(value) || value < def.min) {
            UI.toast(def.label + ": enter a whole number ≥ " + def.min, "bad");
            return;
          }
        } else {
          value = input.value;
        }
        saveBtn.disabled = true;
        try {
          // Partial update: the server keeps every other setting.
          await API.updateConfig({ [def.key]: value });
          UI.toast(def.label + " saved");
          refresh();
        } catch (err) {
          saveBtn.disabled = false;
          UI.toast("save failed: " + err.message, "bad");
        }
      }

      saveBtn.addEventListener("click", doSave);
      cancelBtn.addEventListener("click", paintView);
      input.addEventListener("keydown", (ev) => {
        if (ev.key === "Enter") doSave();
        else if (ev.key === "Escape") paintView();
      });
    }

    paintView();
    return root;
  }

  // ── temporary tokens card ──────────────────────────────────────────
  // Short-lived bearer tokens for IPs matching the tmptoken rules above
  // (GET/POST/DELETE /admin/tmptoken). Rows show id, token (copyable),
  // expiry countdown, and a revoke button.
  function fmtExpiry(t) {
    const expires = new Date(t.expires_at);
    const left = Math.max(0, Math.floor((expires.getTime() - Date.now()) / 1000));
    const h = Math.floor(left / 3600);
    const m = Math.floor((left % 3600) / 60);
    const s = left % 60;
    const leftTxt = (h ? h + "h " : "") + (h || m ? m + "m " : "") + s + "s";
    return badge(leftTxt + " left", left < 300 ? "warn" : "ok");
  }

  async function refreshTmpTokens() {
    const tbody = document.querySelector("#tmptoken-rows");
    const empty = document.querySelector("#tmptoken-empty");
    if (!tbody) return;
    let data;
    try {
      data = await API.tmpTokens();
    } catch (err) {
      console.warn("tmp tokens refresh failed:", err);
      return;
    }
    const tokens = data.tokens || [];
    tbody.replaceChildren();
    for (const t of tokens) {
      const tr = el("tr");
      const tdId = el("td", "mono");
      tdId.textContent = t.id;
      const tdTok = el("td", "mono");
      tdTok.textContent = t.token;
      tdTok.title = "present as: Authorization: Bearer " + t.token;
      const tdExp = el("td");
      const expBadge = fmtExpiry(t);
      expBadge.title = "expires " + expiresText(t.expires_at);
      tdExp.appendChild(expBadge);
      const tdAct = el("td", "actions-cell");
      tdAct.appendChild(iconButton("📋", "Copy token", async () => {
        try {
          await navigator.clipboard.writeText(t.token);
          UI.toast("token copied");
        } catch (_) {
          UI.toast("copy failed — select the token manually", "bad");
        }
      }));
      tdAct.appendChild(iconButton("🗑️", "Revoke this token", () => revokeTmpToken(t)));
      tr.append(tdId, tdTok, tdExp, tdAct);
      tbody.appendChild(tr);
    }
    empty?.classList.toggle("hidden", tokens.length > 0);
  }

  function expiresText(iso) {
    const d = new Date(iso);
    return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
  }

  async function revokeTmpToken(t) {
    const ok = await UI.confirm({
      title: "Revoke temporary token",
      message: "Revoke " + t.id + "? Clients presenting it are rejected immediately.",
      okLabel: "Revoke",
      danger: true,
    });
    if (!ok) return;
    try {
      await API.deleteTmpToken(t.id);
      UI.toast("token " + t.id + " revoked");
    } catch (err) {
      UI.toast("revoke failed: " + err.message, "bad");
    }
    refreshTmpTokens();
  }

  function openTmpTokenDialog() {
    const ttlIn = el("input");
    ttlIn.type = "number";
    ttlIn.min = "1";
    ttlIn.step = "1";
    ttlIn.value = "3600";

    const error = el("div", "form-error hidden");
    const label = el("label");
    label.appendChild(document.createTextNode("Lifetime (seconds) "));
    label.appendChild(el("span", "opt", "1800 = 30 min, 3600 = 1 h (default)"));
    label.appendChild(ttlIn);

    const form = el("form", "form-col");
    form.append(label, error);

    const dlg = UI.modal({
      title: "Create temporary token",
      content: form,
      actions: [
        { label: "Cancel", onClick: (close) => close() },
        { label: "Create", className: "primary", onClick: () => form.requestSubmit() },
      ],
    });

    form.addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const ttl = Number.parseInt(ttlIn.value, 10);
      if (!Number.isInteger(ttl) || ttl <= 0) {
        error.textContent = "enter a positive number of seconds";
        error.classList.remove("hidden");
        return;
      }
      try {
        const t = await API.createTmpToken(ttl);
        UI.toast("temporary token created: " + t.token);
        dlg.close();
        refreshTmpTokens();
      } catch (err) {
        error.textContent = err.message;
        error.classList.remove("hidden");
      }
    });
  }

  async function refresh() {
    let cfg;
    try {
      cfg = await API.config();
    } catch (err) {
      console.warn("config refresh failed:", err);
      return;
    }

    const list = document.querySelector("#settings-list");
    if (!list) return;
    // API-surface switches first, then the numeric/secret settings.
    list.replaceChildren(
      ...API_TOGGLES.map((def) => renderToggle(cfg, def)),
      ...SETTINGS.map((def) => renderSetting(cfg, def)),
    );
    refreshTmpTokens();
  }

  document.querySelector("#settings-refresh-btn")?.addEventListener("click", refresh);
  document.querySelector("#tmptoken-create-btn")?.addEventListener("click", openTmpTokenDialog);

  return { refresh };
})();
