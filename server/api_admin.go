package server

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"cllama/client"
)

// Admin API for registering/unregistering upstream LLM servers and binding
// their models to this proxy's mock models (see the -name flag).
//
// GET    /admin/backends          - list all registered backends
// POST   /admin/backends          - register a backend (one model binding per call)
// DELETE /admin/backends/<id>     - unregister a backend
// POST   /admin/backends/<id>/bindings  - add another model binding to a backend
// POST   /admin/backends/<id>/enabled   - enable/disable a backend {"enabled": bool}
// POST   /admin/backends/<id>/ratelimit - set the backend's concurrency limit {"rate_limit": N}
// GET    /admin/models            - list all mock models with their bindings
//                                (always the full list, no availability filter)
// POST   /admin/models/backend    - switch the backend serving a model's new
//                                requests {"model": "…", "backend_id": "…"};
//                                empty backend_id restores automatic choice
// POST   /admin/models/sync       - refresh the availability cache locally and
//                                recursively through child cllamas, then report
//                                the fresh cache to the parent cllamas
// POST   /admin/models/report     - child cllama reports its availability cache
//                                to this parent (compared and propagated upward
//                                on change)
// GET    /admin/config            - show the in-memory system settings
// PUT    /admin/config            - update the in-memory system settings
// GET    /admin/tmptoken          - list live temporary tokens (-tmptoken)
// POST   /admin/tmptoken          - create a temporary token {"ttl_sec": N}
// DELETE /admin/tmptoken/<id>     - revoke a temporary token
// GET    /admin/queue             - requests tracked in the request queue
// DELETE /admin/queue/<id>        - remove a request from the queue
// POST   /admin/queue/<id>/takeover - pin a pending request for manual handling
// POST   /admin/queue/<id>/pending  - release a taken-over request back to pending
// POST   /admin/queue/<id>/resolve  - answer a taken-over request by hand {"content": "…"}
// POST   /admin/queue/<id>/proxy    - replay the request's payload to a backend {"backend_id": "…"}

// registerRequest is the admin body for registering an upstream server.
type registerRequest struct {
	Type     string `json:"type"`     // "ollama" | "openai" | "anthropic"
	Endpoint string `json:"endpoint"` // e.g. http://host:11434
	Token    string `json:"token"`    // optional auth token (bearer for ollama/openai, x-api-key for anthropic)

	Model         string `json:"model"`          // mock model in this proxy (must be in -name list)
	UpstreamModel string `json:"upstream_model"` // actual model name upstream (defaults to model)

	// Capabilities advertised for this backend's models via /api/show,
	// e.g. ["completion", "vision", "tools", "thinking", "embedding"].
	// Empty means server.DefaultCapabilities.
	Capabilities []string `json:"capabilities"`

	// RateLimit caps how many requests may occupy this backend at once;
	// concurrent requests beyond it stay pending in the request queue.
	// 0/omitted means server.DefaultRateLimit (1); -1 means unlimited.
	RateLimit int `json:"rate_limit"`
}

// handleAdminBackends serves GET/POST /admin/backends.
func (s *Server) handleAdminBackends(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.listBackends(w)
	case http.MethodPost:
		s.registerBackend(w, r)
	default:
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

// handleAdminBackendDetail serves /admin/backends/<id>[/bindings].
func (s *Server) handleAdminBackendDetail(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/admin/backends/")
	id, sub, _ := strings.Cut(rest, "/")
	if id == "" {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "missing backend id"})
		return
	}

	switch {
	case sub == "" && r.Method == http.MethodDelete:
		log.Printf("[admin] unregister backend %q requested", id)
		if s.router.RemoveBackend(id) {
			respondJSON(w, http.StatusOK, map[string]string{"status": "unregistered", "id": id})
		} else {
			respondJSON(w, http.StatusNotFound, map[string]string{"error": "backend not found"})
		}
	case sub == "bindings" && r.Method == http.MethodPost:
		s.bindModel(w, r, id)
	case sub == "enabled" && r.Method == http.MethodPost:
		s.setBackendEnabled(w, r, id)
	case sub == "ratelimit" && r.Method == http.MethodPost:
		s.setBackendRateLimit(w, r, id)
	default:
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

// setBackendEnabled enables or disables a backend (including connected child
// cllama tunnel backends) without unregistering it.
func (s *Server) setBackendEnabled(w http.ResponseWriter, r *http.Request, id string) {
	var body struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if !s.router.SetBackendDisabled(id, !body.Enabled) {
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "backend not found"})
		return
	}
	for _, be := range s.router.Backends() {
		if be.ID == id {
			respondJSON(w, http.StatusOK, backendView(be))
			return
		}
	}
}

// setBackendRateLimit updates a backend's concurrency limit without
// unregistering it (0 default 1, -1 unlimited).
func (s *Server) setBackendRateLimit(w http.ResponseWriter, r *http.Request, id string) {
	var body struct {
		RateLimit *int `json:"rate_limit"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.RateLimit == nil {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: rate_limit is required"})
		return
	}
	if *body.RateLimit < -1 {
		respondJSON(w, http.StatusBadRequest, map[string]string{
			"error": "rate_limit must be -1 (unlimited), 0 (default 1) or a positive number",
		})
		return
	}
	if !s.router.SetBackendRateLimit(id, *body.RateLimit) {
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "backend not found"})
		return
	}
	for _, be := range s.router.Backends() {
		if be.ID == id {
			respondJSON(w, http.StatusOK, backendView(be))
			return
		}
	}
}

// ── Queue inspection ─────────────────────────────────────────────────

// handleAdminQueue lists the requests currently tracked in the request
// queue with their lifecycle state (see Router.Acquire): pending while the
// selector looks for a backend, takeaway once one was assigned, processing
// while the backend serves, and the terminal done / fail states retained
// for review before being purged.
func (s *Server) handleAdminQueue(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	items, capacity := s.router.QueueStatus()
	requests := make([]map[string]interface{}, 0, len(items))
	for _, q := range items {
		req := map[string]interface{}{
			"id":      q.ID,
			"model":   q.Model,
			"state":   q.State,
			"backend": q.AssignedTo,
			"error":   q.Error,
			// manual marks a takeaway set by an admin (manual handling),
			// as opposed to a backend assignment by the selector.
			"manual": q.manual,
		}
		if q.EndedAt.IsZero() {
			// Still in flight: processing time ticks live.
			req["wait_ms"] = time.Since(q.At).Milliseconds()
		} else {
			// Terminal state: processing time is frozen at the end point;
			// ended_ms_ago is the retention time that keeps ticking until
			// the sweeper purges the entry.
			req["wait_ms"] = q.EndedAt.Sub(q.At).Milliseconds()
			req["ended_ms_ago"] = time.Since(q.EndedAt).Milliseconds()
		}
		requests = append(requests, req)
	}
	respondJSON(w, http.StatusOK, map[string]interface{}{
		"requests": requests,
		"queued":   len(requests),
		"capacity": capacity,
	})
}

// handleAdminQueueDetail serves /admin/queue/<id>[/sub]: manually removing a
// request from the queue (e.g. a failed one kept for inspection) and the
// manual-handling (takeaway) flow:
//
//   - POST .../takeover: pin a pending request so the selector never routes
//     it; it waits for a hand-written answer or for being released.
//   - POST .../pending: release a manually taken-over request back to
//     pending (the web UI's modal Cancel), letting the selector route it.
//   - POST .../resolve {"content": "…"}: answer a taken-over request by
//     hand; the blocked client call completes with this text as the
//     assistant response.
//   - POST .../proxy {"backend_id": "…"}: replay the queued request's
//     original payload through the chosen backend and return the generated
//     text, so the admin can draft (and edit) an answer before resolving.
func (s *Server) handleAdminQueueDetail(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/admin/queue/")
	id, sub, _ := strings.Cut(rest, "/")
	if id == "" {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "missing request id"})
		return
	}

	switch {
	case sub == "" && r.Method == http.MethodDelete:
		log.Printf("[admin] remove queued request %q requested", id)
		if s.router.RemoveQueued(id) {
			respondJSON(w, http.StatusOK, map[string]string{"status": "removed", "id": id})
			return
		}
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "queued request not found"})

	case sub == "takeover" && r.Method == http.MethodPost:
		if s.router.TakeoverQueued(id) {
			respondJSON(w, http.StatusOK, map[string]string{"status": "takeaway", "id": id})
			return
		}
		respondJSON(w, http.StatusConflict, map[string]string{"error": "request is not pending (or already taken over)"})

	case sub == "pending" && r.Method == http.MethodPost:
		if s.router.ReleaseQueued(id) {
			respondJSON(w, http.StatusOK, map[string]string{"status": "pending", "id": id})
			return
		}
		respondJSON(w, http.StatusConflict, map[string]string{"error": "request is not manually taken over"})

	case sub == "resolve" && r.Method == http.MethodPost:
		var body struct {
			Content string `json:"content"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		if s.router.ResolveQueued(id, body.Content) {
			respondJSON(w, http.StatusOK, map[string]string{"status": "resolved", "id": id})
			return
		}
		respondJSON(w, http.StatusConflict, map[string]string{"error": "request is not taken over (or already answered)"})

	case sub == "proxy" && r.Method == http.MethodPost:
		var body struct {
			BackendID string `json:"backend_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.BackendID == "" {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: backend_id is required"})
			return
		}
		resp, err := s.router.ProxyQueuedToBackend(r.Context(), id, body.BackendID)
		if err != nil {
			status := http.StatusBadGateway
			switch {
			case errors.Is(err, ErrQueuedNotFound):
				status = http.StatusNotFound
			case errors.Is(err, ErrBackendNotFound):
				status = http.StatusNotFound
			case errors.Is(err, ErrNoChatPayload):
				status = http.StatusConflict
			}
			log.Printf("[admin] proxy queued request %q to backend %q failed: %v", id, body.BackendID, err)
			respondJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		content := ""
		if len(resp.Choices) > 0 {
			content = chatMessageText(resp.Choices[0].Message)
		}
		respondJSON(w, http.StatusOK, map[string]interface{}{"content": content})

	default:
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

// ── List backends ────────────────────────────────────────────────────────────

func (s *Server) listBackends(w http.ResponseWriter) {
	items := make([]map[string]interface{}, 0)
	for _, be := range s.router.Backends() {
		items = append(items, backendView(be))
	}
	respondJSON(w, http.StatusOK, map[string]interface{}{
		"backends": items,
		"count":    len(items),
	})
}

// ── Register backend ─────────────────────────────────────────────────────────

func (s *Server) registerBackend(w http.ResponseWriter, r *http.Request) {
	var body registerRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		log.Printf("[admin] register rejected: invalid JSON body from %s", r.RemoteAddr)
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}

	switch client.BackendType(body.Type) {
	case client.BackendOllama, client.BackendOpenAI, client.BackendAnthropic:
	default:
		log.Printf("[admin] register rejected: invalid type %q", body.Type)
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "type must be 'ollama', 'openai' or 'anthropic'"})
		return
	}
	if body.Endpoint == "" {
		log.Printf("[admin] register rejected: missing endpoint")
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "endpoint is required"})
		return
	}
	if body.Model == "" {
		log.Printf("[admin] register rejected: missing model")
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "model is required"})
		return
	}
	if body.RateLimit < -1 {
		log.Printf("[admin] register rejected: invalid rate_limit %d", body.RateLimit)
		respondJSON(w, http.StatusBadRequest, map[string]string{
			"error": "rate_limit must be -1 (unlimited), 0 (default 1) or a positive number",
		})
		return
	}
	if !s.router.KnownModel(body.Model) {
		log.Printf("[admin] register rejected: model %q not in this server's model list %v", body.Model, s.router.Models())
		respondJSON(w, http.StatusBadRequest, map[string]string{
			"error":  "model is not in this server's model list",
			"models": strings.Join(s.router.Models(), ","),
		})
		return
	}
	upstream := body.UpstreamModel
	if upstream == "" {
		upstream = body.Model
	}

	id := generateID()
	entry := &BackendEntry{
		ID:           id,
		Type:         client.BackendType(body.Type),
		Endpoint:     body.Endpoint,
		Token:        body.Token,
		Bindings:     map[string]string{body.Model: upstream},
		Capabilities: body.Capabilities,
		RateLimit:    body.RateLimit,
		client:       s.buildClient(client.BackendType(body.Type), body.Endpoint, body.Token),
	}
	if len(entry.Capabilities) == 0 {
		entry.Capabilities = DefaultCapabilities
	}
	s.router.AddBackend(entry)

	respondJSON(w, http.StatusCreated, backendView(entry))
}

// ── Bind another model ───────────────────────────────────────────────────────

func (s *Server) bindModel(w http.ResponseWriter, r *http.Request, id string) {
	var body struct {
		Model         string `json:"model"`
		UpstreamModel string `json:"upstream_model"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		log.Printf("[admin] bind rejected: invalid JSON body from %s", r.RemoteAddr)
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if !s.router.KnownModel(body.Model) {
		log.Printf("[admin] bind rejected: model %q not in this server's model list %v", body.Model, s.router.Models())
		respondJSON(w, http.StatusBadRequest, map[string]string{
			"error":  "model is not in this server's model list",
			"models": strings.Join(s.router.Models(), ","),
		})
		return
	}
	upstream := body.UpstreamModel
	if upstream == "" {
		upstream = body.Model
	}
	if !s.router.Bind(id, body.Model, upstream) {
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "backend not found"})
		return
	}

	for _, be := range s.router.Backends() {
		if be.ID == id {
			respondJSON(w, http.StatusOK, backendView(be))
			return
		}
	}
}

// ── Admin model list ─────────────────────────────────────────────────────────

// handleAdminModels lists every mock model and the backends bound to it:
// always the full admin view (unlike the public model lists, it never
// filters by availability, so no ?all=1 is needed). Each model also reports
// the backend serving its new requests: "backend" is the effective choice
// (explicit switch, else the first connected child tunnel, else "" meaning
// round-robin over all bound backends); "preferred" is the explicit switch
// alone ("" when selection is automatic).
func (s *Server) handleAdminModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}

	backends := s.router.Backends()
	models := make([]map[string]interface{}, 0)
	for _, name := range s.router.Models() {
		bound := make([]map[string]interface{}, 0)
		for _, be := range backends {
			if upstream, ok := be.UpstreamModel(name); ok {
				bound = append(bound, map[string]interface{}{
					"id":             be.ID,
					"type":           be.Type,
					"endpoint":       be.Endpoint,
					"upstream_model": upstream,
					"disabled":       be.Disabled,
				})
			}
		}
		models = append(models, map[string]interface{}{
			"name":      name,
			"backends":  bound,
			"backend":   s.router.EffectiveBackend(name),
			"preferred": s.router.PreferredBackend(name),
		})
	}
	respondJSON(w, http.StatusOK, map[string]interface{}{"models": models})
}

// handleAdminModelBackend serves POST /admin/models/backend: switch which
// backend serves a mock model. Body {"model": ..., "backend_id": ...};
// an empty backend_id releases the model back to automatic selection (a
// connected child cllama if any serves it, otherwise round-robin). Only
// requests acquired from now on follow the new choice; in-flight requests
// keep their assigned backend until they complete.
func (s *Server) handleAdminModelBackend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var body struct {
		Model     string `json:"model"`
		BackendID string `json:"backend_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model == "" {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: model is required"})
		return
	}
	if !s.router.KnownModel(body.Model) {
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "unknown model"})
		return
	}
	if !s.router.SetPreferredBackend(body.Model, body.BackendID) {
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "backend not found or not bound to this model"})
		return
	}
	s.events.emit(topicBackends)
	respondJSON(w, http.StatusOK, map[string]interface{}{
		"status":     "ok",
		"model":      body.Model,
		"backend_id": body.BackendID,
		"serving":    s.router.EffectiveBackend(body.Model),
	})
}

// ── Helpers ──────────────────────────────────────────────────────────────────

// backendView renders a backend for admin output; the token itself is never
// exposed, only whether one is configured.
func backendView(be *BackendEntry) map[string]interface{} {
	bindings := make([]map[string]string, 0, len(be.Bindings))
	for mock, upstream := range be.Bindings {
		bindings = append(bindings, map[string]string{
			"model":          mock,
			"upstream_model": upstream,
		})
	}
	return map[string]interface{}{
		"id":           be.ID,
		"type":         be.Type,
		"endpoint":     be.Endpoint,
		"has_token":    be.Token != "",
		"bindings":     bindings,
		"capabilities": be.Capabilities,
		"healthy":      be.Healthy(),
		"disabled":     be.Disabled,
		// Rate limit configuration and live occupancy: requests hold a
		// slot until the backend call ends; new requests queue beyond it.
		"rate_limit": be.rateLimit(),
		"active":     be.Active(),
	}
}

// buildClient constructs the upstream client, applying the configured
// generation timeout (config.GenTimeout; 0 = no timeout).
func (s *Server) buildClient(t client.BackendType, endpoint, token string) client.Client {
	timeout := s.cfg.Get().GenTimeout
	switch t {
	case client.BackendOllama:
		return client.NewOllamaClient(endpoint, token, timeout)
	case client.BackendOpenAI:
		return client.NewOpenAIClient(endpoint, token, timeout)
	case client.BackendAnthropic:
		return client.NewAnthropicClient(endpoint, token, timeout)
	default:
		return nil
	}
}

func generateID() string {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		return "be_" + time.Now().Format("20060102150405000")
	}
	return "be_" + hex.EncodeToString(b)
}
