package server

// Model availability APIs and cache synchronization.
//
// The model list APIs (GET /api/tags, GET /api/openai/v1/models) show only
// models with a registered backend by default, read from the lazily
// maintained availability cache (cache.go); ?all=1 lists every mock model
// without any availability check. GET /admin/models always lists everything
// (full admin view, no ?all needed).
//
// Availability propagates through a chain of cllama servers:
//
//   - A backend register/unregister/bind/enable-disable refreshes the local
//     cache; when the cached set changes, the change hook reports the fresh
//     cache to every connected parent (POST /admin/models/report).
//   - A child's report updates the parent's stored child cache; if the
//     parent's own availability changed, the same hook carries it further
//     up the chain (recursively).
//   - POST /admin/models/sync forces the whole procedure manually: refresh
//     locally, ask every connected child cllama to sync (recursively, via
//     the tunnel; children report their updates back to us), then report
//     the fresh cache to every parent. Each hop is bounded by
//     AvailabilityTimeout (5s), overridable per sync via ?timeout=.

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"
)

// reportAvailability pushes the current availability cache to every
// connected parent cllama. Serialized so bursts of registry changes result
// in ordered reports rather than a race of concurrent ones.
func (s *Server) reportAvailability() {
	s.reportMu.Lock()
	defer s.reportMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), AvailabilityTimeout)
	defer cancel()

	models := s.router.AvailableModels()
	for id, res := range s.parents.ReportAvailability(ctx, models) {
		switch {
		case res == "ok":
		case len(res) > 7 && res[:7] == "skipped":
			// parent not connected: nothing to do
		default:
			log.Printf("[models] availability report to parent %s failed: %s", id, res)
		}
	}
}

// syncAvailability runs one manual availability synchronization: local
// refresh, recursive child syncs (children report their fresh caches to us
// while this is in flight), then a report of the updated cache to every
// parent (which recursively propagates upward when their own cache
// changed). The returned map is the admin-facing summary.
func (s *Server) syncAvailability(ctx context.Context, timeout time.Duration) map[string]interface{} {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	changed := s.router.RefreshAvailability()
	children := s.router.SyncChildren(ctx)
	parents := s.parents.ReportAvailability(ctx, s.router.AvailableModels())

	return map[string]interface{}{
		"status":   "ok",
		"changed":  changed,
		"models":   s.router.AvailableModels(),
		"children": children,
		"parents":  parents,
	}
}

// handleAdminModelsSync serves POST /admin/models/sync: manual refresh of
// the availability cache for this server and (recursively) all connected
// child cllamas, followed by a report of the fresh cache to the parents.
// Optional ?timeout=<duration> overrides the per-hop 5s default.
func (s *Server) handleAdminModelsSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	timeout := AvailabilityTimeout
	if v := r.URL.Query().Get("timeout"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid timeout, e.g. timeout=5s"})
			return
		}
		timeout = d
	}
	respondJSON(w, http.StatusOK, s.syncAvailability(r.Context(), timeout))
}

// handleAdminModelsReport serves POST /admin/models/report, called by
// child cllamas to report their availability cache (and by a syncing child
// as part of its sync). The stored copy is compared against the fresh one;
// a change cascades upward through the availability change hook.
func (s *Server) handleAdminModelsReport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	if !s.checkParentAuth(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid or missing token"})
		return
	}

	var body struct {
		BackendID string   `json:"backend_id"`
		Models    []string `json:"models"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.BackendID == "" {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: backend_id is required"})
		return
	}

	if !s.router.SetChildCache(body.BackendID, body.Models) {
		// Stale report from a child whose tunnel stream has been replaced;
		// its next connection re-seeds the cache via the tunnel ask.
		log.Printf("[models] availability report for unknown backend %q dropped", body.BackendID)
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "unknown tunnel backend"})
		return
	}
	respondJSON(w, http.StatusOK, map[string]string{"status": "recorded", "id": body.BackendID})
}

// listableModels returns the mock models a public model list API should
// show: the full list when ?all=1 was requested (no availability check),
// otherwise only the models currently served according to the
// availability cache.
func (s *Server) listableModels(r *http.Request) []string {
	if r.URL.Query().Get("all") == "1" {
		return s.router.Models()
	}
	return s.router.AvailableModels()
}
