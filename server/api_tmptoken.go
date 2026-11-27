package server

import (
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"time"
)

// Admin API for temporary tokens (see auth_token.go): short-lived bearer
// tokens required from clients whose source IP matches the -tmptoken /
// tmptoken_rules IP rules. Tokens live only in memory and expire after
// their TTL; like the rest of /admin these endpoints are unauthenticated.
//
// GET    /admin/tmptoken       - list live tokens (id, token, expiry)
// POST   /admin/tmptoken       - create one; body optional {"ttl_sec": N}
//                                (default 3600 = 1h; e.g. 1800 = 30min)
// DELETE /admin/tmptoken/<id>  - revoke a token before its expiry

// tmpTokenView renders one temporary token for admin output. The token is
// included in full so the operator can hand it out; /admin is assumed to
// be off untrusted networks (see the security notes).
func tmpTokenView(t *tmpToken) map[string]interface{} {
	return map[string]interface{}{
		"id":         t.ID,
		"token":      t.Token,
		"expires_at": t.Expires.UTC().Format(time.RFC3339),
		"ttl_sec":    int64(time.Until(t.Expires) / time.Second),
	}
}

// handleAdminTmpToken serves GET/POST /admin/tmptoken.
func (s *Server) handleAdminTmpToken(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.listTmpTokens(w)
	case http.MethodPost:
		s.createTmpToken(w, r)
	default:
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

// handleAdminTmpTokenDetail serves DELETE /admin/tmptoken/<id>.
func (s *Server) handleAdminTmpTokenDetail(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/admin/tmptoken/")
	if id == "" || !s.tmpTokens.remove(id) {
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "no such tmp token"})
		return
	}
	log.Printf("[admin] tmp token %s revoked", id)
	s.events.emit(topicTmpToken)
	respondJSON(w, http.StatusOK, map[string]string{"deleted": id})
}

func (s *Server) listTmpTokens(w http.ResponseWriter) {
	tokens := s.tmpTokens.list()
	views := make([]map[string]interface{}, 0, len(tokens))
	for _, t := range tokens {
		views = append(views, tmpTokenView(t))
	}
	respondJSON(w, http.StatusOK, map[string]interface{}{"tokens": views})
}

func (s *Server) createTmpToken(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TTLSec *int64 `json:"ttl_sec"`
	}
	if r.ContentLength != 0 {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
	}
	var ttl time.Duration
	if body.TTLSec != nil {
		if *body.TTLSec <= 0 {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": "ttl_sec must be a positive number of seconds"})
			return
		}
		ttl = time.Duration(*body.TTLSec) * time.Second
	}
	token, err := s.tmpTokens.create(ttl)
	if err != nil {
		log.Printf("[admin] tmp token create failed: %v", err)
		respondJSON(w, http.StatusInternalServerError, map[string]string{"error": "token generation failed"})
		return
	}
	log.Printf("[admin] tmp token %s created (expires %s)", token.ID, token.Expires.UTC().Format(time.RFC3339))
	s.events.emit(topicTmpToken)
	respondJSON(w, http.StatusCreated, tmpTokenView(token))
}
