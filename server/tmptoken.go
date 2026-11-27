package server

// Temporary ("tmp") token auth, seeded from the -tmptoken flag and managed
// at runtime via GET/POST/DELETE /admin/tmptoken (see api_tmptoken.go).
//
// -tmptoken takes a "; "-separated list of source-IP rules (IPs or CIDRs);
// a "-" prefix marks an exclude rule:
//
//	"10.111.123.0/24;192.168.1.100"        include rules
//	"-192.168.1.1/24;192.168.1.100"        mixed rules
//	"-192.168.1.1/24;-127.0.0.1"           exclude rules
//
// While rules are configured, API authentication changes shape: the
// request's source IP (first X-Forwarded-For entry when it parses as an
// IP, otherwise the real socket address) is matched against the rules
// first — the most specific rule wins, exclude beats include on a tie:
//
//   - include rule match: the request must present a valid temporary
//     token (-token is not accepted);
//   - exclude rule match: fall back to the -token behaviour;
//   - no rule matches: fall back to -token when the rule list contains
//     only include rules; when it contains any exclude rule, a temporary
//     token is required (the excludes are carve-outs from an otherwise
//     tmp-token-only policy).
//
// Temporary tokens live only in memory (tmpTokenStore below) and expire
// after their TTL; a sweeper goroutine drops them past due, and
// validation double-checks expiry between sweeps.

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// tmpTokenDefaultTTL is the temporary-token lifetime used when a create
// request does not ask for a specific one (30min, 1h, ...).
const tmpTokenDefaultTTL = time.Hour

// tmpTokenSweepInterval is how often the sweeper goroutine scans for
// expired temporary tokens.
const tmpTokenSweepInterval = 10 * time.Second

// ── IP rules ──────────────────────────────────────────────────────────────

// tmpRule is a single parsed -tmptoken rule: a network plus its polarity
// (exclude = fall back to -token; include = require a tmp token).
type tmpRule struct {
	net     *net.IPNet
	exclude bool
}

// parseTmpRules parses the raw -tmptoken / tmptoken_rules string. Empty
// entries are skipped; an invalid token is an error so a typo can never
// silently widen or narrow the rule set.
func parseTmpRules(raw string) ([]tmpRule, error) {
	var rules []tmpRule
	for _, tok := range strings.Split(raw, ";") {
		tok = strings.TrimSpace(tok)
		if tok == "" {
			continue
		}
		exclude := false
		if strings.HasPrefix(tok, "-") {
			exclude = true
			tok = strings.TrimSpace(tok[1:])
		}
		var ipnet *net.IPNet
		if strings.Contains(tok, "/") {
			_, n, err := net.ParseCIDR(tok)
			if err != nil {
				return nil, fmt.Errorf("invalid tmptoken rule %q: %v", tok, err)
			}
			ipnet = n
		} else {
			ip := net.ParseIP(tok)
			if ip == nil {
				return nil, fmt.Errorf("invalid tmptoken rule %q: not an IP or CIDR", tok)
			}
			bits := 32
			if ip.To4() == nil {
				bits = 128
			}
			ipnet = &net.IPNet{IP: ip, Mask: net.CIDRMask(bits/8, bits)}
		}
		rules = append(rules, tmpRule{net: ipnet, exclude: exclude})
	}
	return rules, nil
}

// tmpTokenRequired reports whether a request from ip must present a
// temporary token instead of the API token. The most specific matching
// rule (longest prefix) decides; on equal length exclude wins. When no
// rule matches, any exclude rule in the set implies "tmp token required
// by default", otherwise the -token behaviour applies.
func tmpTokenRequired(rules []tmpRule, ip net.IP) bool {
	hasExclude := func() bool {
		for _, r := range rules {
			if r.exclude {
				return true
			}
		}
		return false
	}
	if ip == nil {
		// Unresolvable source address: treat as "no rule matched".
		return hasExclude()
	}
	var best *tmpRule
	bestLen := -1
	for i := range rules {
		if !rules[i].net.Contains(ip) {
			continue
		}
		ones, _ := rules[i].net.Mask.Size()
		if ones > bestLen || (ones == bestLen && rules[i].exclude) {
			best, bestLen = &rules[i], ones
		}
	}
	if best == nil {
		return hasExclude()
	}
	return !best.exclude
}

// clientIP resolves a request's source IP: the first X-Forwarded-For entry
// when it parses as an IP (cllama typically runs behind a reverse proxy),
// otherwise the real socket address. Nil when neither parses.
func clientIP(r *http.Request) net.IP {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if ip := net.ParseIP(strings.TrimSpace(strings.Split(xff, ",")[0])); ip != nil {
			return ip
		}
	}
	host := r.RemoteAddr
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return net.ParseIP(host)
}

// currentTmpRules returns the parsed tmptoken IP rules from the current
// config, memoising the parse while the raw string is unchanged.
func (s *Server) currentTmpRules() []tmpRule {
	raw := s.cfg.Get().TmpTokenRules
	s.tmpRuleMu.Lock()
	defer s.tmpRuleMu.Unlock()
	if s.tmpRuleRaw != raw || s.tmpRuleSet == nil && raw != "" {
		rules, err := parseTmpRules(raw)
		if err != nil {
			// Unreachable in practice: PUT /admin/config validates.
			// Keep the previous set rather than silently disabling auth.
			rules = s.tmpRuleSet
		}
		s.tmpRuleRaw, s.tmpRuleSet = raw, rules
	}
	return s.tmpRuleSet
}

// ── API-token middleware ──────────────────────────────────────────────────

// apiTokenAllowed reports whether a request may pass the LLM API auth
// gate, applying the tmp-token IP rules first (see the header comment)
// and then the -token comparison (an empty -token means unauthenticated).
func (s *Server) apiTokenAllowed(r *http.Request, token string) bool {
	if rules := s.currentTmpRules(); len(rules) > 0 && tmpTokenRequired(rules, clientIP(r)) {
		return token != "" && s.tmpTokens.validate(token)
	}
	want := s.cfg.Get().APIToken
	if want == "" {
		return true
	}
	return token != "" && subtle.ConstantTimeCompare([]byte(token), []byte(want)) == 1
}

// ── tmp token store ───────────────────────────────────────────────────────

// tmpToken is one issued temporary token.
type tmpToken struct {
	ID      string
	Token   string
	Expires time.Time
}

// tmpTokenStore keeps issued temporary tokens in memory. The sweeper
// goroutine drops expired tokens every tmpTokenSweepInterval; validate
// also checks the deadline so tokens never outlive their TTL between
// sweeps.
type tmpTokenStore struct {
	mu       sync.Mutex
	byToken  map[string]*tmpToken
	byID     map[string]*tmpToken
	stopOnce sync.Once
	stopCh   chan struct{}
}

func newTmpTokenStore() *tmpTokenStore {
	st := &tmpTokenStore{
		byToken: make(map[string]*tmpToken),
		byID:    make(map[string]*tmpToken),
		stopCh:  make(chan struct{}),
	}
	go st.sweepLoop()
	return st
}

// sweepLoop is the TTL monitor goroutine: it drops expired tokens until
// the store is stopped.
func (st *tmpTokenStore) sweepLoop() {
	t := time.NewTicker(tmpTokenSweepInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			st.sweep(time.Now())
		case <-st.stopCh:
			return
		}
	}
}

func (st *tmpTokenStore) sweep(now time.Time) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for tok, t := range st.byToken {
		if !t.Expires.After(now) {
			delete(st.byToken, tok)
			delete(st.byID, t.ID)
		}
	}
}

// create issues a fresh token valid for ttl (ttl <= 0 selects
// tmpTokenDefaultTTL).
func (st *tmpTokenStore) create(ttl time.Duration) (*tmpToken, error) {
	if ttl <= 0 {
		ttl = tmpTokenDefaultTTL
	}
	token, err := randomHexToken("tmp_", 16)
	if err != nil {
		return nil, err
	}
	id, err := randomHexToken("tk_", 6)
	if err != nil {
		return nil, err
	}
	t := &tmpToken{ID: id, Token: token, Expires: time.Now().Add(ttl)}
	st.mu.Lock()
	st.byToken[t.Token] = t
	st.byID[t.ID] = t
	st.mu.Unlock()
	return t, nil
}

// validate reports whether token is a live (unexpired) temporary token.
func (st *tmpTokenStore) validate(token string) bool {
	now := time.Now()
	st.mu.Lock()
	defer st.mu.Unlock()
	t, ok := st.byToken[token]
	if !ok {
		return false
	}
	if !t.Expires.After(now) {
		delete(st.byToken, token)
		delete(st.byID, t.ID)
		return false
	}
	return true
}

// remove deletes a token by id; reports whether it existed.
func (st *tmpTokenStore) remove(id string) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	t, ok := st.byID[id]
	if !ok {
		return false
	}
	delete(st.byID, id)
	delete(st.byToken, t.Token)
	return true
}

// list returns live tokens sorted by expiry (soonest first).
func (st *tmpTokenStore) list() []*tmpToken {
	now := time.Now()
	st.mu.Lock()
	defer st.mu.Unlock()
	out := make([]*tmpToken, 0, len(st.byID))
	for id, t := range st.byID {
		if !t.Expires.After(now) {
			delete(st.byID, id)
			delete(st.byToken, t.Token)
			continue
		}
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Expires.Before(out[j].Expires) })
	return out
}

// Stop ends the sweeper goroutine.
func (st *tmpTokenStore) Stop() {
	st.stopOnce.Do(func() { close(st.stopCh) })
}

// randomHexToken builds "<prefix><2n hex chars>" from crypto/rand.
func randomHexToken(prefix string, n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return prefix + hex.EncodeToString(b), nil
}
