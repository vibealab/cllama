package server

// This file tracks which of the server's mock models are currently
// available: those served by at least one registered, enabled backend —
// including models a connected child cllama serves through the reverse
// tunnel, judged from the availability cache that child reports.
//
// The cache is lazy: it is recomputed on demand and whenever the backend
// registry or a child's reported cache changes, so the model list APIs
// read a stored result instead of probing backends per request. Whenever a
// recomputation yields a different set than the stored one, an optional
// change hook fires; the server uses it to report the fresh cache to its
// parent cllamas, which recursively propagates availability up the chain.

import (
	"context"
	"sync"
	"time"
)

// AvailabilityTimeout bounds each hop of availability propagation: asking
// a connected child cllama for its local cache, the recursive child leg of
// POST /admin/models/sync, and a POST /admin/models/report. Every hop is
// assumed to be a quick local operation.
const AvailabilityTimeout = 5 * time.Second

// Backend is the availability-relevant snapshot of one registered backend.
type Backend struct {
	ID       string
	Tunnel   bool              // true for a child cllama connected via the reverse tunnel
	Disabled bool              // excluded from routing (and from availability)
	Bindings map[string]string // mock model -> upstream model name
}

// ChildQuerier fetches the available models from a connected child cllama
// (the child's own availability cache, covering its local backends and its
// own children).
type ChildQuerier func(ctx context.Context, backendID string) ([]string, error)

// ChildSyncer asks a connected child cllama to refresh its availability
// (recursively, through its own children) and report the result back; it
// returns the child's updated list of available models.
type ChildSyncer func(ctx context.Context, backendID string) ([]string, error)

// Cache stores which mock models are currently available. All methods are
// safe for concurrent use.
//
// The snapshot / querier callbacks are invoked with the cache lock held;
// they may take the caller's own (backend registry) lock, but the caller
// must never call into Cache while holding that lock (lock order: cache
// lock -> registry lock).
type Cache struct {
	mu        sync.Mutex
	models    []string // all mock models, in listing order
	snapshot  func() []Backend
	querier   ChildQuerier
	syncer    ChildSyncer
	onChanged func()

	child    map[string][]string // tunnel backend id -> models the child reports available
	avail    []string            // cached set of available mock models (ordered by models)
	computed bool                // false only before the first computation (change detection)
	valid    bool                // false when a connected child's cache is still unknown (asked lazily)
}

// NewCache creates an availability cache for the given mock models.
// snapshot returns the current backend registry; querier and syncer
// contact connected child cllamas and may be nil (children are then
// assumed available while connected, until they report otherwise).
func NewCache(models []string, snapshot func() []Backend, querier ChildQuerier, syncer ChildSyncer) *Cache {
	c := &Cache{
		models:   models,
		snapshot: snapshot,
		querier:  querier,
		syncer:   syncer,
		child:    make(map[string][]string),
	}
	c.recomputeLocked(false) // seed: empty set, so later changes are detected
	return c
}

// OnChanged installs a hook called (in a fresh goroutine) whenever a
// recomputation changes the cached set of available models.
func (c *Cache) OnChanged(fn func()) {
	c.mu.Lock()
	c.onChanged = fn
	c.mu.Unlock()
}

// AvailableModels returns the cached models that have a serving backend,
// in the order of the server's mock model list. The set is recomputed
// lazily whenever a connected child cllama's cache is not yet known: such
// children are asked for their local cache (bounded by AvailabilityTimeout,
// optimistically assumed available while they do not answer).
func (c *Cache) AvailableModels() []string {
	c.mu.Lock()
	changed := false
	if !c.valid {
		changed = c.recomputeLocked(true)
	}
	out := make([]string, len(c.avail))
	copy(out, c.avail)
	hook := c.onChanged
	c.mu.Unlock()

	if changed && hook != nil {
		go hook()
	}
	return out
}

// Refresh recomputes the cached set from the current backend registry and
// the child caches reported so far (no child is queried on the network),
// reports whether the set changed, and fires the change hook when it did.
// Called by the server on backend register/unregister/bind/enable/disable.
func (c *Cache) Refresh() bool {
	return c.refresh(false)
}

// SetChildCache stores the availability reported by a connected child
// cllama and recomputes the set; it reports whether backendID names a
// currently connected tunnel backend (unknown ids mean the child's tunnel
// connection is stale and the report is dropped).
func (c *Cache) SetChildCache(backendID string, models []string) bool {
	c.mu.Lock()
	if !c.isTunnelLocked(backendID) {
		c.mu.Unlock()
		return false
	}
	c.child[backendID] = append([]string(nil), models...)
	changed := c.recomputeLocked(false)
	hook := c.onChanged
	c.mu.Unlock()

	if changed && hook != nil {
		go hook()
	}
	return true
}

// SyncChildren asks every connected child cllama to refresh its own
// availability and report back (it does the reporting itself, e.g. via
// POST /admin/models/report; the sync reply's model list is applied here
// as well). Calls run concurrently and share ctx. It returns a per-child
// result map: backend id -> "ok" or the error message.
func (c *Cache) SyncChildren(ctx context.Context) map[string]string {
	c.mu.Lock()
	ids := c.tunnelIDsLocked()
	syncer := c.syncer
	c.mu.Unlock()

	results := make(map[string]string, len(ids))
	if syncer == nil || len(ids) == 0 {
		return results
	}

	var (
		wg  sync.WaitGroup
		rmu sync.Mutex
	)
	for _, id := range ids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			res := "ok"
			models, err := syncer(ctx, id)
			if err != nil {
				res = err.Error()
			} else {
				c.SetChildCache(id, models)
			}
			rmu.Lock()
			results[id] = res
			rmu.Unlock()
		}(id)
	}
	wg.Wait()
	return results
}

// refresh runs one recomputation outside the lock and fires the hook on
// change.
func (c *Cache) refresh(ask bool) bool {
	c.mu.Lock()
	changed := c.recomputeLocked(ask)
	hook := c.onChanged
	c.mu.Unlock()

	if changed && hook != nil {
		go hook()
	}
	return changed
}

// recomputeLocked rebuilds the cached set from a fresh backend snapshot.
// When ask is set, children without a reported cache are queried (with an
// AvailabilityTimeout per child); in either case their bound models are
// optimistically assumed available until they answer, report, or sync.
//
// The caller must hold c.mu.
func (c *Cache) recomputeLocked(ask bool) bool {
	backends := c.snapshot()

	// Forget child caches of disconnected backends.
	live := make(map[string]bool, len(backends))
	for _, be := range backends {
		if be.Tunnel {
			live[be.ID] = true
		}
	}
	for id := range c.child {
		if !live[id] {
			delete(c.child, id)
		}
	}

	avail := make(map[string]bool, len(c.models))
	for _, be := range backends {
		if be.Disabled {
			continue
		}
		if !be.Tunnel {
			for mock := range be.Bindings {
				avail[mock] = true
			}
			continue
		}
		// Tunnel backend: the child decides availability through its own
		// reported cache (its mock models; a binding's upstream name is
		// the model on the child).
		models, known := c.child[be.ID]
		if !known && ask && c.querier != nil {
			ctx, cancel := context.WithTimeout(context.Background(), AvailabilityTimeout)
			got, err := c.querier(ctx, be.ID)
			cancel()
			if err == nil {
				c.child[be.ID] = got
				models, known = got, true
			}
		}
		for mock, upstream := range be.Bindings {
			if !known {
				avail[mock] = true // connected child, cache not yet known
				continue
			}
			for _, m := range models {
				if m == upstream {
					avail[mock] = true
					break
				}
			}
		}
	}

	var pendingChild bool
	for _, be := range backends {
		if be.Tunnel && !be.Disabled {
			if _, ok := c.child[be.ID]; !ok && c.querier != nil {
				pendingChild = true // not answered yet: ask lazily on next read
			}
		}
	}

	next := make([]string, 0, len(c.models))
	for _, m := range c.models {
		if avail[m] {
			next = append(next, m)
		}
	}

	changed := c.computed && !equalSets(c.avail, next)
	c.avail = next
	c.computed = true
	c.valid = !pendingChild
	return changed
}

// isTunnelLocked reports whether id names a currently connected tunnel
// backend. The caller must hold c.mu.
func (c *Cache) isTunnelLocked(id string) bool {
	for _, be := range c.snapshot() {
		if be.ID == id && be.Tunnel {
			return true
		}
	}
	return false
}

// tunnelIDsLocked lists the currently connected tunnel backends. The
// caller must hold c.mu.
func (c *Cache) tunnelIDsLocked() []string {
	var ids []string
	for _, be := range c.snapshot() {
		if be.Tunnel {
			ids = append(ids, be.ID)
		}
	}
	return ids
}

// equalSets compares two model lists as sets.
func equalSets(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	set := make(map[string]bool, len(a))
	for _, m := range a {
		set[m] = true
	}
	for _, m := range b {
		if !set[m] {
			return false
		}
	}
	return true
}
