package responder

import (
	"sync"
	"time"
)

type deliveryState uint8

const (
	deliveryNew deliveryState = iota
	// deliveryHeld: a copy of the command is held by a worker of this process and no effect has started.
	deliveryHeld
	// deliveryRunning: Invoke was called, or an unconfirmed command is being answered; the worker that holds the
	// command will conclude it.
	deliveryRunning
	// deliveryUnconfirmed: Invoke was called in this process and the delivery was not acknowledged afterwards. Whatever
	// the effect did, it is not run again here; a redelivery is answered with ReasonRedelivered.
	deliveryUnconfirmed
)

const (
	registryLimit = 4096
	registryTTL   = time.Hour
)

// startedRegistry is the process-local memory that keeps a redelivered command from running its effect a second time. It
// is bounded; it cannot know what another process did, which is why the delivery count is also given to Invoke.
type startedRegistry struct {
	mu      sync.Mutex
	now     func() time.Time
	entries map[string]registryEntry
}

type registryEntry struct {
	state deliveryState
	at    time.Time
}

func newStartedRegistry(now func() time.Time) *startedRegistry {
	return &startedRegistry{now: now, entries: map[string]registryEntry{}}
}

// claim records that a copy of the command with request id key is now held and returns what was known before.
// deliveryNew means the caller owns a command never seen here; deliveryUnconfirmed means the caller owns a command
// whose effect may already have run; deliveryHeld and deliveryRunning mean this copy is a duplicate of one a worker is
// already handling and must be dropped. An empty key means the command has no id and nothing is recorded.
func (r *startedRegistry) claim(key string) deliveryState {
	if key == "" {
		return deliveryNew
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.evictLocked()
	e, ok := r.entries[key]
	switch {
	case !ok:
		r.entries[key] = registryEntry{state: deliveryHeld, at: r.now()}
		return deliveryNew
	case e.state == deliveryUnconfirmed:
		r.entries[key] = registryEntry{state: deliveryRunning, at: r.now()}
	}
	return e.state
}

func (r *startedRegistry) holds(key string) bool {
	if key == "" {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[key]
	return ok && (e.state == deliveryHeld || e.state == deliveryRunning)
}

func (r *startedRegistry) markRunning(key string) {
	if key == "" {
		return
	}
	r.mu.Lock()
	r.entries[key] = registryEntry{state: deliveryRunning, at: r.now()}
	r.mu.Unlock()
}

// release ends the worker's hold. An acknowledged command is forgotten; a command whose effect may have run and that
// was not acknowledged is remembered as unconfirmed; a command that never started is forgotten.
func (r *startedRegistry) release(key string, acknowledged bool) {
	if key == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if e, ok := r.entries[key]; ok && !acknowledged && e.state == deliveryRunning {
		r.entries[key] = registryEntry{state: deliveryUnconfirmed, at: r.now()}
		return
	}
	delete(r.entries, key)
}

func (r *startedRegistry) forget(key string) {
	if key == "" {
		return
	}
	r.mu.Lock()
	delete(r.entries, key)
	r.mu.Unlock()
}

func (r *startedRegistry) evictLocked() {
	if len(r.entries) < registryLimit {
		return
	}
	now := r.now()
	var oldest string
	var oldestAt time.Time
	for key, e := range r.entries {
		if now.Sub(e.at) > registryTTL {
			delete(r.entries, key)
		} else if oldestAt.IsZero() || e.at.Before(oldestAt) {
			oldest, oldestAt = key, e.at
		}
	}
	if len(r.entries) >= registryLimit {
		delete(r.entries, oldest)
	}
}
