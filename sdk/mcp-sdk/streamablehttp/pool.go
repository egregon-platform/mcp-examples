package streamablehttp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

const (
	// idleSessionTTL is how long a session that no call uses is kept. Sessions of Mcps that were deleted or
	// rebound, and of override Secrets nobody uses any more, disappear this way: the SDK tells an Implementation
	// nothing about that.
	idleSessionTTL = 10 * time.Minute
	maxSessions    = 256
	closeTimeout   = 5 * time.Second
	closeParallel  = 8
)

type Key struct {
	McpUID      string
	URL         string
	Credentials string
	Override    bool
	Generation  string
}

// Initializer prepares a freshly initialized session before any call can use it. The value it returns becomes
// Session.Binding. It runs once per opened session, under the one opening of the Key, so concurrent callers of the same
// Key wait for it. A failure closes the session at the upstream and is returned to the caller that opened it.
type Initializer func(ctx context.Context, s *Session) (binding any, err error)

type Target struct {
	Key         Key
	Headers     http.Header
	Initializer Initializer
}

type Pool struct {
	client     *http.Client
	clientName string
	log        *slog.Logger

	mu         sync.Mutex
	entries    map[Key]*entry
	closing    sync.WaitGroup
	closeSlots chan struct{}
	closed     bool
}

type entry struct {
	key  Key
	slot chan struct{}

	sess     *Session
	users    int
	retired  bool
	lastUsed time.Time
}

func NewPool(client *http.Client, clientName string, log *slog.Logger) *Pool {
	return &Pool{client: client, clientName: clientName, log: log, entries: map[Key]*entry{}, closeSlots: make(chan struct{}, closeParallel)}
}

var errPoolClosed = errors.New("the controller is shutting down")

// With runs f with the session of the target, opening it when needed. When the upstream says it no longer knows the
// session (HTTP 404 to a request that carried the session id) it did not process the request, so the session is opened
// again, the Initializer runs again, and f runs once more. Any other failure is f's own and is never repeated here.
func (p *Pool) With(ctx context.Context, t Target, f func(*Session) error) error {
	e, err := p.acquire(t.Key)
	if err != nil {
		return err
	}
	defer p.release(e)
	for attempt := 0; ; attempt++ {
		s, err := p.session(ctx, e, t)
		if err != nil {
			return err
		}
		err = f(s)
		p.finish(e, s)
		if errors.Is(err, ErrSessionGone) && attempt == 0 {
			p.forget(e, s)
			continue
		}
		return err
	}
}

func (p *Pool) acquire(key Key) (*entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, errPoolClosed
	}
	e, ok := p.entries[key]
	if !ok {
		if !key.Override {
			// One default context per Mcp lifetime: a changed URL, default Secret or generation supersedes the older one.
			for k, old := range p.entries {
				if k.McpUID == key.McpUID && !k.Override {
					p.retireLocked(old)
				}
			}
		}
		p.evictOverCapLocked()
		e = &entry{key: key, slot: make(chan struct{}, 1)}
		p.entries[key] = e
	}
	e.users++
	e.lastUsed = time.Now()
	return e, nil
}

func (p *Pool) release(e *entry) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e.users--
	e.lastUsed = time.Now()
	if e.retired && e.users == 0 {
		p.closeEntryLocked(e)
	}
}

func (p *Pool) session(ctx context.Context, e *entry, t Target) (*Session, error) {
	select {
	case e.slot <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-e.slot }()

	p.mu.Lock()
	s := e.sess
	if s != nil && s.retired.Load() {
		p.retireSessionLocked(e, s)
		s = nil
	}
	if s != nil {
		s.users++
	}
	p.mu.Unlock()
	if s != nil {
		return s, nil
	}
	s, err := p.open(ctx, t)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	e.sess = s
	s.users++
	p.mu.Unlock()
	p.log.Info("upstream session opened", "mcp_uid", e.key.McpUID, "credentials", credentialsKind(e.key))
	return s, nil
}

func (p *Pool) open(ctx context.Context, t Target) (*Session, error) {
	s, err := openSession(ctx, p.client, p.clientName, t.Key.URL, t.Headers)
	if err == nil && t.Initializer != nil {
		s.binding, err = t.Initializer(ctx, s)
	}
	if err != nil {
		if s != nil {
			p.mu.Lock()
			p.closeSessionLocked(s)
			p.mu.Unlock()
		}
		return nil, err
	}
	return s, nil
}

func credentialsKind(k Key) string {
	switch {
	case k.Override:
		return "override"
	case k.Credentials == "anonymous":
		return "anonymous"
	}
	return "default"
}

func (p *Pool) finish(e *entry, s *Session) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s.users--
	if s.retired.Load() {
		p.retireSessionLocked(e, s)
	}
	if s.closeWhenDrained && s.users == 0 {
		p.closeSessionLocked(s)
	}
}

func (p *Pool) retireSessionLocked(e *entry, s *Session) {
	s.closeWhenDrained = true
	if e.sess == s {
		e.sess = nil
	}
	if s.users == 0 {
		p.closeSessionLocked(s)
	}
}

func (p *Pool) forget(e *entry, s *Session) {
	p.mu.Lock()
	if e.sess == s {
		e.sess = nil
	}
	p.mu.Unlock()
}

func (p *Pool) retireLocked(e *entry) {
	e.retired = true
	if p.entries[e.key] == e {
		delete(p.entries, e.key)
	}
	if e.users == 0 {
		p.closeEntryLocked(e)
	}
}

func (p *Pool) closeEntryLocked(e *entry) {
	if p.entries[e.key] == e {
		delete(p.entries, e.key)
	}
	s := e.sess
	e.sess = nil
	if s != nil && s.users == 0 {
		p.closeSessionLocked(s)
	}
}

func (p *Pool) closeSessionLocked(s *Session) {
	if s.closeScheduled {
		return
	}
	s.closeScheduled = true
	p.closing.Add(1)
	go func() {
		defer p.closing.Done()
		p.closeSlots <- struct{}{}
		defer func() { <-p.closeSlots }()
		ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		s.close(ctx)
	}()
}

func (p *Pool) evictOverCapLocked() {
	for len(p.entries) >= maxSessions {
		var oldest *entry
		for _, e := range p.entries {
			if e.users == 0 && (oldest == nil || e.lastUsed.Before(oldest.lastUsed)) {
				oldest = e
			}
		}
		if oldest == nil {
			return
		}
		p.closeEntryLocked(oldest)
	}
}

func (p *Pool) Reap(ctx context.Context) {
	ticker := time.NewTicker(idleSessionTTL / 4)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			p.mu.Lock()
			for _, e := range p.entries {
				if e.users == 0 && now.Sub(e.lastUsed) >= idleSessionTTL {
					p.closeEntryLocked(e)
				}
			}
			p.mu.Unlock()
		}
	}
}

func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	var idle []*entry
	for _, e := range p.entries {
		e.retired = true
		if e.users == 0 {
			idle = append(idle, e)
		}
	}
	for _, e := range idle {
		p.closeEntryLocked(e)
	}
	p.mu.Unlock()
	p.closing.Wait()
}
