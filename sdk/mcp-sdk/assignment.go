package mcpsdk

import (
	"context"
	"errors"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/zefir01/ai-platform/services/egregon/core"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/bootstrap"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"
)

const (
	reasonConsumerNotFound = "consumer_not_found"
	reasonConsumerMismatch = "consumer_mismatch"
)

type assignment struct {
	m       *manager
	ns      string
	name    string
	uid     string
	durable string
	scope   core.ResourceScope

	ctx    context.Context
	cancel context.CancelFunc
	wake   chan struct{}
	// ended is closed when run has stopped reading commands for good (the context was cancelled, whether by the manager
	// or by the live binding gate); handlers that are still finishing do not delay it.
	ended       chan struct{}
	responder   *responder.Responder
	catalogues  *catalogueCache
	calls       sync.Map
	statusLoops sync.WaitGroup
}

func (m *manager) newAssignment(parent context.Context, obj mcpObject) (*assignment, error) {
	durable, err := bootstrap.AssignmentConsumerName(m.doc.Workspace.TenantSlug, obj.uid, m.doc.Controller.UID)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	scope, err := core.ExactResource(m.doc.Workspace.Path, core.KindMcp, obj.namespace, obj.name)
	if err != nil {
		// The names were validated by the API server; a scope Core refuses is a defect of the input, not a retry case.
		m.log.Error("the Mcp cannot be addressed", "mcp", obj.namespace+"/"+obj.name, "error", err.Error())
	}
	a := &assignment{
		m: m, ns: obj.namespace, name: obj.name, uid: obj.uid,
		durable: durable,
		scope:   scope,
		ctx:     ctx, cancel: cancel,
		wake:       make(chan struct{}, 1),
		ended:      make(chan struct{}),
		catalogues: newCatalogueCache(m.policy, m.now),
	}
	a.responder, err = responder.New(ctx, m.pool, responder.Config{
		Client: m.client, Recipients: m, Handler: a, Policy: m.policy.delivery(),
		Logger: m.log.With("mcp", a.ns+"/"+a.name), Record: a.recordCall,
	})
	if err != nil {
		cancel()
		return nil, err
	}
	return a, nil
}

func (a *assignment) poke() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

func (a *assignment) hasEnded() bool {
	select {
	case <-a.ended:
		return true
	default:
		return false
	}
}

func (a *assignment) current() (mcpObject, bool) {
	obj, ok := a.m.lookupMcp(a.ns, a.name)
	if !ok || obj.uid != a.uid || !a.m.serves(obj) {
		return mcpObject{}, false
	}
	return obj, true
}

func (a *assignment) backoff() wait.Backoff { return responder.Backoff(a.m.policy.MaxBackoff) }

func (a *assignment) run() {
	defer func() { a.statusLoops.Wait(); a.responder.Wait() }()
	defer close(a.ended)

	backoff := a.backoff()
	statusStarted := false
	for a.ctx.Err() == nil {
		consumer, err := a.bind()
		if err != nil {
			return
		}
		// The status is what makes the Mcp addressable (the AuthServer admits a call only to a Ready, known catalogue),
		// and the stream keeps a command only for a subject that has a consumer: a command sent before the consumer
		// exists is lost without an error and a repeat does not recover it. A successful bind proves the consumer
		// exists, so the first status is written only after it. The status loop then lives as long as the assignment,
		// across rebinds.
		if !statusStarted {
			statusStarted = true
			a.statusLoops.Add(1)
			go func() { defer a.statusLoops.Done(); a.statusLoop() }()
		}
		started := a.m.now()
		err = a.responder.Serve(consumer)
		if a.ctx.Err() != nil {
			return
		}
		if a.m.now().Sub(started) > a.m.policy.MaxBackoff {
			backoff = a.backoff()
		}
		a.m.log.Warn("command reader ended; rebinding", "mcp", a.ns+"/"+a.name, "error", errString(err))
		if sleepCtx(a.ctx, backoff.Step()) != nil {
			return
		}
	}
}

// bind retries until the operator-created consumer is bound or the assignment ends. A consumer the broker does not
// let this session see looks like a missing consumer or a timeout; the session permissions are computed at CONNECT,
// so after the first failure the SDK forces a reconnect (rate-limited across assignments) and keeps retrying.
func (a *assignment) bind() (*core.Consumer, error) {
	backoff := a.backoff()
	for failures := 0; ; failures++ {
		consumer, err := a.m.client.BindConsumer(a.ctx, a.scope, a.durable)
		if err == nil {
			return consumer, nil
		}
		if a.ctx.Err() != nil {
			return nil, a.ctx.Err()
		}
		var coreErr *core.Error
		reason := ""
		if errors.As(err, &coreErr) {
			reason = coreErr.Reason
		}
		a.m.log.Warn("cannot bind the assignment consumer; retrying", "mcp", a.ns+"/"+a.name, "consumer", a.durable,
			"reason", reason, "attempt", failures+1)
		if reason != reasonConsumerMismatch {
			a.m.reconnect.request("bind of " + a.durable + " failed: " + reason)
		}
		if err := sleepCtx(a.ctx, backoff.Step()); err != nil {
			return nil, err
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
