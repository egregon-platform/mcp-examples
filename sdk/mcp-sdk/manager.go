package mcpsdk

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/zefir01/ai-platform/services/egregon/core"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/bootstrap"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"
)

type manager struct {
	doc       *bootstrap.Document
	impl      Implementation
	policy    Policy
	log       *slog.Logger
	now       func() time.Time
	kube      kubernetes.Interface
	dynamic   dynamic.Interface
	mcps      cache.Store
	guard     *controllerGuard
	client    *core.Client
	broker    Broker
	events    *eventSink
	leader    interface{ IsLeader() bool }
	pool      *responder.Pool
	reconnect *reconnectGate

	refuseRedelivered bool

	mu          sync.Mutex
	assignments map[string]*assignment
	wg          sync.WaitGroup
}

// CurrentRecipient is Core's RecipientLookup: it answers from the served set, so a command for an Mcp that is not served
// by this controller lifetime, or addressed with another UID, is rejected before it reaches the Implementation.
func (m *manager) CurrentRecipient(ctx context.Context, key core.RecipientKey) (core.RecipientLifetime, error) {
	if key.Kind != core.KindMcp {
		return core.RecipientLifetime{}, core.ErrUnknownRecipient
	}
	obj, err := m.servedMcp(ctx, key.Namespace, key.Name)
	if err != nil {
		return core.RecipientLifetime{}, err
	}
	return core.RecipientLifetime{UID: obj.uid, RequireUID: true}, nil
}

// servedMcp returns the observed Mcp when this controller lifetime serves it; core.ErrUnknownRecipient when it does not;
// and another error when the live McpController could not be verified.
func (m *manager) servedMcp(ctx context.Context, namespace, name string) (mcpObject, error) {
	obj, ok := m.lookupMcp(namespace, name)
	if !ok || !m.serves(obj) {
		return mcpObject{}, core.ErrUnknownRecipient
	}
	if err := m.verifyController(ctx); err != nil {
		return mcpObject{}, err
	}
	return obj, nil
}

// servedMcpLive is servedMcp with the Mcp read from the API server instead of the informer cache, so a watch that
// stalled cannot make a changed binding look current. core.ErrUnknownRecipient means the live Mcp does not exist or is
// not served; another error means the live read or the McpController check failed and nothing is established.
func (m *manager) servedMcpLive(ctx context.Context, namespace, name string) (mcpObject, error) {
	u, err := m.dynamic.Resource(mcpGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	err = answered("get", mcpGVR, name, err)
	switch {
	case apierrors.IsNotFound(err):
		return mcpObject{}, core.ErrUnknownRecipient
	case err != nil:
		return mcpObject{}, fmt.Errorf("read Mcp %s/%s: %w", namespace, name, err)
	}
	obj := parseMcp(u)
	if !m.serves(obj) {
		return mcpObject{}, core.ErrUnknownRecipient
	}
	if err := m.verifyController(ctx); err != nil {
		return mcpObject{}, err
	}
	return obj, nil
}

// verifyController checks the live McpController lifetime (read at most Policy.ControllerCheckMaxAge ago).
// core.ErrUnknownRecipient means the lifetime ended.
func (m *manager) verifyController(ctx context.Context) error {
	err := m.guard.verify(ctx, m.policy.ControllerCheckMaxAge)
	if errors.Is(err, ErrControllerLifetimeChanged) {
		return core.ErrUnknownRecipient
	}
	return err
}

func (m *manager) lookupMcp(namespace, name string) (mcpObject, bool) {
	item, exists, err := m.mcps.GetByKey(namespace + "/" + name)
	if err != nil || !exists {
		return mcpObject{}, false
	}
	u, ok := item.(*unstructured.Unstructured)
	if !ok {
		return mcpObject{}, false
	}
	return parseMcp(u), true
}

// serves is the binding rule: the Mcp names this controller and is operational (not being deleted, or still held by a
// producer that needs it). The McpController lifetime is verified separately, by the guard.
func (m *manager) serves(obj mcpObject) bool {
	return obj.operational &&
		obj.controllerNamespace == m.doc.Controller.Namespace &&
		obj.controllerName == m.doc.Controller.Name
}

func (m *manager) reconcile(ctx context.Context) {
	desired := map[string]mcpObject{}
	for _, item := range m.mcps.List() {
		if u, ok := item.(*unstructured.Unstructured); ok {
			if obj := parseMcp(u); m.serves(obj) {
				desired[obj.uid] = obj
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for uid, a := range m.assignments {
		if _, ok := desired[uid]; !ok {
			m.log.Info("assignment ends: the Mcp is no longer served by this controller", "mcp", a.ns+"/"+a.name, "mcp_uid", uid)
			a.cancel()
			delete(m.assignments, uid)
		}
	}
	for uid, obj := range desired {
		if a, running := m.assignments[uid]; running {
			if !a.hasEnded() {
				a.poke()
				continue
			}
			m.log.Info("assignment had ended; replacing it", "mcp", a.ns+"/"+a.name, "mcp_uid", uid)
			delete(m.assignments, uid)
		}
		if ctx.Err() != nil {
			return
		}
		a, err := m.newAssignment(ctx, obj)
		if err != nil {
			m.log.Error("the assignment cannot start", "mcp", obj.namespace+"/"+obj.name, "mcp_uid", uid, "error", err.Error())
			continue
		}
		m.assignments[uid] = a
		m.log.Info("assignment starts", "mcp", a.ns+"/"+a.name, "mcp_uid", uid, "consumer", a.durable)
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			a.run()
		}()
	}
}

func (m *manager) stopAll(timeout time.Duration) bool {
	m.mu.Lock()
	for uid, a := range m.assignments {
		a.cancel()
		delete(m.assignments, uid)
	}
	m.mu.Unlock()
	done := make(chan struct{})
	go func() { m.wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

type reconnectGate struct {
	mu       sync.Mutex
	last     time.Time
	interval time.Duration
	now      func() time.Time
	broker   Broker
	log      *slog.Logger
}

func (g *reconnectGate) request(reason string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.last.IsZero() && g.now().Sub(g.last) < g.interval {
		return
	}
	g.last = g.now()
	g.log.Info("forcing a NATS reconnect so the broker recomputes the session permissions", "reason", reason)
	if err := g.broker.ForceReconnect(); err != nil {
		g.log.Warn("NATS reconnect request failed", "error", err.Error())
	}
}
