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
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"

	"github.com/zefir01/ai-platform/services/egregon/core/kcpanswer"
	"github.com/zefir01/ai-platform/services/egregon/core/lifecycle"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/internal/catalogue"
)

const (
	apiGroup   = "egregon.ai"
	apiVersion = "v1alpha1"
)

var (
	mcpGVR           = schema.GroupVersionResource{Group: apiGroup, Version: apiVersion, Resource: "mcps"}
	mcpControllerGVR = schema.GroupVersionResource{Group: apiGroup, Version: apiVersion, Resource: "mcpcontrollers"}
)

// answered applies the kcpanswer rule: apierrors.IsNotFound of the result is true only when kcp's answer names that object.
// kcp answers HTTP 404 also for a resource its virtual workspace does not serve, as while it restarts; the SDK must not take that for the end of a
// lifetime or the absence of an Mcp.
func answered(op string, gvr schema.GroupVersionResource, name string, err error) error {
	return kcpanswer.ClassifyClientError(op, kcpanswer.Object{Group: gvr.Group, Resource: gvr.Resource, Name: name}, err)
}

// mcpObject is one observed Mcp: the fields the SDK acts on, already validated. A spec that violates the CRD
// contract is kept with specError instead of being dropped, so the Mcp stays addressable and every call to it is
// refused with the reason.
type mcpObject struct {
	namespace, name, uid string
	generation           int64
	// operational says that the Mcp is not being deleted, or is being deleted and still held by a producer that needs it
	// (core/lifecycle): a held Mcp stays served until its hold is released.
	operational         bool
	controllerNamespace string
	controllerName      string
	spec                McpSpec
	whitelist           catalogue.Whitelist
	specError           error
	status              map[string]any
}

func parseMcp(u *unstructured.Unstructured) mcpObject {
	m := mcpObject{
		namespace:   u.GetNamespace(),
		name:        u.GetName(),
		uid:         string(u.GetUID()),
		generation:  u.GetGeneration(),
		operational: lifecycle.OperationalMeta(u.GetDeletionTimestamp() != nil, u.GetFinalizers()),
	}
	m.controllerNamespace, _, _ = unstructured.NestedString(u.Object, "spec", "controller_ref", "namespace")
	m.controllerName, _, _ = unstructured.NestedString(u.Object, "spec", "controller_ref", "name")
	m.spec.URL, _, _ = unstructured.NestedString(u.Object, "spec", "url")
	m.spec.DefaultSecretName, _, _ = unstructured.NestedString(u.Object, "spec", "default_secret_name")
	m.spec.AllowSecretOverride, _, _ = unstructured.NestedBool(u.Object, "spec", "allow_secret_override")
	m.status, _, _ = unstructured.NestedMap(u.Object, "status")

	value, present, err := unstructured.NestedFieldNoCopy(u.Object, "spec", "tools_whitelist")
	if err == nil && present {
		names, ok := stringList(value)
		if !ok {
			err = errors.New("tools_whitelist is not a list of strings")
		} else {
			m.spec.ToolsWhitelist = names
			m.whitelist, err = catalogue.ParseWhitelist(names, true)
		}
	}
	if err != nil {
		m.specError = fmt.Errorf("spec of Mcp %s/%s: %w", m.namespace, m.name, err)
	}
	return m
}

func stringList(value any) ([]string, bool) {
	items, ok := value.([]any)
	if !ok {
		return nil, false
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		name, ok := item.(string)
		if !ok {
			return nil, false
		}
		names = append(names, name)
	}
	return names, true
}

func (m mcpObject) public() Mcp {
	return Mcp{Namespace: m.namespace, Name: m.name, UID: m.uid, Generation: m.generation, Spec: m.spec}
}

// controllerGuard knows the McpController lifetime this process was started for and answers whether it is still the
// live one, by three separate paths:
//   - verify reads the McpController from the API server. It is the only answer an effect gate may use: a gate must
//     fail closed when the read fails.
//   - the informer path (controllerInformer, checkStore) ends Run promptly on a delivered event. The store state is the
//     evidence of the end (object absent, another UID, deletion not held); it is never an answer that the lifetime is
//     still live.
//   - verifyPeriodically is the live read that bounds every case where the watch cannot deliver (refused, throttled,
//     stalled) to controllerLifetimeCheckInterval, independent of the informer and of its first sync.
type controllerGuard struct {
	resource  dynamic.ResourceInterface
	store     cache.Store
	synced    func() bool
	ns, name  string
	uid       string
	now       func() time.Time
	onChanged func(error)

	mu         sync.Mutex
	verifiedAt time.Time
}

func newControllerGuard(dyn dynamic.Interface, ns, name, uid string, now func() time.Time) *controllerGuard {
	return &controllerGuard{resource: dyn.Resource(mcpControllerGVR).Namespace(ns), ns: ns, name: name, uid: uid, now: now}
}

// controllerInformer is the informer of the one McpController of this process: namespace-scoped and selected by name,
// which is the only list and watch kcp authorizes for a role limited by resourceNames. The guard keeps its store.
func (g *controllerGuard) controllerInformer(dyn dynamic.Interface) cache.SharedIndexInformer {
	informer := dynamicinformer.NewFilteredDynamicInformer(dyn, mcpControllerGVR, g.ns, informerResync, cache.Indexers{}, func(options *metav1.ListOptions) {
		options.FieldSelector = fields.OneTermEqualSelector("metadata.name", g.name).String()
	}).Informer()
	g.store, g.synced = informer.GetStore(), informer.HasSynced
	return informer
}

func (g *controllerGuard) lifetimeEnd(obj *unstructured.Unstructured) error {
	switch {
	case obj == nil:
		return fmt.Errorf("%w: McpController %s/%s does not exist", ErrControllerLifetimeChanged, g.ns, g.name)
	case string(obj.GetUID()) != g.uid:
		return fmt.Errorf("%w: McpController %s/%s has UID %s, this process was started for %s",
			ErrControllerLifetimeChanged, g.ns, g.name, obj.GetUID(), g.uid)
	case !lifecycle.Operational(obj, g.uid):
		// A McpController whose deletion is held by a producer (a hold finalizer) is still in use, and its process goes
		// on serving; the hosting operator stops the workload when the hold is released and the cleanup begins.
		return fmt.Errorf("%w: McpController %s/%s is being deleted", ErrControllerLifetimeChanged, g.ns, g.name)
	}
	return nil
}

func (g *controllerGuard) ended(err error) {
	if g.onChanged != nil {
		g.onChanged(err)
	}
}

// verify returns nil when the McpController exists with the bootstrap UID, read no longer than maxAge ago;
// ErrControllerLifetimeChanged when it is gone or has another UID; and any other error when the answer could not be
// established (the caller must not assume either).
func (g *controllerGuard) verify(ctx context.Context, maxAge time.Duration) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.verifiedAt.IsZero() && g.now().Sub(g.verifiedAt) <= maxAge {
		return nil
	}
	obj, err := g.resource.Get(ctx, g.name, metav1.GetOptions{})
	err = answered("get", mcpControllerGVR, g.name, err)
	var ended error
	switch {
	case apierrors.IsNotFound(err):
		ended = g.lifetimeEnd(nil)
	case err != nil:
		return fmt.Errorf("read McpController %s/%s: %w", g.ns, g.name, err)
	default:
		ended = g.lifetimeEnd(obj)
	}
	if ended != nil {
		g.verifiedAt = time.Time{}
		g.ended(ended)
		return ended
	}
	g.verifiedAt = g.now()
	return nil
}

// checkStore ends the lifetime when the store of the informer shows it ended; it decides nothing before the informer's
// first sync, when an empty store means only that nothing was listed yet. It returns the end it found, or nil.
func (g *controllerGuard) checkStore() error {
	if g.synced == nil || !g.synced() {
		return nil
	}
	var obj *unstructured.Unstructured
	if item, exists, err := g.store.GetByKey(g.ns + "/" + g.name); err == nil && exists {
		obj, _ = item.(*unstructured.Unstructured)
	}
	if err := g.lifetimeEnd(obj); err != nil {
		g.ended(err)
		return err
	}
	return nil
}

func (g *controllerGuard) verifyPeriodically(ctx context.Context, log *slog.Logger) {
	ticker := time.NewTicker(controllerLifetimeCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := g.verify(ctx, 0)
			switch {
			case errors.Is(err, ErrControllerLifetimeChanged):
				return
			case err != nil && ctx.Err() == nil:
				log.Warn("cannot verify the McpController", "error", err.Error())
			}
		}
	}
}
