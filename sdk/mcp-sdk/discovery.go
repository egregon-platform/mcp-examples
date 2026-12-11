package mcpsdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utiljson "k8s.io/apimachinery/pkg/util/json"

	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/internal/abi"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/internal/catalogue"
)

const (
	kubeReadTimeout      = 10 * time.Second
	maxCatalogueContexts = 64
)

var errInvalidCatalogue = errors.New("invalid tool catalogue")

// contextKey identifies the credential context a catalogue was discovered in. Two contexts never share a catalogue:
// a different Mcp lifetime or generation, Secret or Secret version, or default versus override.
type contextKey struct {
	mcpUID          string
	generation      int64
	override        bool
	secretNamespace string
	secretName      string
	secretVersion   string
}

type catalogueEntry struct {
	tools []catalogue.Tool
	err   error
	at    time.Time
}

// catalogueCache holds the discovered catalogues of one Mcp, per credential context. The catalogue of one context is
// never answered for another, and a failure is remembered briefly so that an unavailable upstream is not asked once
// per call.
type catalogueCache struct {
	policy  Policy
	now     func() time.Time
	mu      sync.Mutex
	entries map[contextKey]catalogueEntry
	group   singleflight.Group
}

func newCatalogueCache(policy Policy, now func() time.Time) *catalogueCache {
	return &catalogueCache{policy: policy, now: now, entries: map[contextKey]catalogueEntry{}}
}

func (c *catalogueCache) fresh(key contextKey) (catalogueEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return catalogueEntry{}, false
	}
	ttl := c.policy.CatalogueTTL
	if e.err != nil {
		ttl = c.policy.CatalogueErrorTTL
	}
	return e, c.now().Sub(e.at) < ttl
}

func (c *catalogueCache) store(key contextKey, e catalogueEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= maxCatalogueContexts {
		var oldest contextKey
		var oldestAt time.Time
		for k, v := range c.entries {
			if oldestAt.IsZero() || v.at.Before(oldestAt) {
				oldest, oldestAt = k, v.at
			}
		}
		delete(c.entries, oldest)
	}
	c.entries[key] = e
}

// get returns the catalogue of the context, calling fetch when there is no fresh one. Concurrent callers of one
// context share one fetch; ctx only stops this caller from waiting.
func (c *catalogueCache) get(ctx context.Context, key contextKey, fetch func(context.Context) ([]catalogue.Tool, error)) ([]catalogue.Tool, error) {
	if e, ok := c.fresh(key); ok {
		return e.tools, e.err
	}
	flight := c.group.DoChan(fmt.Sprintf("%+v", key), func() (any, error) {
		if e, ok := c.fresh(key); ok {
			return e, nil
		}
		tools, err := fetch(ctx)
		e := catalogueEntry{tools: tools, err: err, at: c.now()}
		c.store(key, e)
		return e, nil
	})
	select {
	case res := <-flight:
		e := res.Val.(catalogueEntry)
		return e.tools, e.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (a *assignment) discover(ctx context.Context, obj mcpObject, credentials Credentials) (tools []catalogue.Tool, err error) {
	ctx, cancel := context.WithTimeout(ctx, a.m.policy.DiscoverTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			tools, err = nil, fmt.Errorf("Discover panicked: %v", r)
		}
	}()
	declarations, err := a.m.impl.Discover(ctx, DiscoverRequest{Mcp: obj.public(), Credentials: credentials})
	if err != nil {
		return nil, fmt.Errorf("Discover: %w", err)
	}
	var authored func(tool string) string
	if native, ok := a.m.impl.(NativeTools); ok {
		authored = native.Summary
	}
	tools, skipped, err := catalogue.Parse(declarations, authored)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidCatalogue, err)
	}
	for _, reason := range skipped {
		a.m.log.Warn("a discovered tool declaration is not published", "mcp", a.ns+"/"+a.name, "reason", reason.Error())
	}
	return tools, nil
}

// selectCredentials chooses the credential context of a discovery or a call and reads its Secret. There is no
// fallback: a refused override, or an unreadable Secret, ends the selection with an error and a Reason.
func (a *assignment) selectCredentials(obj mcpObject, override *abi.SecretRef) (Credentials, contextKey, Reason, error) {
	key := contextKey{mcpUID: obj.uid, generation: obj.generation}
	var namespace, name string
	switch {
	case override != nil:
		if !obj.spec.AllowSecretOverride {
			return Credentials{}, key, ReasonCredentialsRefused, errors.New("the Mcp does not allow a credentials override (allow_secret_override is not true)")
		}
		namespace, name, key.override = override.Namespace, override.Name, true
	case obj.spec.DefaultSecretName != "":
		namespace, name = obj.namespace, obj.spec.DefaultSecretName
	default:
		return Credentials{}, key, "", nil
	}
	ctx, cancel := context.WithTimeout(a.ctx, kubeReadTimeout)
	defer cancel()
	secret, err := a.m.kube.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return Credentials{}, key, ReasonCredentialsUnavailable, fmt.Errorf("cannot read the selected Secret %s/%s: %s", namespace, name, apiReason(err))
	}
	snapshot := SecretSnapshot{Namespace: namespace, Name: name, UID: string(secret.UID), ResourceVersion: secret.ResourceVersion, Data: secret.Data}
	key.secretNamespace, key.secretName, key.secretVersion = namespace, name, secret.ResourceVersion
	return Credentials{secret: &snapshot, override: override != nil}, key, "", nil
}

func apiReason(err error) string {
	if status := apierrors.APIStatus(nil); errors.As(err, &status) {
		return string(status.Status().Reason)
	}
	return "request failed"
}

// statusLoop keeps the shared Mcp.status current. Only the replica that holds the Lease discovers and writes; the
// others learn catalogues lazily, when a call needs one.
func (a *assignment) statusLoop() {
	ticker := time.NewTicker(a.m.policy.StatusRefreshInterval)
	defer ticker.Stop()
	for {
		a.syncStatus()
		select {
		case <-a.ctx.Done():
			return
		case <-a.wake:
		case <-ticker.C:
		}
	}
}

func (a *assignment) syncStatus() {
	obj, ok := a.current()
	if !ok || !a.m.leader.IsLeader() {
		return
	}
	desired, err := a.defaultStatus(obj)
	if err != nil {
		a.m.log.Error("cannot build the status of the Mcp", "mcp", a.ns+"/"+a.name, "error_type", fmt.Sprintf("%T", err))
		return
	}
	if statusMatches(obj.status, desired) {
		return
	}
	// A JSON Patch replaces the whole status exactly as encoded: unlike a JSON merge patch it does not treat a null
	// inside a tool schema as a request to delete the member. The test operation binds the write to this Mcp lifetime.
	body, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": a.uid},
		{"op": "add", "path": "/status", "value": desired},
	})
	if err != nil {
		a.m.log.Error("cannot encode the status of the Mcp", "mcp", a.ns+"/"+a.name, "error_type", fmt.Sprintf("%T", err))
		return
	}
	ctx, cancel := context.WithTimeout(a.ctx, kubeReadTimeout)
	defer cancel()
	_, err = a.m.dynamic.Resource(mcpGVR).Namespace(a.ns).Patch(ctx, a.name, types.JSONPatchType, body, metav1.PatchOptions{}, "status")
	err = answered("patch status", mcpGVR, a.name, err)
	if err != nil && !apierrors.IsNotFound(err) && a.ctx.Err() == nil {
		a.m.log.Warn("cannot write the status of the Mcp", "mcp", a.ns+"/"+a.name, "error", apiReason(err))
	}
}

// defaultStatus is the complete Mcp.status for the default/anonymous catalogue of obj. Tools are present only for a
// successful discovery: a failure leaves them out, so an unknown catalogue is never shown as `tools: []`.
func (a *assignment) defaultStatus(obj mcpObject) (map[string]any, error) {
	discovery := map[string]any{"phase": "Ready"}
	fail := func(reason string) map[string]any {
		discovery["phase"], discovery["reason"] = "Error", reason
		return a.statusDocument(obj, discovery, nil)
	}
	if obj.specError != nil {
		return fail("invalid_spec"), nil
	}
	credentials, key, _, err := a.selectCredentials(obj, nil)
	if err != nil {
		discovery["secret_name"] = obj.spec.DefaultSecretName
		return fail("secret_unavailable"), nil
	}
	if secret := credentials.secret; secret != nil {
		discovery["secret_name"], discovery["secret_resource_version"] = secret.Name, secret.ResourceVersion
	}
	tools, err := a.catalogues.get(a.ctx, key, func(ctx context.Context) ([]catalogue.Tool, error) {
		return a.discover(ctx, obj, credentials)
	})
	if err != nil {
		a.m.log.Warn("default discovery failed", "mcp", a.ns+"/"+a.name, "error_type", fmt.Sprintf("%T", errors.Unwrap(err)))
		if errors.Is(err, errInvalidCatalogue) {
			return fail("invalid_tools"), nil
		}
		return fail("discovery_failed"), nil
	}
	rendered, err := catalogue.StatusTools(tools, obj.whitelist)
	if err != nil {
		return nil, err
	}
	return a.statusDocument(obj, discovery, rendered), nil
}

func (a *assignment) statusDocument(obj mcpObject, discovery map[string]any, tools json.RawMessage) map[string]any {
	status := map[string]any{
		"observed_generation": obj.generation,
		"controller": map[string]any{
			"namespace": a.m.doc.Controller.Namespace, "name": a.m.doc.Controller.Name, "uid": a.m.doc.Controller.UID,
		},
		"discovery": discovery,
	}
	if tools != nil {
		status["tools"] = tools
	}
	return status
}

// statusMatches reports whether the observed status is exactly the desired one. Both are compared as decoded by the
// Kubernetes JSON decoder, which keeps integers exact.
func statusMatches(observed, desired map[string]any) bool {
	encoded, err := json.Marshal(desired)
	if err != nil {
		return false
	}
	var decoded map[string]any
	if err := utiljson.Unmarshal(encoded, &decoded); err != nil {
		return false
	}
	return apiequality.Semantic.DeepEqual(observed, decoded)
}
