package mcpsdk

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"github.com/zefir01/ai-platform/services/egregon/core"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/bootstrap"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	informerResync = 10 * time.Minute
	// controllerLifetimeCheckInterval bounds how long the end of the McpController lifetime can go unseen when its watch
	// cannot deliver (refused, throttled, stalled).
	controllerLifetimeCheckInterval = 5 * time.Minute
	operationKeysAge                = time.Minute
	operationKeysFetch              = 10 * time.Second
)

// Run serves the Mcp objects bound to this controller until ctx is cancelled or the controller lifetime ends.
//
// It returns nil after a cancellation that was shut down cleanly, ErrInvalidConfiguration (wrapped) for a
// configuration that can never work, ErrControllerLifetimeChanged when the McpController of this process was
// deleted or recreated, and ErrShutdownIncomplete when a handler outlived Policy.ShutdownTimeout. Temporary
// unavailability of kcp or NATS is retried inside Run.
func Run(ctx context.Context, opts Options) error {
	if opts.Implementation == nil {
		return fmt.Errorf("%w: Options.Implementation is required", ErrInvalidConfiguration)
	}
	policy, err := opts.Policy.withDefaults()
	if err != nil {
		return err
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	doc, err := loadBootstrap(opts.BootstrapFile)
	if err != nil {
		return err
	}
	clients, err := kubeClients(doc, opts.Kube)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	guard := newControllerGuard(clients.Dynamic, doc.Controller.Namespace, doc.Controller.Name, doc.Controller.UID, now)
	guard.onChanged = func(err error) {
		log.Error("the McpController lifetime of this process ended; stopping", "error", err.Error())
		cancel(err)
	}
	controller := guard.controllerInformer(clients.Dynamic)
	if _, err := controller.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(any) { guard.checkStore() }, UpdateFunc: func(any, any) { guard.checkStore() }, DeleteFunc: func(any) { guard.checkStore() },
	}); err != nil {
		return fmt.Errorf("watch McpController: %w", err)
	}
	if err := controller.SetWatchErrorHandler(func(_ *cache.Reflector, err error) {
		log.Warn("cannot watch the McpController; retrying", "error", err.Error())
	}); err != nil {
		return fmt.Errorf("watch McpController: %w", err)
	}
	go guard.verifyPeriodically(ctx, log)
	go controller.Run(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), controller.HasSynced) {
		return runResult(ctx, ctx.Err())
	}
	if err := guard.checkStore(); err != nil {
		return runResult(ctx, err)
	}
	dial := opts.DialBroker
	if dial == nil {
		dial = DialBroker
	}
	broker, err := dialWithBackoff(ctx, dial, doc, policy, log)
	if err != nil {
		return runResult(ctx, err)
	}
	defer broker.Close()
	client, err := newCoreClient(doc, broker.JetStream(), policy, now)
	if err != nil {
		return err
	}

	informer := dynamicinformer.NewFilteredDynamicInformer(clients.Dynamic, mcpGVR, metav1.NamespaceAll, informerResync, cache.Indexers{}, nil).Informer()
	reconcileNeeded := make(chan struct{}, 1)
	poke := func() {
		select {
		case reconcileNeeded <- struct{}{}:
		default:
		}
	}
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(any) { poke() }, UpdateFunc: func(any, any) { poke() }, DeleteFunc: func(any) { poke() },
	}); err != nil {
		return fmt.Errorf("watch Mcps: %w", err)
	}
	go informer.Run(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		return runResult(ctx, ctx.Err())
	}

	if err := ensureLeaseOwnedByController(ctx, clients.Typed, doc); err != nil {
		return runResult(ctx, err)
	}
	elector, electionStopped, err := startLeaseElection(ctx, clients.Typed, doc, log)
	if err != nil {
		return fmt.Errorf("%w: lease election: %v", ErrInvalidConfiguration, err)
	}
	defer func() {
		cancel(nil)
		awaitLeaseRelease(electionStopped, log)
	}()
	host, _ := os.Hostname()
	events := newEventSink(ctx, clients.Typed, host)
	defer events.shutdown()

	pool, err := responder.NewPool(policy.MaxConcurrentInvokes, now)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfiguration, err)
	}
	m := &manager{
		doc: doc, impl: opts.Implementation, refuseRedelivered: opts.RefuseRedelivered, policy: policy, log: log, now: now,
		kube: clients.Typed, dynamic: clients.Dynamic, mcps: informer.GetStore(), guard: guard,
		client: client, broker: broker, events: events, leader: elector,
		pool:        pool,
		reconnect:   &reconnectGate{interval: policy.MinReconnectInterval, now: now, broker: broker, log: log},
		assignments: map[string]*assignment{},
	}

	log.Info("serving", "controller", doc.Controller.Namespace+"/"+doc.Controller.Name, "workspace", doc.Workspace.Path)
	for {
		m.reconcile(ctx)
		select {
		case <-ctx.Done():
			clean := m.stopAll(policy.shutdownWait())
			if cause := context.Cause(ctx); errors.Is(cause, ErrControllerLifetimeChanged) {
				return cause
			}
			if !clean {
				return ErrShutdownIncomplete
			}
			return nil
		case <-reconcileNeeded:
		}
	}
}

func runResult(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); errors.Is(cause, ErrControllerLifetimeChanged) {
		return cause
	}
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func loadBootstrap(path string) (*bootstrap.Document, error) {
	if path == "" {
		path = os.Getenv(bootstrap.EnvironmentVariable)
	}
	if path == "" {
		return nil, fmt.Errorf("%w: Options.BootstrapFile is empty and %s is not set", ErrInvalidConfiguration, bootstrap.EnvironmentVariable)
	}
	doc, err := bootstrap.Load(path)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfiguration, err)
	}
	return doc, nil
}

// kubeClients returns the supplied clients, or builds them from the bootstrap kcp section: the rotating token is read
// from its file by client-go, which re-reads it periodically.
func kubeClients(doc *bootstrap.Document, supplied *KubeClients) (*KubeClients, error) {
	if supplied != nil {
		if supplied.Typed == nil || supplied.Dynamic == nil {
			return nil, fmt.Errorf("%w: Options.Kube needs both Typed and Dynamic", ErrInvalidConfiguration)
		}
		return supplied, nil
	}
	cfg := &rest.Config{
		Host:            doc.KCP.Server,
		TLSClientConfig: rest.TLSClientConfig{CAFile: doc.KCP.CAFile},
		BearerTokenFile: doc.KCP.TokenFile,
		UserAgent:       "egregon-mcp-controller",
	}
	typed, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: kcp client: %v", ErrInvalidConfiguration, err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: kcp client: %v", ErrInvalidConfiguration, err)
	}
	return &KubeClients{Typed: typed, Dynamic: dyn}, nil
}

// singleWorkspace is Core's WorkspaceResolver for the one Workspace of this process.
type singleWorkspace struct{ path, logicalCluster, tenantSlug string }

// CachedLogicalCluster is core.WorkspaceClusterCache: the logical cluster of the Workspace of the bootstrap document.
func (w singleWorkspace) CachedLogicalCluster(workspace string) (string, bool) {
	return w.logicalCluster, workspace == w.path && w.logicalCluster != ""
}

func (w singleWorkspace) TenantSlug(_ context.Context, workspace string) (string, error) {
	if workspace != w.path {
		return "", core.ErrUnknownWorkspace
	}
	return w.tenantSlug, nil
}

// newCoreClient configures Core as a responder-only client: it verifies operation JWTs, and it obtains reply tokens
// from the AuthServer of the bootstrap document with the kcp workload token. It reads no replies, so it has no
// ReplyToken trust.
func newCoreClient(doc *bootstrap.Document, js core.JetStream, policy Policy, now func() time.Time) (*core.Client, error) {
	operationCAs, err := certPool("operationTrust.caFile", doc.OperationTrust.CAFile)
	if err != nil {
		return nil, err
	}
	authServerCAs, err := certPool("authServer.caFile", doc.AuthServer.CAFile)
	if err != nil {
		return nil, err
	}
	tokens, err := core.NewFileTokenSource(doc.KCP.TokenFile)
	if err != nil {
		return nil, fmt.Errorf("%w: kcp.tokenFile: %v", ErrInvalidConfiguration, err)
	}
	client, err := core.NewClient(core.Config{
		Instance:      doc.Instance,
		Stream:        doc.NATS.Stream,
		StreamMaxAge:  time.Duration(doc.NATS.StreamMaxAge),
		JetStream:     js,
		AuthServer:    core.AuthServerConfig{BaseURL: doc.AuthServer.URL, RootCAs: authServerCAs, Timeout: policy.ReplyTimeout},
		WorkloadToken: tokens,
		Operation: core.OperationTrust{
			Issuer: doc.OperationTrust.Issuer, Audience: doc.OperationTrust.Audience, Algorithm: "ES256",
			Keys: core.KeySetProfile{URL: doc.OperationTrust.JWKSURL, RootCAs: operationCAs, MaxCacheAge: operationKeysAge, FetchTimeout: operationKeysFetch},
		},
		Workspaces: singleWorkspace{path: doc.Workspace.Path, logicalCluster: doc.Workspace.LogicalCluster, tenantSlug: doc.Workspace.TenantSlug},
		Now:        now,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfiguration, err)
	}
	return client, nil
}

func certPool(field, file string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalidConfiguration, field, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%w: %s holds no PEM certificate", ErrInvalidConfiguration, field)
	}
	return pool, nil
}

func dialWithBackoff(ctx context.Context, dial BrokerDialer, doc *bootstrap.Document, policy Policy, log *slog.Logger) (Broker, error) {
	backoff := wait.Backoff{Duration: time.Second, Factor: 2, Jitter: 0.2, Steps: 1 << 30, Cap: policy.MaxBackoff}
	for {
		broker, err := dial(ctx, doc, log)
		if err == nil {
			return broker, nil
		}
		if errors.Is(err, ErrInvalidConfiguration) {
			return nil, err
		}
		log.Warn("NATS is not available; retrying", "error", err.Error())
		if sleepCtx(ctx, backoff.Step()) != nil {
			return nil, ctx.Err()
		}
	}
}
