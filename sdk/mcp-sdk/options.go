package mcpsdk

import (
	"fmt"
	"log/slog"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"
)

// Options configure Run.
type Options struct {
	// Implementation is the tool logic. Required.
	Implementation Implementation
	// BootstrapFile is the path of the bootstrap document. Empty means the file named by the environment variable
	// EGREGON_BOOTSTRAP_FILE, which the hosting operator sets.
	BootstrapFile string
	// Logger receives the SDK's diagnostics. Nil means slog.Default(). The SDK never logs tokens, headers, call
	// arguments or results.
	Logger *slog.Logger
	// RefuseRedelivered makes the SDK answer every command delivered a second time or later (Call.Attempt above 1)
	// with ReasonRedelivered (outcome_unknown_redelivered) before the Implementation is called, for an Implementation
	// whose Invoke must never be repeated after another process may have run it. The registry of started commands
	// protects only a redelivery to the same process; this covers a redelivery to a fresh one. The answer is
	// conservative: the earlier delivery may never have reached Invoke (for example because its reply could not be
	// stored), and the caller still learns the outcome as unknown. There is no journal and no exactly-once claim.
	RefuseRedelivered bool
	// Policy tunes concurrency, timeouts and retry. The zero value selects the documented defaults.
	Policy Policy
	// Kube replaces the clients built from the bootstrap kcp section (server, CA, rotating token file). Use it to
	// run against an external kubeconfig. Both clients must address the Workspace of the bootstrap document.
	Kube *KubeClients
	// DialBroker replaces how the NATS session is opened. Nil means DialBroker.
	DialBroker BrokerDialer
	// Now is the clock of every time decision, including the start-deadline check. Nil means time.Now.
	Now func() time.Time
}

// KubeClients are the clients of the Workspace the controller serves.
type KubeClients struct {
	Typed   kubernetes.Interface
	Dynamic dynamic.Interface
}

// Policy tunes the SDK. Every zero field selects its default; a negative value is an invalid configuration.
type Policy struct {
	// MaxConcurrentInvokes bounds Invoke calls running at once in the whole controller. Default 16.
	MaxConcurrentInvokes int
	// MaxConcurrentInvokesPerMcp bounds commands of one Mcp that are held at once (waiting for a slot or running);
	// it also bounds how many commands the SDK pulls ahead for that Mcp. Default 4.
	MaxConcurrentInvokesPerMcp int
	// InvokeTimeout is the deadline of the context of one Invoke. It is an execution limit, unrelated to the
	// admission TTL (Mcp.spec.requestTTL). Default 5m.
	InvokeTimeout time.Duration
	// DiscoverTimeout is the deadline of the context of one Discover. Default 30s.
	DiscoverTimeout time.Duration
	// CatalogueTTL is how long a discovered catalogue of one credential context is used before Discover is called
	// again. A change of the Mcp generation or of the selected Secret version is noticed earlier. Default 5m.
	CatalogueTTL time.Duration
	// CatalogueErrorTTL is how long a failed Discover is remembered before it is retried. Default 30s.
	CatalogueErrorTTL time.Duration
	// StatusRefreshInterval is the period of the status loop of each Mcp. It is also the bound on how late a change
	// of the default Secret is noticed, because Secrets are polled, not watched. Default 30s.
	StatusRefreshInterval time.Duration
	// ControllerCheckMaxAge bounds how old the last successful read of the McpController may be when an effect
	// starts. Default 5s.
	ControllerCheckMaxAge time.Duration
	// ReplyAttempts bounds the tries to get the FINAL reply of a delivery into the stream (obtaining its reply token
	// and publishing it) once the effect has happened or a publish had an unknown outcome. Every try after the first
	// publishes the same reply; the effect is never run again. When the tries are spent the delivery is terminated
	// (Term), never acknowledged as done. Default 3.
	ReplyAttempts int
	// ReplyTimeout bounds one try to obtain a reply token and publish a reply, and the request to AuthServer. Default 10s.
	ReplyTimeout time.Duration
	// AckTimeout bounds waiting for the broker to confirm one acknowledgement. Default 10s.
	AckTimeout time.Duration
	// RetryDelay is the redelivery delay requested for commands that can be retried (a verification source was
	// unavailable, or a reply to a command that had no effect could not be published). Default 5s.
	RetryDelay time.Duration
	// MinReconnectInterval is the shortest time between two forced NATS reconnects. Reconnects are forced when an
	// assignment cannot bind its consumer, so that the broker recomputes permissions. Default 15s.
	MinReconnectInterval time.Duration
	// MaxBackoff caps the retry backoff of connecting and binding. Default 30s.
	MaxBackoff time.Duration
	// ShutdownTimeout bounds how long Run waits for handlers after cancellation. Default 15s.
	ShutdownTimeout time.Duration
	// ShutdownDrain is how long a handler whose effect already began keeps its context after cancellation, so that it can
	// finish and be answered. Nothing new begins during it. Run waits ShutdownDrain plus ShutdownTimeout. Default 0: the
	// handlers' contexts end with the cancellation.
	ShutdownDrain time.Duration
}

// delivery is the part of the policy that bounds the delivery lifecycle of one Mcp; Policy has its defaults applied.
func (p Policy) delivery() responder.Policy {
	return responder.Policy{
		Intake: p.MaxConcurrentInvokesPerMcp, InvokeTimeout: p.InvokeTimeout, ReplyAttempts: p.ReplyAttempts,
		ReplyTimeout: p.ReplyTimeout, AckTimeout: p.AckTimeout, RetryDelay: p.RetryDelay, MaxBackoff: p.MaxBackoff,
		ShutdownDrain: p.ShutdownDrain,
	}
}

func (p Policy) withDefaults() (Policy, error) {
	for name, v := range map[string]time.Duration{
		"InvokeTimeout": p.InvokeTimeout, "DiscoverTimeout": p.DiscoverTimeout, "CatalogueTTL": p.CatalogueTTL,
		"CatalogueErrorTTL": p.CatalogueErrorTTL, "StatusRefreshInterval": p.StatusRefreshInterval,
		"ControllerCheckMaxAge": p.ControllerCheckMaxAge, "ReplyTimeout": p.ReplyTimeout, "AckTimeout": p.AckTimeout, "RetryDelay": p.RetryDelay,
		"MinReconnectInterval": p.MinReconnectInterval, "MaxBackoff": p.MaxBackoff, "ShutdownTimeout": p.ShutdownTimeout, "ShutdownDrain": p.ShutdownDrain,
	} {
		if v < 0 {
			return p, fmt.Errorf("%w: Policy.%s is negative", ErrInvalidConfiguration, name)
		}
	}
	if p.MaxConcurrentInvokes < 0 || p.MaxConcurrentInvokesPerMcp < 0 || p.ReplyAttempts < 0 {
		return p, fmt.Errorf("%w: Policy has a negative count", ErrInvalidConfiguration)
	}
	setInt := func(v *int, d int) {
		if *v == 0 {
			*v = d
		}
	}
	setDur := func(v *time.Duration, d time.Duration) {
		if *v == 0 {
			*v = d
		}
	}
	setInt(&p.MaxConcurrentInvokes, 16)
	setInt(&p.MaxConcurrentInvokesPerMcp, 4)
	setInt(&p.ReplyAttempts, 3)
	setDur(&p.InvokeTimeout, 5*time.Minute)
	setDur(&p.DiscoverTimeout, 30*time.Second)
	setDur(&p.CatalogueTTL, 5*time.Minute)
	setDur(&p.CatalogueErrorTTL, 30*time.Second)
	setDur(&p.StatusRefreshInterval, 30*time.Second)
	setDur(&p.ControllerCheckMaxAge, 5*time.Second)
	setDur(&p.ReplyTimeout, 10*time.Second)
	setDur(&p.AckTimeout, 10*time.Second)
	setDur(&p.RetryDelay, 5*time.Second)
	setDur(&p.MinReconnectInterval, 15*time.Second)
	setDur(&p.MaxBackoff, 30*time.Second)
	setDur(&p.ShutdownTimeout, 15*time.Second)
	return p, nil
}

func (p Policy) shutdownWait() time.Duration { return p.ShutdownDrain + p.ShutdownTimeout }
