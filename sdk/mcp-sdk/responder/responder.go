// Package responder owns the delivery lifecycle of egregon.tool_call.v1alpha1 commands for a service that answers
// them: what is done with a command that Core read from a JetStream consumer, from its admission to its
// acknowledgement. It is the one place that decides
//
//   - what each Core verdict means (core.DeliveryState: Rejected, Unavailable, RedeliveryLimit, Expired, Admitted);
//   - how an unverifiable delivery is held and verified again, and when it is terminated;
//   - the native InProgress keep-alive of every delivery that is answered;
//   - the FINAL reply: prepared once, published again as the same packet after an unknown outcome, re-authenticated
//     when its reply token has aged, and the Term when no token can be issued or no PubAck arrives;
//   - the acknowledgement, which is made only after the FINAL is stored (DoubleAck);
//   - the memory that keeps a redelivered command from running its effect twice in this process;
//   - the execution slots and the intake bound that hold a command while it waits;
//   - the invocation of the handler with its timeout, its grace and the recovery of its panic.
//
// The rules themselves are the delivery decision table of the SDK README.
// A service does not reimplement them; it supplies what differs between services:
//
//   - the bound Core consumer (consumer name, AckWait, MaxDeliver and filter are the service's);
//   - the core.RecipientLookup that Core admits recipients with;
//   - the Handler: the checks between admission and the effect (Prepare) and the effect itself (Invoke), which reads
//     everything it needs about the verified command from its Request;
//   - the optional Record hook that receives what became of every answered call;
//   - the optional Recorded hook that supplies, from the service's own record, the answer to a command it already executed;
//   - the slog.Logger, which carries the identity of what is served.
//
// Responder is for one served identity (one consumer); the Pool holds what is shared by all the Responders of a
// process. A service that serves every Workspace from one consumer has one Responder.
package responder

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/zefir01/ai-platform/services/egregon/core"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/internal/abi"
)

// Policy bounds the delivery lifecycle of one Responder. Every field is required and positive.
type Policy struct {
	// Intake bounds the commands of this Responder that are pulled and not yet concluded, waiting for a slot included;
	// it is also how far ahead its reader pulls.
	Intake int
	// InvokeTimeout is the deadline of the context of one Invoke. It is an execution limit, unrelated to the admission
	// window of the command (its signed start deadline).
	InvokeTimeout time.Duration
	// ReplyAttempts bounds the tries to get the FINAL reply of a delivery into the stream (obtaining its reply token and
	// publishing it) once the effect has happened or a publish had an unknown outcome.
	ReplyAttempts int
	// ReplyTimeout bounds one try to obtain a reply token and publish a reply, and one PROGRESS reply.
	ReplyTimeout time.Duration
	// AckTimeout bounds waiting for the broker to confirm one acknowledgement.
	AckTimeout time.Duration
	// RetryDelay is the redelivery delay requested when the reply session of a verified delivery cannot be opened.
	RetryDelay time.Duration
	// MaxBackoff caps the backoff of every wait of a held delivery.
	MaxBackoff time.Duration
	// ShutdownDrain is how long a handler whose effect already began may keep running after the Responder's context
	// ended: its Invoke keeps its context for that long, not for a moment. Nothing new is begun during the drain (no
	// delivery is read, no held delivery starts its effect). A handler that returns within it is answered and
	// acknowledged like any other; one still running when it ends is cancelled and left unacknowledged for the broker to
	// deliver again. Zero means no drain: the handlers' contexts end with the Responder's. A service sets it to the
	// longest bound of one effect that it wants finished, which is not necessarily InvokeTimeout.
	ShutdownDrain time.Duration
}

func (p Policy) validate() error {
	if p.ShutdownDrain < 0 {
		return errors.New("responder: Policy.ShutdownDrain must not be negative")
	}
	for name, ok := range map[string]bool{
		"Intake": p.Intake > 0, "InvokeTimeout": p.InvokeTimeout > 0, "ReplyAttempts": p.ReplyAttempts > 0,
		"ReplyTimeout": p.ReplyTimeout > 0, "AckTimeout": p.AckTimeout > 0, "RetryDelay": p.RetryDelay > 0, "MaxBackoff": p.MaxBackoff > 0,
	} {
		if !ok {
			return fmt.Errorf("responder: Policy.%s must be positive", name)
		}
	}
	return nil
}

// ShutdownBudget is the longest time a process that serves with this Policy needs, from the end of the Responder's
// context to the last acknowledgement of a command whose effect was running at that moment: the drain, the grace of a
// handler that ignores its cancellation, every try of the FINAL reply with its pauses, and the acknowledgement. A
// process whose own shutdown bound (a manager's graceful timeout, a pod's grace period) is shorter ends this work
// half-way. The bound of anything that runs after the Responders is the caller's to add.
func (p Policy) ShutdownBudget() time.Duration {
	budget := p.ShutdownDrain + handlerGrace + time.Duration(p.ReplyAttempts)*p.ReplyTimeout + p.AckTimeout
	for i := 1; i < p.ReplyAttempts; i++ {
		budget += replyPause(i)
	}
	return budget
}

// Backoff is the backoff of every wait of a held delivery: one second, doubling, with jitter, up to max.
func Backoff(max time.Duration) wait.Backoff {
	return wait.Backoff{Duration: time.Second, Factor: 2, Jitter: 0.2, Steps: 1 << 30, Cap: max}
}

// Pool is what all the Responders of one process share: the execution slots, which bound the handlers running at once
// in the process, and the memory of the commands this process has started, keyed by request id.
type Pool struct {
	slots   chan struct{}
	started *startedRegistry
	now     func() time.Time
}

// NewPool returns a Pool with maxConcurrent execution slots. now is the clock of every time decision of the Responders
// that share it, the admission window included.
func NewPool(maxConcurrent int, now func() time.Time) (*Pool, error) {
	if maxConcurrent <= 0 {
		return nil, errors.New("responder: the Pool needs a positive number of execution slots")
	}
	if now == nil {
		return nil, errors.New("responder: the Pool needs a clock")
	}
	return &Pool{slots: make(chan struct{}, maxConcurrent), started: newStartedRegistry(now), now: now}, nil
}

// Config is what a service supplies to answer commands through a Responder.
type Config struct {
	// Client is the Core client of the process: it opens the reply sessions, authenticates replies and publishes them.
	Client *core.Client
	// Recipients is the lifetime lookup Core admits recipients with: a command whose recipient it does not know, or
	// knows with another UID, is Rejected before it reaches the Handler.
	Recipients core.RecipientLookup
	// Handler runs the checks and the effect of an admitted command.
	Handler Handler
	// Policy bounds the lifecycle.
	Policy Policy
	// Logger receives the diagnostics of the lifecycle. It already carries the identity of what is served (for
	// example the Mcp), so every line of this Responder says whose it is.
	Logger *slog.Logger
	// Codec is the contract of a service that does not speak tool_call. Nil means tool_call, the contract of MCP
	// controllers and of the handlers that answer with Result, RPCError and LocalRefusal.
	Codec *Codec
	// Record, when set, is called once for every call that was answered or whose answer could not be stored, after its
	// acknowledgement. It is for the service's call history and must not block.
	Record func(CallRecord)
	// Recorded, when set, is the service's own record of the answer to a command it already executed: it is asked for a
	// command that is delivered again (Request.Attempt above 1, or a command this process already started), and an
	// answer it returns is published as the FINAL under the reply identity of the command (the stream deduplicates it
	// against an earlier stored FINAL) instead of running the handler again or refusing with ReasonRedelivered.
	Recorded Recorded
}

// Recorded returns the answer the service's domain record holds for the command of request, with found true. found false
// means the record has no answer and the command takes the ordinary path. The Request has no PROGRESS channel. An error
// means the record could not be read: the delivery goes back to the broker with the retry delay and nothing is answered.
// The hook must not start an effect.
type Recorded func(ctx context.Context, request Request) (out Outcome, found bool, err error)

// Responder runs the delivery lifecycle of the commands read from one Core consumer. It lives as long as the context
// it was created with; Serve may be called again with a re-bound consumer after the previous one ended.
type Responder struct {
	ctx context.Context
	// work is the context of the effects. It ends Policy.ShutdownDrain after ctx, or with it when there is no drain.
	work       context.Context
	pool       *Pool
	client     *core.Client
	recipients core.RecipientLookup
	handler    Handler
	policy     Policy
	codec      *Codec
	log        *slog.Logger
	record     func(CallRecord)
	recorded   Recorded

	// held bounds the commands of this Responder that are pulled and not yet concluded, and the Invoke calls that have
	// not returned: see hold.
	held chan struct{}
	// handlers counts every delivery worker and every Invoke goroutine, including one whose command was already
	// answered after Policy.InvokeTimeout.
	handlers sync.WaitGroup

	ackWait atomic.Int64 // nanoseconds of the consumer's AckWait
}

// New returns the Responder of one served identity. ctx is its lifetime: when it ends no new effect begins, the
// handlers' contexts end after Policy.ShutdownDrain, and deliveries that were not completed are left unacknowledged for the broker to deliver
// again.
func New(ctx context.Context, pool *Pool, cfg Config) (*Responder, error) {
	if err := cfg.Policy.validate(); err != nil {
		return nil, err
	}
	if err := cfg.Codec.validate(); err != nil {
		return nil, err
	}
	switch {
	case pool == nil:
		return nil, errors.New("responder: the Pool is required")
	case cfg.Client == nil:
		return nil, errors.New("responder: Config.Client is required")
	case cfg.Recipients == nil:
		return nil, errors.New("responder: Config.Recipients is required")
	case cfg.Handler == nil:
		return nil, errors.New("responder: Config.Handler is required")
	case cfg.Logger == nil:
		return nil, errors.New("responder: Config.Logger is required")
	}
	// work is not a child of ctx: it must outlive ctx by the drain. It is ended by the timer below, the one owner of its end.
	work, endWork := context.WithCancel(context.WithoutCancel(ctx))
	context.AfterFunc(ctx, func() {
		if cfg.Policy.ShutdownDrain == 0 {
			endWork()
			return
		}
		time.AfterFunc(cfg.Policy.ShutdownDrain, endWork)
	})
	return &Responder{
		ctx: ctx, work: work, pool: pool, client: cfg.Client, recipients: cfg.Recipients, handler: cfg.Handler,
		policy: cfg.Policy, codec: cfg.Codec, log: cfg.Logger, record: cfg.Record, recorded: cfg.Recorded,
		held: make(chan struct{}, cfg.Policy.Intake),
	}, nil
}

// Serve reads the commands of a bound consumer and handles each one, until the context of the Responder ends or the
// reader fails. A non-nil error says why reading stopped; the caller re-binds its consumer and calls Serve again.
// Handlers that are still finishing are not waited for (see Wait).
func (r *Responder) Serve(consumer *core.Consumer) error {
	reader, err := consumer.Commands(core.CommandReceiveConfig{
		Recipients:   r.recipients,
		PayloadTypes: []string{r.requestTypeURL()},
		Pull:         []jetstream.PullMessagesOpt{jetstream.PullMaxMessages(cap(r.held))},
	})
	if err != nil {
		r.log.Error("cannot open the command reader", "error", err.Error())
		return fmt.Errorf("responder: open the command reader: %w", err)
	}
	if info, err := consumer.Info(r.ctx); err == nil {
		r.ackWait.Store(int64(info.Config.AckWait))
	}
	err = r.readLoop(reader)
	reader.Stop()
	return err
}

func (r *Responder) requestTypeURL() string {
	if r.codec != nil {
		return r.codec.RequestTypeURL
	}
	return abi.RequestTypeURL
}

// Wait returns when every delivery worker and every handler of this Responder has returned.
func (r *Responder) Wait() { r.handlers.Wait() }

// readLoop reads commands until the reader or the Responder ends. A held slot is taken before reading, so a slow
// handler stops the pull of this Responder only.
func (r *Responder) readLoop(reader *core.CommandReader) error {
	for {
		select {
		case r.held <- struct{}{}:
		case <-r.ctx.Done():
			return r.ctx.Err()
		}
		delivery, err := reader.Next(r.ctx)
		if err != nil {
			<-r.held
			return err
		}
		intake := newHold(func() { <-r.held })
		r.handlers.Add(1)
		go func() {
			defer r.handlers.Done()
			defer intake.release()
			r.handle(delivery, intake)
		}()
	}
}

// hold is a claim on one slot of a bounded resource that every owner must release before the slot is free. A command
// takes one for the global execution slots and one for the intake bound of its Responder; the worker that serves the
// command and the goroutine that runs its Invoke each own a share, so a handler that outlives its worker (timeout)
// keeps the slot.
type hold struct {
	owners atomic.Int32
	free   func()
}

func newHold(free func()) *hold {
	h := &hold{free: free}
	h.owners.Store(1)
	return h
}

// share adds an owner; it must be called while the caller still owns a share.
func (h *hold) share() { h.owners.Add(1) }

func (h *hold) release() {
	if h.owners.Add(-1) == 0 {
		h.free()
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
