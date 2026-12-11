package mcpsdk

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/bootstrap"
)

// Broker is the NATS session of the controller.
type Broker interface {
	// JetStream is the JetStream API of the session, used by Core.
	JetStream() core.JetStream
	// ForceReconnect drops the connection and connects again, presenting the current credential, so that the
	// broker computes the permissions of the session anew.
	ForceReconnect() error
	// Close closes the session.
	Close()
}

// BrokerDialer opens the NATS session described by the bootstrap document.
type BrokerDialer func(ctx context.Context, doc *bootstrap.Document, log *slog.Logger) (Broker, error)

// DialBroker connects to nats.url of the bootstrap document with the inbox prefix reserved for this controller
// lifetime, authenticating with the current kcp ServiceAccount token as the CONNECT auth token. The token file is
// read again on every connect and reconnect, so rotation needs no restart. The broker's Auth Callout grants the
// session permissions only for the assignments that exist when it connects and ends the session when the admission
// expires; the client reconnects without limit. A connect error other than an invalid URL is treated as temporary and
// returned for the caller to retry.
func DialBroker(ctx context.Context, doc *bootstrap.Document, log *slog.Logger) (Broker, error) {
	u, err := url.Parse(doc.NATS.URL)
	if err != nil || !slices.Contains([]string{"nats", "tls", "ws", "wss"}, u.Scheme) || u.Host == "" {
		return nil, fmt.Errorf("%w: nats.url %q is not a nats://, tls://, ws:// or wss:// URL", ErrInvalidConfiguration, doc.NATS.URL)
	}
	tokenFile := doc.KCP.TokenFile
	conn, err := nats.Connect(doc.NATS.URL,
		nats.Name("egregon-mcp-controller/"+doc.Controller.UID),
		nats.CustomInboxPrefix(doc.NATS.InboxPrefix),
		nats.TokenHandler(func() string {
			token, err := os.ReadFile(tokenFile)
			if err != nil {
				log.Warn("cannot read the kcp token for NATS authentication", "error", err.Error())
				return ""
			}
			return strings.TrimSpace(string(token))
		}),
		nats.MaxReconnects(-1),
		nats.IgnoreAuthErrorAbort(),
		nats.ReconnectWait(time.Second),
		nats.ReconnectJitter(250*time.Millisecond, 2*time.Second),
		nats.Timeout(10*time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				log.Warn("NATS disconnected", "error", err.Error())
			}
		}),
		nats.ReconnectHandler(func(*nats.Conn) { log.Info("NATS reconnected") }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			log.Warn("NATS error", "error", err.Error(), "permission_violation", errors.Is(err, nats.ErrPermissionViolation))
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("open JetStream: %w", err)
	}
	return &natsBroker{conn: conn, js: js}, nil
}

type natsBroker struct {
	conn *nats.Conn
	js   jetstream.JetStream
}

func (b *natsBroker) JetStream() core.JetStream { return b.js }
func (b *natsBroker) ForceReconnect() error     { return b.conn.ForceReconnect() }
func (b *natsBroker) Close()                    { b.conn.Close() }
