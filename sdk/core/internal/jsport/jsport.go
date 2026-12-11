package jsport

import (
	"context"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type JetStream interface {
	// Conn is the connection the publishes go through: its status says whether a publish would be kept in the
	// reconnect buffer, and its server limit is the maximum message size.
	Conn() *nats.Conn
	Publish(ctx context.Context, subject string, payload []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
	CreateConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error)
	UpdateConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error)
	Consumer(ctx context.Context, stream string, consumer string) (jetstream.Consumer, error)
	DeleteConsumer(ctx context.Context, stream string, consumer string) error
}

var _ JetStream = jetstream.JetStream(nil)

type StreamReader interface {
	Stream(ctx context.Context, name string) (jetstream.Stream, error)
}

var _ StreamReader = jetstream.JetStream(nil)
