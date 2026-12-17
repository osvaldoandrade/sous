package messaging

import (
	"context"
	"encoding/json"

	"github.com/osvaldoandrade/sous/internal/api"
)

// EnvelopeSchema identifies messages Sous itself put on a queue.
const EnvelopeSchema = "cs.envelope.v1"

// Envelope is what a queue consumer receives. ID is the identifier of the
// delivery and Tenant is the tenant that owns the queue; the provider sets
// both, whatever the message body claims.
type Envelope struct {
	Schema string          `json:"schema"`
	ID     string          `json:"id"`
	TSMS   int64           `json:"ts_ms"`
	Tenant string          `json:"tenant"`
	Type   string          `json:"type"`
	Body   json.RawMessage `json:"body"`
}

// Provider is the asynchronous side of Sous. It distinguishes two kinds of
// queue, and no call can cross from one to the other:
//
//   - tenant queues belong to a tenant and are reached with that tenant's own
//     credential (Publish, ConsumeTopic);
//   - platform queues carry Sous's internal work and are reached only with
//     the installation's credential (the remaining methods).
//
// Delivery is at least once. A Consume method blocks until its context ends:
// it waits out transport failures, and a handler error returns that one
// message to the queue without stopping the consumer.
type Provider interface {
	Close() error

	// Ping reports whether the queue is reachable and accepts the
	// installation's credential both to publish and to consume.
	Ping(ctx context.Context) error

	Publish(ctx context.Context, topic, tenant, typ string, body any) error
	ConsumeTopic(ctx context.Context, tenant, topic string, handler func(Envelope) error) error

	// PublishPlatform and ConsumePlatform use the installation's queues. The
	// tenant of a platform message is the one the message is about.
	PublishPlatform(ctx context.Context, topic, tenant, typ string, body any) error
	ConsumePlatform(ctx context.Context, topic string, handler func(Envelope) error) error

	PublishInvocation(ctx context.Context, req api.InvocationRequest) error
	ConsumeInvocations(ctx context.Context, handler func(Envelope, api.InvocationRequest) error) error
	// PublishResult answers the invocation the result belongs to and
	// WaitForResult blocks until that answer exists. Both are keyed by the
	// request ID, so any process can wait.
	PublishResult(ctx context.Context, tenant string, result api.InvocationResult) error
	WaitForResult(ctx context.Context, requestID string) (api.InvocationResult, error)
	PublishDLQInvoke(ctx context.Context, tenant string, req api.InvocationRequest) error
}
