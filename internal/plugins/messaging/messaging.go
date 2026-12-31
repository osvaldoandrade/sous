// Package messaging declares the queues of Sous: the Provider that its
// asynchronous work goes through and the messages that travel on it.
package messaging

import (
	"context"
	"encoding/json"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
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
	// Trace is the W3C trace context (traceparent, tracestate) of what
	// queued the message, on the queues of the platform when it traces, so
	// that its consumer continues the trace. On the topics of a tenant it is
	// the traceparent alone, only where server.tracing.tenant_topics is set,
	// and the consumer links to it instead: any producer of the topic can
	// write it.
	Trace map[string]string `json:"trace,omitempty"`
}

// Delivery is a message handed to a consumer.
type Delivery struct {
	Envelope
	// Number counts how often the queue handed this message out, 1 being the
	// first time. A delivery that came back by Outcome.Defer is not counted:
	// the next one has its number.
	Number int
	// Deferrals counts how often the message came back to the queue without
	// being worked on: by Outcome.Defer, or because a delivery did not reach
	// its consumer.
	Deferrals int
	// Requeued asks the queue whether the message had been answered as failed
	// and was put on the queue again since, as an operator does who requeues
	// a dead letter: the only way such a message comes again. It is true
	// until a delivery after the requeue ends in another way than by
	// Outcome.Defer. It is nil when the queue cannot tell, and no delivery
	// then counts as one of a requeued message.
	Requeued func(ctx context.Context) (bool, error)
}

// Outcome is what a consumer decided about a delivery.
type Outcome struct {
	// Result answers the message. Whoever put it on the queue reads it there,
	// as a JSON object: a result that encodes to anything else is carried
	// under "value".
	Result any
	// Failed says that the work failed for good. Result still travels, and
	// Reason says in a few words why ("failed" when it is empty).
	Failed bool
	Reason string
	// RetryAfter, when positive, asks the queue to deliver the message again
	// after that long, instead of answering it. The delivery counts among
	// those the queue allows the message.
	RetryAfter time.Duration
	// Defer, when positive, gives the message back to the queue for that
	// long because nothing was done for it, for want of room. The queue
	// delivers it again and does not count this delivery, until the message
	// has come back as often as the queue lets it. It comes before
	// RetryAfter.
	Defer time.Duration
}

// Handler handles one delivery. An error means that the message could not
// be handled now, for a reason that is not the message's own, such as
// storage that does not answer: it returns to the queue and comes back
// later, after waits that grow.
type Handler func(ctx context.Context, d Delivery) (Outcome, error)

// InvocationHandler is the Handler of the invocations queue.
type InvocationHandler func(ctx context.Context, d Delivery, req domain.InvocationRequest) (Outcome, error)

// Schedule is a rule by which the queue itself produces messages: one on the
// installation's schedules topic at every slot of Rule.
type Schedule struct {
	// Name identifies the schedule in the installation: lower-case letters,
	// digits and hyphens, at most 63.
	Name string
	// Rule is a five-field cron expression or a descriptor such as
	// "@hourly" or "@every 30s", evaluated in Timezone (UTC when empty).
	Rule     string
	Timezone string
	// Paused keeps the schedule without producing messages.
	Paused bool
	// Tenant and Body are the message of every slot. A list of schedules
	// does not carry them.
	Tenant string
	Body   any
	// Outdated, in a list of schedules, says that the queue holds the
	// schedule otherwise than PutSchedule would store it now, in something a
	// list does not carry, such as how often a message of it may be
	// delivered. Putting the schedule again brings it up to date.
	Outdated bool
}

// Provider is the asynchronous side of Sous: the work that nobody waits for.
// It distinguishes two kinds of queue, and no call can cross from one to the
// other:
//
//   - tenant queues belong to a tenant and are reached with that tenant's own
//     credential (Publish, ConsumeTopic);
//   - platform queues carry Sous's internal work and are reached only with
//     the installation's credential (the remaining methods).
//
// Delivery is at least once. A Consume method runs up to workers handlers at
// a time, blocks until its context ends and waits out what passes by itself:
// a queue that does not answer, a credential that is not there yet. Once its
// context has ended it takes no more messages and returns when the handlers
// that run have returned. The lease of a message is kept while its handler
// runs, however long that takes.
type Provider interface {
	Close() error

	// Ping reports whether the queue is reachable and accepts the
	// installation's credential. Whether the queue lets the consumers work
	// with it is theirs to find out: they say so in the log when it does not.
	Ping(ctx context.Context) error

	Publish(ctx context.Context, topic, tenant, typ string, body any) error
	ConsumeTopic(ctx context.Context, tenant, topic string, workers int, handler Handler) error

	// PublishPlatform and ConsumePlatform use the installation's queues. The
	// tenant of a platform message is the one the message is about.
	PublishPlatform(ctx context.Context, topic, tenant, typ string, body any) error
	ConsumePlatform(ctx context.Context, topic string, workers int, handler Handler) error

	// PublishInvocation queues an invocation that nobody waits for. Its
	// request ID names it on the queue, so publishing it twice queues it once.
	PublishInvocation(ctx context.Context, req domain.InvocationRequest) error
	ConsumeInvocations(ctx context.Context, workers int, handler InvocationHandler) error
	// PublishDLQInvoke puts what is known about work that failed for good on
	// a dead-letter topic of the installation: topic, or the configured one
	// when it is empty. id names the message, so repeating it adds nothing.
	PublishDLQInvoke(ctx context.Context, tenant, topic, id string, body any) error

	// PutSchedule creates the schedule or changes it to what is given. A
	// rule the queue does not accept fails with CS_VALIDATION_FAILED.
	// Putting a schedule as it already is changes nothing, in particular not
	// its next slot. The first slot of a new schedule is the next one of
	// its rule, and slots missed while the queue was down are not made up
	// for one by one.
	PutSchedule(ctx context.Context, s Schedule) error
	// DeleteSchedule removes a schedule. One that does not exist is no error.
	DeleteSchedule(ctx context.Context, name string) error
	ListSchedules(ctx context.Context) ([]Schedule, error)
	// ConsumeSchedules handles the messages that schedules produce.
	ConsumeSchedules(ctx context.Context, workers int, handler Handler) error
}
