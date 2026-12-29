// Package codeq is the messaging driver for codeQ, the task queue Sous uses
// for everything asynchronous.
package codeq

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

const (
	// pingCommand is claimed by Ping and never published.
	pingCommand = "cs.ping"
	// foreignTaskType is the envelope type of a task that another codeQ
	// producer, not Sous, put on a tenant's queue.
	foreignTaskType = "codeq.task"

	defaultLease = 60 * time.Second
	// A task whose handling failed waits 1 s, 4 s, 16 s and so on, up to
	// five minutes. Twenty deliveries leave room for the attempts of a retry
	// policy, at most ten, and for an outage of Sous's storage of half an
	// hour or more, before codeQ dead-letters the task. A task that waits for
	// room in the invoker uses none of them: it goes back uncounted.
	maxNackDelay       = 5 * time.Minute
	platformDeliveries = 20
	// The waits between attempts after a transport failure.
	minBackoff = 200 * time.Millisecond
	maxBackoff = 10 * time.Second
	// callAttempts is how often a call that is safe to repeat is tried
	// before its failure reaches the caller.
	callAttempts = 3
)

// Provider implements messaging.Provider on codeQ.
//
// Invocations use the request ID as the codeQ task ID, which makes
// publishing one idempotent.
type Provider struct {
	client *client
	logger *observability.Logger
	// trace carries the trace context onto the messages of the platform's
	// queues, and continues it in their consumers. Nil carries none.
	trace Tracer
	// tenantTrace does the same for the messages of the tenants' queues, by
	// a link. Nil, the default, carries none and reads none.
	tenantTrace TenantTracer

	invokeTopic    string
	dlqInvokeTopic string
	scheduleTopic  string
	lease          time.Duration
	// claimWait is how long a claim waits for a task (defaultClaimWait).
	claimWait time.Duration

	mu sync.Mutex
	// failures holds the last failure logged per consumed queue, so that the
	// consumers of one queue report an outage once and not each on its own.
	failures map[string]string
}

var _ messaging.Provider = (*Provider)(nil)

// Tracer carries the W3C trace context of what queues a message onto the
// message, and continues it where the message is consumed.
type Tracer interface {
	Carry(ctx context.Context) map[string]string
	Continue(ctx context.Context, headers map[string]string) context.Context
}

// Option changes how the provider works.
type Option func(*Provider)

// WithTracer has the messages of the installation's queues carry the trace
// context of what queued them, and their consumers continue it. The
// messages of a tenant's queues, which others may read, carry none unless
// WithTenantTracer says so.
func WithTracer(t Tracer) Option { return func(p *Provider) { p.trace = t } }

// TenantTracer carries the traceparent, and nothing else, of what publishes
// a message to a tenant's topic onto the message, and has the work of its
// consumer link to it. The consumer does not continue the trace: any
// producer of the topic can write the traceparent.
type TenantTracer interface {
	CarryParent(ctx context.Context) map[string]string
	LinkTo(ctx context.Context, headers map[string]string) context.Context
}

// WithTenantTracer has the messages of the tenants' queues carry the
// traceparent of what published them, and their consumers link to it.
func WithTenantTracer(t TenantTracer) Option { return func(p *Provider) { p.tenantTrace = t } }

// NewFromConfig builds the provider. It does not contact codeQ: the services
// report themselves ready only once Ping succeeds.
func NewFromConfig(cfg config.Config, tenantSecrets secrets.Provider, opts ...Option) (messaging.Provider, error) {
	settings := cfg.Plugins.Messaging.CodeQ
	baseURL := normalizeBaseURL(settings.BaseURL)
	if baseURL == "" {
		return nil, errors.New("plugins.messaging.codeq.base_url is required")
	}
	tokenURL := strings.TrimSpace(settings.TokenURL)
	if tokenURL == "" {
		return nil, errors.New("plugins.messaging.codeq.token_url is required")
	}
	credential, err := tikti.ReadCredential("plugins.messaging.codeq", settings.Credential, settings.CredentialFile)
	if err != nil {
		return nil, err
	}
	if settings.Topics.Invoke == "" {
		return nil, errors.New("plugins.messaging.codeq.topics.invoke is required")
	}
	if tenantSecrets == nil {
		return nil, errors.New("plugins.secrets: the codeq driver reads the credentials of tenants from a secrets provider, and none is configured")
	}
	p := &Provider{
		client:         newClient(baseURL, tokenURL, credential, tenantSecrets),
		logger:         observability.NewLogger("codeq"),
		invokeTopic:    settings.Topics.Invoke,
		dlqInvokeTopic: settings.Topics.DLQInvoke,
		scheduleTopic:  cmp.Or(settings.Topics.Schedule, "cs.schedule"),
		lease:          defaultLease,
		claimWait:      defaultClaimWait,
		failures:       map[string]string{},
	}
	for _, opt := range opts {
		opt(p)
	}
	return p, nil
}

// carry returns the trace context of ctx for a message of the
// installation's queues.
func (p *Provider) carry(ctx context.Context) map[string]string {
	if p.trace == nil {
		return nil
	}
	return p.trace.Carry(ctx)
}

// continueTrace returns ctx continuing the trace a message of the
// installation's queues carries.
func (p *Provider) continueTrace(ctx context.Context, env messaging.Envelope) context.Context {
	if p.trace == nil || len(env.Trace) == 0 {
		return ctx
	}
	return p.trace.Continue(ctx, env.Trace)
}

// carryParent returns the traceparent of ctx for a message of a tenant's
// queues.
func (p *Provider) carryParent(ctx context.Context) map[string]string {
	if p.tenantTrace == nil {
		return nil
	}
	return p.tenantTrace.CarryParent(ctx)
}

// linkTrace returns ctx whose work links to the traceparent a message of a
// tenant's queues carries.
func (p *Provider) linkTrace(ctx context.Context, env messaging.Envelope) context.Context {
	if p.tenantTrace == nil || len(env.Trace) == 0 {
		return ctx
	}
	return p.tenantTrace.LinkTo(ctx, env.Trace)
}

// Close releases nothing: the provider holds no connection of its own.
func (p *Provider) Close() error { return nil }

// Ping claims from a command that is never published, which takes a token
// that codeQ accepts from a worker of the installation.
func (p *Provider) Ping(ctx context.Context) error {
	_, _, err := p.client.claim(ctx, platform, pingCommand, p.lease, 0)
	// codeQ v0.6 answers 401 to a token it does not take for a worker's, and
	// later releases 403 when the token itself is valid. What codeQ says the
	// token lacks is part of the message, which is what /readyz answers.
	var refused *statusError
	if errors.As(err, &refused) && (refused.status == http.StatusUnauthorized || refused.status == http.StatusForbidden) {
		return cserrors.Wrap(cserrors.CSCodeQUnavailable,
			"codeQ does not accept the installation's credential as a worker ("+refused.said()+"); check that it trusts this Tikti and sets allowProducerAsWorker, which codeQ has up to v0.6", err)
	}
	if err != nil {
		return cserrors.Wrap(cserrors.CSCodeQUnavailable, "codeQ is not ready", err)
	}
	return nil
}
