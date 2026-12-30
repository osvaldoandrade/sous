// Package codeq is the messaging driver for codeQ, the task queue Sous uses
// for everything asynchronous. It talks to codeQ with codeQ's own Go clients:
// pkg/producerclient creates the tasks, pkg/workerclient works on them and
// pkg/adminclient keeps the schedules.
package codeq

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/osvaldoandrade/codeq/pkg/adminclient"
	"github.com/osvaldoandrade/codeq/pkg/domain"
	"github.com/osvaldoandrade/codeq/pkg/producerclient"

	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

const (
	// foreignTaskType is the envelope type of a task that another codeQ
	// producer, not Sous, put on a tenant's queue.
	foreignTaskType = "codeq.task"

	// defaultLease is how long codeQ waits for a sign of life from a consumer
	// before it gives its task to another one. The client renews the lease
	// while the handler runs.
	defaultLease = 60 * time.Second
	// A task whose handling failed waits 1 s, 4 s, 16 s and so on, up to
	// five minutes. Twenty deliveries leave room for the attempts of a retry
	// policy, at most ten, and for an outage of Sous's storage of half an
	// hour or more, before codeQ dead-letters the task. A task that waits for
	// room in the invoker uses none of them: it goes back with a defer, which
	// codeQ does not count as a delivery.
	maxNackDelay       = 5 * time.Minute
	platformDeliveries = 20
	// callTimeout bounds a call that creates a task or changes a schedule.
	// The clients of codeQ go on trying while codeQ does not answer, for as
	// long as the context of the call lasts.
	callTimeout = 15 * time.Second
	// pingTimeout bounds Ping, which the readiness of a server asks often.
	pingTimeout = 5 * time.Second
	// drainTimeout is how long a consumer that was told to stop waits for
	// the handlers that run. It is longer than a function may take: the work
	// in hand finishes, as it does when nothing stops.
	drainTimeout = time.Hour
	// The waits between the attempts of a consumer that codeQ refuses.
	minBackoff = 200 * time.Millisecond
	maxBackoff = 10 * time.Second
)

// Provider implements messaging.Provider on codeQ.
//
// Invocations use the request ID as the codeQ task ID, which makes
// publishing one idempotent.
type Provider struct {
	baseURL string
	// workerStream and producerStream are the gRPC streams of codeQ, as
	// host:port. Without one, its clients use the HTTP API at baseURL.
	workerStream   string
	producerStream string
	// transport carries the requests to the HTTP API, for every client.
	transport http.RoundTripper
	tokens    *tokenSource
	logger    *observability.Logger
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
	drain          time.Duration

	mu sync.Mutex
	// producers holds the client that creates the tasks of each owner, and
	// admin the one that keeps the schedules of the installation.
	producers map[owner]*producerclient.Client
	admin     *adminclient.Client
	closed    bool
	// failures holds the last failure logged per consumed queue, so that an
	// outage is reported once and not with every attempt.
	failures map[string]string
}

var (
	_ messaging.Provider         = (*Provider)(nil)
	_ messaging.ConsumerReporter = (*Provider)(nil)
)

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
		baseURL:        baseURL,
		workerStream:   strings.TrimSpace(settings.WorkerStreamAddr),
		producerStream: strings.TrimSpace(settings.ProducerStreamAddr),
		transport:      tikti.NewTransport(256),
		tokens:         newTokenSource(tokenURL, credential, workerSettingsOf(cfg), tenantSecrets),
		logger:         observability.NewLogger("codeq"),
		invokeTopic:    settings.Topics.Invoke,
		dlqInvokeTopic: settings.Topics.DLQInvoke,
		scheduleTopic:  cmp.Or(settings.Topics.Schedule, "cs.schedule"),
		lease:          defaultLease,
		drain:          drainTimeout,
		producers:      map[owner]*producerclient.Client{},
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

// secure reports whether codeQ is reached over TLS, which the scheme of its
// base URL says for the HTTP API and for the streams alike.
func (p *Provider) secure() bool { return strings.HasPrefix(p.baseURL, "https://") }

// streamTLS returns the TLS settings of a connection to a stream of codeQ,
// and whether the connection is meant to be in plaintext.
func (p *Provider) streamTLS() (settings *tls.Config, insecure bool) {
	if p.secure() {
		return &tls.Config{MinVersion: tls.VersionTLS12}, false
	}
	return nil, true
}

// producer returns the client that creates the tasks of the owner. The one
// of the installation uses the producer stream, when codeQ has one: most
// tasks are its invocations. Those of the tenants share the connections of
// the HTTP API, so that a tenant costs no connection of its own.
func (p *Provider) producer(o owner) (*producerclient.Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, cserrors.New(cserrors.CSCodeQUnavailable, "the codeQ driver is closed")
	}
	if client, ok := p.producers[o]; ok {
		return client, nil
	}
	settings := producerclient.Config{
		HTTPBaseURL:   p.baseURL,
		TokenSource:   p.tokens.producer(o),
		HTTPTransport: p.transport,
		Insecure:      !p.secure(),
		Logger:        clientLog(p.logger),
	}
	if o.platform && p.producerStream != "" {
		settings.Addr = p.producerStream
		settings.TLS, settings.Insecure = p.streamTLS()
	}
	client, err := producerclient.New(settings)
	if err != nil {
		return nil, cserrors.Wrap(cserrors.CSCodeQUnavailable, "configure the codeQ producer of "+o.String(), err)
	}
	p.producers[o] = client
	return client, nil
}

// administrator returns the client that keeps the schedules of the
// installation and asks codeQ who the installation is.
func (p *Provider) administrator() (*adminclient.Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, cserrors.New(cserrors.CSCodeQUnavailable, "the codeQ driver is closed")
	}
	if p.admin != nil {
		return p.admin, nil
	}
	client, err := adminclient.New(adminclient.Config{
		HTTPBaseURL:   p.baseURL,
		TokenSource:   p.tokens.producer(platform),
		HTTPTransport: p.transport,
		Insecure:      !p.secure(),
		Logger:        clientLog(p.logger),
	})
	if err != nil {
		return nil, cserrors.Wrap(cserrors.CSCodeQUnavailable, "configure the codeQ administrator", err)
	}
	p.admin = client
	return client, nil
}

// Close ends the clients. The consumers end with their contexts.
func (p *Provider) Close() error {
	p.mu.Lock()
	producers, admin := p.producers, p.admin
	p.producers, p.admin, p.closed = map[owner]*producerclient.Client{}, nil, true
	p.mu.Unlock()
	for _, client := range producers {
		_ = client.Close()
	}
	if admin != nil {
		_ = admin.Close()
	}
	return nil
}

// Ping asks codeQ who the installation is, which takes a codeQ that answers
// and accepts the token of the installation's credential.
func (p *Provider) Ping(ctx context.Context) error {
	admin, err := p.administrator()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	_, err = admin.WhoAmI(ctx)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, domain.ErrUnauthorized):
		return cserrors.Wrap(cserrors.CSCodeQUnavailable,
			"codeQ does not accept the installation's credential; check that it trusts this Tikti and the audience of the credential's tokens", err)
	default:
		return asCSError(err, cserrors.CSCodeQUnavailable, "codeQ is not ready")
	}
}

// Consumers says whether the consumers of the installation's queues have
// the token that Tikti exchanges for the sign-in of their account. Tikti
// allows few sign-ins in a minute, so a process may wait for its own.
func (p *Provider) Consumers() error { return p.tokens.consumers(platform) }

// normalizeBaseURL trims the base URL of codeQ and gives one without a
// scheme http://.
func normalizeBaseURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" || strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		return trimmed
	}
	return "http://" + trimmed
}
