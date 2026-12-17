// Package codeq is the messaging driver for codeQ, the task queue Sous uses
// for everything asynchronous.
package codeq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/registry"
)

const (
	// pingCommand is claimed by Ping and never published.
	pingCommand = "cs.ping"
	// foreignTaskType is the envelope type of a task that another codeQ
	// producer, not Sous, put on a tenant's queue.
	foreignTaskType = "codeq.task"

	defaultLease = 60 * time.Second
	// A task whose handling failed waits 1 s, 4 s, 16 s and so on, up to
	// five minutes. With ten deliveries, invocations survive an outage of
	// Sous's storage of about 25 minutes before codeQ dead-letters them.
	maxNackDelay       = 5 * time.Minute
	platformDeliveries = 10
	// codeQ counts an attempt when it hands a task out and another when the
	// task comes back, by nack or by an expired lease.
	attemptsPerDelivery = 2
	// The waits between attempts after a transport failure.
	minBackoff = 200 * time.Millisecond
	maxBackoff = 10 * time.Second
	// callAttempts is how often a call that is safe to repeat is tried
	// before its failure reaches the caller.
	callAttempts = 3
	// notFoundPause spaces reads of a result whose task is not there yet.
	notFoundPause = 100 * time.Millisecond
)

// Provider implements messaging.Provider on codeQ.
//
// Invocations use the request ID as the codeQ task ID. That makes publishing
// one idempotent and lets any process submit or await its result without a
// table of request-to-task correlations.
type Provider struct {
	client  *client
	logger  *observability.Logger
	closeFn func() error

	invokeTopic    string
	dlqInvokeTopic string
	lease          time.Duration

	mu sync.Mutex
	// answered holds the invocations this process is executing, with true
	// once a result was submitted for them.
	answered map[string]bool
	// failures holds the last failure logged per consumed queue, so that the
	// consumers of one queue report an outage once and not each on its own.
	failures map[string]string
}

var _ messaging.Provider = (*Provider)(nil)

func init() {
	registry.RegisterMessaging("codeq", NewFromConfig)
}

// NewFromConfig builds the provider. It does not contact codeQ: the services
// report themselves ready only once Ping succeeds.
func NewFromConfig(cfg config.Config) (messaging.Provider, error) {
	settings := cfg.Plugins.Messaging.CodeQ
	baseURL := normalizeBaseURL(settings.BaseURL)
	if baseURL == "" {
		return nil, errors.New("plugins.messaging.codeq.base_url is required")
	}
	tokenURL := strings.TrimSpace(settings.TokenURL)
	if tokenURL == "" {
		return nil, errors.New("plugins.messaging.codeq.token_url is required")
	}
	credential, err := platformCredential(settings.Credential, settings.CredentialFile)
	if err != nil {
		return nil, err
	}
	if settings.Topics.Invoke == "" {
		return nil, errors.New("plugins.messaging.codeq.topics.invoke is required")
	}
	tenantSecrets, err := registry.NewSecrets(cfg)
	if err != nil {
		return nil, err
	}
	// Credentials go only to the configured addresses, so redirects are not
	// followed, and a worker holds one long-poll per thread.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 256
	httpClient := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Provider{
		client: &client{
			baseURL: baseURL,
			http:    httpClient,
			tokens: &tokenSource{
				tokenURL: tokenURL,
				platform: credential,
				secrets:  tenantSecrets,
				client:   httpClient,
				now:      time.Now,
				entries:  map[owner]*tokenEntry{},
			},
		},
		logger:         observability.NewLogger("codeq"),
		closeFn:        tenantSecrets.Close,
		invokeTopic:    settings.Topics.Invoke,
		dlqInvokeTopic: settings.Topics.DLQInvoke,
		lease:          defaultLease,
		answered:       map[string]bool{},
		failures:       map[string]string{},
	}, nil
}

func platformCredential(value, file string) (string, error) {
	value, file = strings.TrimSpace(value), strings.TrimSpace(file)
	if value != "" && file != "" {
		return "", errors.New("set either plugins.messaging.codeq.credential or credential_file, not both")
	}
	if file != "" {
		raw, err := os.ReadFile(file)
		if err != nil {
			return "", fmt.Errorf("read plugins.messaging.codeq.credential_file: %w", err)
		}
		value = strings.TrimSpace(string(raw))
	}
	if value == "" {
		return "", errors.New("plugins.messaging.codeq.credential (a Tikti API key of the platform tenant) is required")
	}
	return value, nil
}

func (p *Provider) Close() error { return p.closeFn() }

func (p *Provider) Ping(ctx context.Context) error {
	_, _, err := p.client.claim(ctx, platform, pingCommand, p.lease, 0)
	if hasStatus(err, http.StatusUnauthorized) {
		return cserrors.Wrap(cserrors.CSCodeQUnavailable,
			"codeQ does not accept the installation's credential as a worker; check that it trusts this Tikti and sets allowProducerAsWorker", err)
	}
	if err != nil {
		return cserrors.Wrap(cserrors.CSCodeQUnavailable, "codeQ is not ready", err)
	}
	return nil
}

func (p *Provider) Publish(ctx context.Context, topic, tenant, typ string, body any) error {
	if api.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSCodeQPublishFailed, "topic "+topic+" is reserved for the platform")
	}
	return p.publish(ctx, tenantOwner(tenant), topic, "msg_"+uuid.NewString(), tenant, typ, body)
}

func (p *Provider) PublishPlatform(ctx context.Context, topic, tenant, typ string, body any) error {
	return p.publish(ctx, platform, topic, "msg_"+uuid.NewString(), tenant, typ, body)
}

func (p *Provider) PublishInvocation(ctx context.Context, req api.InvocationRequest) error {
	if req.RequestID == "" {
		return cserrors.New(cserrors.CSCodeQPublishFailed, "an invocation needs a request ID")
	}
	return p.publish(ctx, platform, p.invokeTopic, req.RequestID, req.Tenant, "InvocationRequest", req)
}

func (p *Provider) PublishDLQInvoke(ctx context.Context, tenant string, req api.InvocationRequest) error {
	if p.dlqInvokeTopic == "" {
		return nil
	}
	return p.PublishPlatform(ctx, p.dlqInvokeTopic, tenant, "InvocationRequest", req)
}

// publish wraps the body in an envelope and enqueues it under id.
func (p *Provider) publish(ctx context.Context, o owner, topic, id, tenant, typ string, body any) error {
	rawBody, err := json.Marshal(body)
	if err != nil {
		return cserrors.Wrap(cserrors.CSCodeQPublishFailed, "encode the message for topic "+topic, err)
	}
	envelope := messaging.Envelope{
		Schema: messaging.EnvelopeSchema,
		ID:     id,
		TSMS:   time.Now().UnixMilli(),
		Tenant: tenant,
		Type:   typ,
		Body:   rawBody,
	}
	maxAttempts := 0 // a tenant's queue follows codeQ's own setting
	if o.platform {
		maxAttempts = platformDeliveries * attemptsPerDelivery
	}
	err = p.retry(ctx, func() error { return p.client.create(ctx, o, id, topic, envelope, maxAttempts) })
	if err != nil {
		return asCSError(err, cserrors.CSCodeQPublishFailed, "publish to topic "+topic)
	}
	return nil
}

func (p *Provider) ConsumeTopic(ctx context.Context, tenant, topic string, handler func(messaging.Envelope) error) error {
	if api.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSCodeQSubFailed, "topic "+topic+" is reserved for the platform")
	}
	if strings.TrimSpace(tenant) == "" {
		return cserrors.New(cserrors.CSCodeQSubFailed, "a tenant is required to consume topic "+topic)
	}
	return p.consume(ctx, tenantOwner(tenant), topic, func(t task) error {
		return handler(tenantEnvelope(tenant, t))
	})
}

func (p *Provider) ConsumePlatform(ctx context.Context, topic string, handler func(messaging.Envelope) error) error {
	return p.consume(ctx, platform, topic, func(t task) error {
		env, err := platformEnvelope(t)
		if err != nil {
			return err
		}
		return handler(env)
	})
}

func (p *Provider) ConsumeInvocations(ctx context.Context, handler func(messaging.Envelope, api.InvocationRequest) error) error {
	return p.consume(ctx, platform, p.invokeTopic, func(t task) error {
		env, err := platformEnvelope(t)
		if err != nil {
			return err
		}
		var req api.InvocationRequest
		if err := json.Unmarshal(env.Body, &req); err != nil {
			return fmt.Errorf("decode the invocation in task %s: %w", t.ID, err)
		}
		return handler(env, req)
	})
}

// consume leases tasks one at a time and hands them to handle until ctx ends.
// The lease is renewed while handle runs. A handled task is completed unless
// the handler already answered it; a failed one goes back to the queue, where
// codeQ counts the attempt and dead-letters it after the last.
func (p *Provider) consume(ctx context.Context, o owner, topic string, handle func(task) error) error {
	queue := fmt.Sprintf("topic %s of %s", topic, o)
	backoff := minBackoff
	for ctx.Err() == nil {
		t, ok, err := p.client.claim(ctx, o, topic, p.lease, maxWait)
		if ctx.Err() != nil && err != nil {
			break
		}
		p.reportConsumer(ctx, queue, err)
		if err != nil {
			pause(ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = minBackoff
		if ok {
			p.process(ctx, o, topic, t, handle)
		}
	}
	return nil
}

// reportConsumer logs when consuming a queue starts to fail, fails for another
// reason or works again.
func (p *Provider) reportConsumer(ctx context.Context, queue string, err error) {
	p.mu.Lock()
	last, failing := p.failures[queue]
	if err != nil {
		p.failures[queue] = err.Error()
	} else {
		delete(p.failures, queue)
	}
	p.mu.Unlock()
	switch {
	case err == nil && failing:
		p.logger.Info(ctx, "consuming "+queue+" again")
	case err != nil && err.Error() != last:
		p.logger.Warn(ctx, "cannot consume "+queue+", retrying: "+err.Error())
	}
}

func (p *Provider) process(ctx context.Context, o owner, topic string, t task, handle func(task) error) {
	p.mu.Lock()
	p.answered[t.ID] = false
	p.mu.Unlock()
	stop := p.keepLease(ctx, o, t.ID)
	err := handle(t)
	stop()
	p.mu.Lock()
	answered := p.answered[t.ID]
	delete(p.answered, t.ID)
	p.mu.Unlock()

	// The task is settled even when the consumer is being stopped, so it
	// does not stay leased until the lease runs out.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout)
	defer cancel()
	switch {
	case err != nil:
		delivery := deliveryNumber(t.Attempts)
		p.logger.Warn(ctx, fmt.Sprintf("task %s of topic %s returned to the queue (delivery %d): %v", t.ID, topic, delivery, err))
		err = p.client.nack(ctx, o, t.ID, nackDelay(delivery), "handler failed")
	case !answered:
		err = p.retry(ctx, func() error {
			return p.client.submit(ctx, o, t.ID, statusCompleted, map[string]any{"ok": true}, "")
		})
	default:
		return
	}
	if err != nil && !settled(err) {
		// The lease runs out and codeQ delivers the task again.
		p.logger.Warn(ctx, fmt.Sprintf("cannot settle task %s of topic %s: %v", t.ID, topic, err))
	}
}

// deliveryNumber turns the attempts of a task in hand into its delivery, 1
// being the first.
func deliveryNumber(attempts int) int { return (attempts + 1) / attemptsPerDelivery }

// nackDelay is how long a task waits after its nth failed delivery.
func nackDelay(delivery int) time.Duration {
	delay := time.Second
	for n := 1; n < delivery && delay < maxNackDelay; n++ {
		delay *= 4
	}
	return min(delay, maxNackDelay)
}

// keepLease renews the lease of a task until the returned function is called,
// also while the consumer is being stopped: the handler is still running.
func (p *Provider) keepLease(ctx context.Context, o owner, id string) (stop func()) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(p.lease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := p.client.heartbeat(ctx, o, id, p.lease); err != nil && ctx.Err() == nil && !settled(err) {
					p.logger.Warn(ctx, fmt.Sprintf("cannot extend the lease of task %s: %v", id, err))
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// PublishResult answers an invocation. The whole result travels in both
// outcomes, so the waiter sees the error type and not only its message.
func (p *Provider) PublishResult(ctx context.Context, tenant string, result api.InvocationResult) error {
	status, message := statusCompleted, ""
	if result.Status != "success" {
		status, message = statusFailed, "the function ended with status "+result.Status
		if result.Error != nil && strings.TrimSpace(result.Error.Message) != "" {
			message = result.Error.Message
		}
	}
	err := p.retry(ctx, func() error { return p.client.submit(ctx, platform, result.RequestID, status, result, message) })
	if err != nil && !settled(err) {
		return asCSError(err, cserrors.CSCodeQPublishFailed, "submit the result of "+result.RequestID)
	}
	p.mu.Lock()
	if _, executing := p.answered[result.RequestID]; executing {
		p.answered[result.RequestID] = true
	}
	p.mu.Unlock()
	return nil
}

func (p *Provider) WaitForResult(ctx context.Context, requestID string) (api.InvocationResult, error) {
	backoff := minBackoff
	for {
		wait := maxWait
		if deadline, ok := ctx.Deadline(); ok {
			wait = max(0, min(wait, time.Until(deadline)))
		}
		res, ok, err := p.client.result(ctx, platform, requestID, wait)
		switch {
		case ok:
			return invocationResult(requestID, res), nil
		case ctx.Err() != nil:
			return api.InvocationResult{}, cserrors.New(cserrors.CSCodeQTimeout, "result wait timed out")
		case err != nil && !retryable(err):
			return api.InvocationResult{}, asCSError(err, cserrors.CSCodeQSubFailed, "wait for the result of "+requestID)
		case err != nil:
			pause(ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
		default:
			pause(ctx, notFoundPause)
		}
	}
}

func invocationResult(requestID string, res taskResult) api.InvocationResult {
	var out api.InvocationResult
	if err := json.Unmarshal(res.Result, &out); err == nil && out.RequestID == requestID {
		return out
	}
	// codeQ itself ended the task, for example after its last attempt.
	message := res.Error
	if message == "" {
		message = "codeQ ended the invocation without a result"
	}
	return api.InvocationResult{
		RequestID: requestID,
		Status:    "error",
		Error:     &api.InvocationError{Type: "DeliveryFailed", Message: message},
	}
}

// tenantEnvelope adapts a task from a tenant's queue. The queue belongs to
// the tenant, so any of its producers can write to it, with or without the
// Sous envelope. Identity never comes from the payload.
func tenantEnvelope(tenant string, t task) messaging.Envelope {
	var env messaging.Envelope
	if err := json.Unmarshal([]byte(t.Payload), &env); err != nil || env.Schema != messaging.EnvelopeSchema {
		env = messaging.Envelope{Schema: messaging.EnvelopeSchema, TSMS: time.Now().UnixMilli(), Type: foreignTaskType, Body: json.RawMessage(t.Payload)}
	}
	env.ID, env.Tenant = t.ID, tenant
	return env
}

func platformEnvelope(t task) (messaging.Envelope, error) {
	var env messaging.Envelope
	if err := json.Unmarshal([]byte(t.Payload), &env); err != nil {
		return env, fmt.Errorf("decode the envelope in task %s: %w", t.ID, err)
	}
	if env.Schema != messaging.EnvelopeSchema {
		return env, fmt.Errorf("task %s has the unknown schema %q", t.ID, env.Schema)
	}
	env.ID = t.ID
	return env, nil
}

// retry repeats a call that is safe to repeat while codeQ is unreachable.
func (p *Provider) retry(ctx context.Context, call func() error) error {
	backoff := minBackoff
	for attempt := 1; ; attempt++ {
		err := call()
		if err == nil || !retryable(err) || attempt == callAttempts || ctx.Err() != nil {
			return err
		}
		pause(ctx, backoff)
		backoff *= 2
	}
}

// asCSError keeps an error that already carries a Sous code, such as a tenant
// without a credential, and gives any other the code of the operation.
func asCSError(err error, code cserrors.Code, message string) error {
	var cserr *cserrors.CSError
	if errors.As(err, &cserr) {
		return cserr
	}
	if retryable(err) {
		code = cserrors.CSCodeQUnavailable
	}
	return cserrors.Wrap(code, message, err)
}

func pause(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
