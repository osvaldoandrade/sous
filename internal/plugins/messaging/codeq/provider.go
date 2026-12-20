// Package codeq is the messaging driver for codeQ, the task queue Sous uses
// for everything asynchronous.
package codeq

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/registry"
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
	// five minutes. codeQ counts every return of a task as a delivery, also
	// one that waits for room in the invoker. Fifty deliveries, the most a
	// codeQ schedule allows, leave room for the attempts of a retry policy,
	// at most ten, for an outage of Sous's storage of half an hour or more,
	// and for an hour or more of waiting for room, before codeQ dead-letters
	// the task.
	maxNackDelay       = 5 * time.Minute
	platformDeliveries = 50
	// codeQ counts an attempt when it hands a task out and another when the
	// task comes back, by nack or by an expired lease.
	attemptsPerDelivery = 2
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
	client  *client
	logger  *observability.Logger
	closeFn func() error

	invokeTopic    string
	dlqInvokeTopic string
	scheduleTopic  string
	lease          time.Duration

	mu sync.Mutex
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
	credential, err := tikti.ReadCredential("plugins.messaging.codeq", settings.Credential, settings.CredentialFile)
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
	// A worker holds one long-poll per thread.
	httpClient := tikti.NewHTTPClient(256)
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
				keys:     map[owner]*tikti.APIKey{},
			},
		},
		logger:         observability.NewLogger("codeq"),
		closeFn:        tenantSecrets.Close,
		invokeTopic:    settings.Topics.Invoke,
		dlqInvokeTopic: settings.Topics.DLQInvoke,
		scheduleTopic:  cmp.Or(settings.Topics.Schedule, "cs.schedule"),
		lease:          defaultLease,
		failures:       map[string]string{},
	}, nil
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
	if domain.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSCodeQPublishFailed, "topic "+topic+" is reserved for the platform")
	}
	return p.publish(ctx, tenantOwner(tenant), topic, "msg_"+uuid.NewString(), tenant, typ, body)
}

func (p *Provider) PublishPlatform(ctx context.Context, topic, tenant, typ string, body any) error {
	return p.publish(ctx, platform, topic, "msg_"+uuid.NewString(), tenant, typ, body)
}

func (p *Provider) PublishInvocation(ctx context.Context, req domain.InvocationRequest) error {
	if req.RequestID == "" {
		return cserrors.New(cserrors.CSCodeQPublishFailed, "an invocation needs a request ID")
	}
	return p.publish(ctx, platform, p.invokeTopic, req.RequestID, req.Tenant, "InvocationRequest", req)
}

func (p *Provider) PublishDLQInvoke(ctx context.Context, tenant, topic, id string, body any) error {
	if topic == "" {
		topic = p.dlqInvokeTopic
	}
	if topic == "" {
		return nil
	}
	return p.publish(ctx, platform, topic, id, tenant, "DeadLetter", body)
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

func (p *Provider) ConsumeTopic(ctx context.Context, tenant, topic string, handler messaging.Handler) error {
	if domain.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSCodeQSubFailed, "topic "+topic+" is reserved for the platform")
	}
	if strings.TrimSpace(tenant) == "" {
		return cserrors.New(cserrors.CSCodeQSubFailed, "a tenant is required to consume topic "+topic)
	}
	return p.consume(ctx, tenantOwner(tenant), topic, func(ctx context.Context, t task) (messaging.Outcome, error) {
		return handler(ctx, delivery(tenantEnvelope(tenant, t), t))
	})
}

func (p *Provider) ConsumePlatform(ctx context.Context, topic string, handler messaging.Handler) error {
	return p.consume(ctx, platform, topic, func(ctx context.Context, t task) (messaging.Outcome, error) {
		env, err := platformEnvelope(t)
		if err != nil {
			return messaging.Outcome{}, err
		}
		return handler(ctx, delivery(env, t))
	})
}

func (p *Provider) ConsumeInvocations(ctx context.Context, handler messaging.InvocationHandler) error {
	return p.consume(ctx, platform, p.invokeTopic, func(ctx context.Context, t task) (messaging.Outcome, error) {
		env, err := platformEnvelope(t)
		if err != nil {
			return messaging.Outcome{}, err
		}
		var req domain.InvocationRequest
		if err := json.Unmarshal(env.Body, &req); err != nil {
			return messaging.Outcome{}, fmt.Errorf("decode the invocation in task %s: %w", t.ID, err)
		}
		return handler(ctx, delivery(env, t), req)
	})
}

func (p *Provider) ConsumeSchedules(ctx context.Context, handler messaging.Handler) error {
	return p.ConsumePlatform(ctx, p.scheduleTopic, handler)
}

// PutSchedule makes codeQ put the schedule's message, in the envelope that
// platform consumers read, on the schedules topic at every slot.
func (p *Provider) PutSchedule(ctx context.Context, s messaging.Schedule) error {
	body, err := json.Marshal(s.Body)
	if err != nil {
		return cserrors.Wrap(cserrors.CSValidationFailed, "encode the message of schedule "+s.Name, err)
	}
	payload, err := json.Marshal(messaging.Envelope{Schema: messaging.EnvelopeSchema, Tenant: s.Tenant, Type: "ScheduleTick", Body: body})
	if err != nil {
		return cserrors.Wrap(cserrors.CSValidationFailed, "encode the message of schedule "+s.Name, err)
	}
	spec := scheduleSpec{
		Cron:        s.Rule,
		Timezone:    s.Timezone,
		Command:     p.scheduleTopic,
		Payload:     payload,
		MaxAttempts: platformDeliveries * attemptsPerDelivery,
		Paused:      s.Paused,
	}
	err = p.retry(ctx, func() error { return p.client.putSchedule(ctx, platform, s.Name, spec) })
	var refused *statusError
	if errors.As(err, &refused) && (refused.status == http.StatusUnprocessableEntity || refused.status == http.StatusBadRequest) {
		return cserrors.New(cserrors.CSValidationFailed, "the schedule is not valid: "+refused.code)
	}
	return p.scheduleError(err, "set schedule "+s.Name)
}

func (p *Provider) DeleteSchedule(ctx context.Context, name string) error {
	err := p.retry(ctx, func() error { return p.client.deleteSchedule(ctx, platform, name) })
	return p.scheduleError(err, "delete schedule "+name)
}

func (p *Provider) ListSchedules(ctx context.Context) ([]messaging.Schedule, error) {
	var entries []scheduleEntry
	err := p.retry(ctx, func() (err error) {
		entries, err = p.client.listSchedules(ctx, platform)
		return err
	})
	if err != nil {
		return nil, p.scheduleError(err, "list the schedules")
	}
	out := make([]messaging.Schedule, 0, len(entries))
	for _, e := range entries {
		if e.Spec.Command == p.scheduleTopic {
			out = append(out, messaging.Schedule{Name: e.Name, Rule: e.Spec.Cron, Timezone: e.Spec.Timezone, Paused: e.Spec.Paused})
		}
	}
	return out, nil
}

// scheduleError explains the one failure that is a matter of setup: codeQ
// lets only administrators of a tenant manage its schedules.
func (p *Provider) scheduleError(err error, action string) error {
	if err == nil {
		return nil
	}
	if hasStatus(err, http.StatusUnauthorized) || hasStatus(err, http.StatusForbidden) {
		return cserrors.Wrap(cserrors.CSCodeQUnavailable,
			"codeQ does not let the installation manage schedules; its credential needs the scope codeq:admin", err)
	}
	return asCSError(err, cserrors.CSCodeQPublishFailed, action)
}

func delivery(env messaging.Envelope, t task) messaging.Delivery {
	return messaging.Delivery{Envelope: env, Number: deliveryNumber(t.Attempts)}
}

// consume leases tasks one at a time and hands them to handle until ctx ends.
// The lease is renewed while handle runs. What happens to the task then is
// the handler's decision: it is answered, or it goes back to the queue, where
// codeQ counts the attempt and dead-letters the task after its last one.
func (p *Provider) consume(ctx context.Context, o owner, topic string, handle func(context.Context, task) (messaging.Outcome, error)) error {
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

func (p *Provider) process(ctx context.Context, o owner, topic string, t task, handle func(context.Context, task) (messaging.Outcome, error)) {
	stop := p.keepLease(ctx, o, t.ID)
	// A consumer that is being stopped takes no more tasks, and lets the one
	// in hand finish: ending it half-way would count as its failure.
	outcome, err := handle(context.WithoutCancel(ctx), t)
	stop()

	// The task is settled even when the consumer is being stopped, so it
	// does not stay leased until the lease runs out.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout)
	defer cancel()
	delivery := deliveryNumber(t.Attempts)
	switch {
	case err != nil:
		p.logger.Warn(ctx, fmt.Sprintf("task %s of topic %s returned to the queue (delivery %d): %v", t.ID, topic, delivery, err))
		err = p.client.nack(ctx, o, t.ID, nackDelay(delivery), "handler failed")
	case outcome.RetryAfter > 0:
		// codeQ counts in seconds: a shorter wait would be none.
		err = p.client.nack(ctx, o, t.ID, max(outcome.RetryAfter, time.Second), "retry")
	default:
		status, reason := statusCompleted, ""
		if outcome.Failed {
			// codeQ takes a failure only with its reason.
			status, reason = statusFailed, strings.TrimSpace(outcome.Reason)
			if reason == "" {
				reason = "failed"
			}
		}
		result := answerObject(outcome)
		err = p.retry(ctx, func() error { return p.client.submit(ctx, o, t.ID, status, result, reason) })
	}
	if err != nil && !settled(err) {
		// The lease runs out and codeQ delivers the task again.
		p.logger.Warn(ctx, fmt.Sprintf("cannot settle task %s of topic %s: %v", t.ID, topic, err))
	}
}

// answerObject returns the answer of a task in the form codeQ stores: a JSON
// object. An outcome without a result says only whether the work was done,
// and a result of another form is carried under "value".
func answerObject(outcome messaging.Outcome) any {
	if outcome.Result == nil {
		return map[string]any{"ok": !outcome.Failed}
	}
	raw, err := json.Marshal(outcome.Result)
	if err != nil {
		return map[string]any{"ok": !outcome.Failed, "unencodable": err.Error()}
	}
	if len(raw) == 0 || raw[0] != '{' {
		return map[string]any{"value": json.RawMessage(raw)}
	}
	return json.RawMessage(raw)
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
