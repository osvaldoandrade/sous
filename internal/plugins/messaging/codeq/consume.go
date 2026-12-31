package codeq

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/osvaldoandrade/codeq/pkg/workerclient"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// taskHandler decides what happens to a task in hand.
type taskHandler func(context.Context, workerclient.Task) (messaging.Outcome, error)

// ConsumeTopic hands the messages of a topic of the tenant's own queues to
// handler until ctx ends. Topics reserved for the platform are refused.
func (p *Provider) ConsumeTopic(ctx context.Context, tenant, topic string, workers int, handler messaging.Handler) error {
	if domain.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSCodeQSubFailed, "topic "+topic+" is reserved for the platform")
	}
	if strings.TrimSpace(tenant) == "" {
		return cserrors.New(cserrors.CSCodeQSubFailed, "a tenant is required to consume topic "+topic)
	}
	return p.consume(ctx, tenantOwner(tenant), topic, workers, func(ctx context.Context, t workerclient.Task) (messaging.Outcome, error) {
		env := tenantEnvelope(tenant, t)
		return handler(p.linkTrace(ctx, env), p.delivery(tenantOwner(tenant), env, t))
	})
}

// ConsumePlatform hands the messages of a topic of the installation's queues
// to handler until ctx ends.
func (p *Provider) ConsumePlatform(ctx context.Context, topic string, workers int, handler messaging.Handler) error {
	return p.consume(ctx, platform, topic, workers, func(ctx context.Context, t workerclient.Task) (messaging.Outcome, error) {
		env, err := platformEnvelope(t)
		if err != nil {
			return messaging.Outcome{}, err
		}
		return handler(p.continueTrace(ctx, env), p.delivery(platform, env, t))
	})
}

// ConsumeInvocations hands the queued invocations to handler until ctx ends.
func (p *Provider) ConsumeInvocations(ctx context.Context, workers int, handler messaging.InvocationHandler) error {
	return p.consume(ctx, platform, p.invokeTopic, workers, func(ctx context.Context, t workerclient.Task) (messaging.Outcome, error) {
		env, err := platformEnvelope(t)
		if err != nil {
			return messaging.Outcome{}, err
		}
		var req domain.InvocationRequest
		if err := json.Unmarshal(env.Body, &req); err != nil {
			return messaging.Outcome{}, &unreadableError{fmt.Errorf("decode the invocation in task %s: %w", t.ID, err)}
		}
		return handler(p.continueTrace(ctx, env), p.delivery(platform, env, t), req)
	})
}

// ConsumeSchedules hands the ticks of schedules to handler until ctx ends.
func (p *Provider) ConsumeSchedules(ctx context.Context, workers int, handler messaging.Handler) error {
	return p.ConsumePlatform(ctx, p.scheduleTopic, workers, handler)
}

// consume works on the tasks of a topic, with up to workers handlers at a
// time, until ctx ends. The worker of codeQ's client claims the tasks, keeps
// the lease of each while its handler runs, tells codeQ what the handler
// decided, and waits out a codeQ that does not answer. It ends only when
// codeQ refuses it for good, a token that it does not let work on the topic
// for example: then the next worker begins after a wait, with the next
// token, and the log says what codeQ refused.
func (p *Provider) consume(ctx context.Context, o owner, topic string, workers int, handle taskHandler) error {
	queue := fmt.Sprintf("topic %s of %s", topic, o)
	tokens := p.tokens.of(o)
	stopped := func() bool {
		select {
		case <-ctx.Done():
			return true
		default:
			return false
		}
	}
	for backoff := minBackoff; !stopped(); backoff = min(backoff*2, maxBackoff) {
		if err := p.work(ctx, queue, topic, workers, tokens, handle); !stopped() {
			p.reportConsumer(ctx, queue, err)
			pause(ctx, backoff)
		}
	}
	return nil
}

// work runs one worker of codeQ's client on a topic until ctx ends, and
// returns why it ended before that.
func (p *Provider) work(ctx context.Context, queue, topic string, workers int, tokens clientTokens, handle taskHandler) error {
	settings := workerclient.Config{
		TokenSource:  tokens,
		Commands:     []string{topic},
		Concurrency:  max(workers, 1),
		LeaseSeconds: int(p.lease / time.Second),
		DrainTimeout: p.drain,
		// The trace of a message travels in its envelope, where the consumer
		// of a tenant's topic links to it and does not continue it.
		TracerProvider: noop.NewTracerProvider(),
		Logger:         clientLog(p.logger),
	}
	if p.workerStream != "" {
		settings.Addr = p.workerStream
		settings.TLS, settings.Insecure = p.streamTLS()
	} else {
		settings.HTTPBaseURL, settings.HTTPTransport, settings.Insecure = p.baseURL, p.transport, !p.secure()
	}
	worker, err := workerclient.New(settings)
	if err != nil {
		return err
	}
	defer func() { _ = worker.Close() }()
	return worker.Run(ctx, func(ctx context.Context, t workerclient.Task) workerclient.Result {
		// A task in hand shows that the queue is consumed again.
		p.reportConsumer(ctx, queue, nil)
		// The handler is not ended with the consumer or with a lease that
		// was lost: ending the work half-way would count as its failure.
		outcome, err := handle(context.WithoutCancel(ctx), t)
		return p.result(ctx, topic, t, outcome, err)
	})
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

// pause waits d, or until ctx ends.
func pause(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
