package codeq

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// taskHandler decides what happens to a task in hand.
type taskHandler func(context.Context, task) (messaging.Outcome, error)

// ConsumeTopic hands the messages of a topic of the tenant's own queues to
// handler until ctx ends. Topics reserved for the platform are refused.
func (p *Provider) ConsumeTopic(ctx context.Context, tenant, topic string, handler messaging.Handler) error {
	if domain.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSCodeQSubFailed, "topic "+topic+" is reserved for the platform")
	}
	if strings.TrimSpace(tenant) == "" {
		return cserrors.New(cserrors.CSCodeQSubFailed, "a tenant is required to consume topic "+topic)
	}
	return p.consume(ctx, tenantOwner(tenant), topic, func(ctx context.Context, t task) (messaging.Outcome, error) {
		env := tenantEnvelope(tenant, t)
		return handler(p.linkTrace(ctx, env), delivery(env, t))
	})
}

// ConsumePlatform hands the messages of a topic of the installation's queues
// to handler until ctx ends.
func (p *Provider) ConsumePlatform(ctx context.Context, topic string, handler messaging.Handler) error {
	return p.consume(ctx, platform, topic, func(ctx context.Context, t task) (messaging.Outcome, error) {
		env, err := platformEnvelope(t)
		if err != nil {
			return messaging.Outcome{}, err
		}
		return handler(p.continueTrace(ctx, env), delivery(env, t))
	})
}

// ConsumeInvocations hands the queued invocations to handler until ctx ends.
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
		return handler(p.continueTrace(ctx, env), delivery(env, t), req)
	})
}

// ConsumeSchedules hands the ticks of schedules to handler until ctx ends.
func (p *Provider) ConsumeSchedules(ctx context.Context, handler messaging.Handler) error {
	return p.ConsumePlatform(ctx, p.scheduleTopic, handler)
}

// consume leases tasks one at a time and hands them to handle until ctx ends.
// The lease is renewed while handle runs. What happens to the task then is
// the handler's decision: it is answered, or it goes back to the queue, where
// codeQ counts the attempt and dead-letters the task after its last one.
func (p *Provider) consume(ctx context.Context, o owner, topic string, handle taskHandler) error {
	queue := fmt.Sprintf("topic %s of %s", topic, o)
	backoff := minBackoff
	for ctx.Err() == nil {
		backoff = p.poll(ctx, o, topic, queue, backoff, handle)
	}
	return nil
}

// poll claims the next task of a topic and handles it. A claim that fails
// waits backoff, and poll returns the wait after the next failure.
func (p *Provider) poll(ctx context.Context, o owner, topic, queue string, backoff time.Duration, handle taskHandler) time.Duration {
	t, ok, err := p.claimTask(ctx, o, topic)
	if ctx.Err() != nil && err != nil {
		return backoff // the consumer is being stopped
	}
	p.reportConsumer(ctx, queue, err)
	if err != nil {
		pause(ctx, backoff)
		return min(backoff*2, maxBackoff)
	}
	if ok {
		p.process(ctx, o, topic, t, handle)
	}
	return minBackoff
}

// claimTask claims the next task of a topic. A claim is not given up when ctx
// ends: codeQ leases a task before it answers. It takes the task back when it
// sees that the caller hung up, but not when the answer was already on its
// way, and such a task stays leased, and undelivered, until the lease runs
// out, which codeQ counts as a delivery. The consumer that is being stopped
// waits for the answer instead, for the rest of the claim's wait, and handles
// the task that comes with it.
func (p *Provider) claimTask(ctx context.Context, o owner, topic string) (task, bool, error) {
	claim, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	// Only a codeQ that does not answer at all is given up.
	defer context.AfterFunc(ctx, func() {
		pause(claim, p.claimWait+claimMargin)
		cancel()
	})()
	return p.client.claim(claim, o, topic, p.lease, p.claimWait)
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
