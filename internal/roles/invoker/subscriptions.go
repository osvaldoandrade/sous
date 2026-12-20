package invoker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/codeq"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// subscriptionRefreshDefault is the fallback reconciliation interval for the
// in-process subscription runner. It is overridable via
// cs_control.subscriptions.refresh_seconds.
const subscriptionRefreshDefault = 10 * time.Second

// runSubscriptions runs one consumer per enabled subscription. It reconciles
// the consumers with the stored subscriptions at once and then on every
// refresh tick: a new subscription gets a consumer, and one that is deleted
// or disabled has its consumer stopped. When ctx ends it stops the consumers
// and waits for them to return, which they do once the message in hand is
// answered, for up to the shutdown grace.
func (e *Executor) runSubscriptions(ctx context.Context) {
	consumers := newSubscriptionConsumers(e.runOneSubscription, e.logger)
	reconcile := func() {
		bindings, err := e.store.ListAllSubscriptionBindings(ctx)
		if err != nil {
			e.logger.Error(ctx, "failed to list subscriptions: "+err.Error())
			return
		}
		consumers.reconcile(ctx, bindings)
	}

	reconcile()
	ticker := time.NewTicker(e.subscriptionRefresh())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			if !consumers.stop(e.cfg.ShutdownGrace()) {
				e.logger.Warn(ctx, "the shutdown grace ended before every subscription consumer returned")
			}
			return
		case <-ticker.C:
			reconcile()
		}
	}
}

// subscriptionRefresh is how often the consumers are reconciled with the
// stored subscriptions.
func (e *Executor) subscriptionRefresh() time.Duration {
	if v := e.cfg.CSControl.Subscriptions.RefreshSeconds; v > 0 {
		return time.Duration(v) * time.Second
	}
	return subscriptionRefreshDefault
}

// subscriptionConsumers are the running consumers of the subscriptions, by
// subscriptionKey. It is safe for concurrent use.
type subscriptionConsumers struct {
	run    func(context.Context, domain.Subscription) error
	logger *observability.Logger

	mu      sync.Mutex
	running map[string]context.CancelFunc
	// wg counts the consumer goroutines, so that stop can wait for them.
	wg sync.WaitGroup
}

// newSubscriptionConsumers returns an empty set of consumers that run
// subscriptions with run.
func newSubscriptionConsumers(run func(context.Context, domain.Subscription) error, logger *observability.Logger) *subscriptionConsumers {
	return &subscriptionConsumers{run: run, logger: logger, running: make(map[string]context.CancelFunc)}
}

// reconcile starts a consumer for each enabled subscription that has none,
// under ctx, and stops the consumers of the others.
func (c *subscriptionConsumers) reconcile(ctx context.Context, bindings []domain.Subscription) {
	want := map[string]domain.Subscription{}
	for _, b := range bindings {
		if b.Enabled {
			want[subscriptionKey(b)] = b
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, cancel := range c.running {
		if _, ok := want[key]; !ok {
			cancel()
		}
	}
	for key, b := range want {
		if _, ok := c.running[key]; !ok {
			c.start(ctx, key, b)
		}
	}
}

// start runs the consumer of a subscription in a goroutine of its own,
// which forgets the consumer when it returns, so that the next reconcile
// starts it again if the subscription is still wanted. c.mu must be held.
func (c *subscriptionConsumers) start(ctx context.Context, key string, b domain.Subscription) {
	ctx, cancel := context.WithCancel(ctx)
	c.running[key] = cancel
	c.wg.Go(func() {
		defer func() {
			c.mu.Lock()
			delete(c.running, key)
			c.mu.Unlock()
		}()
		if err := c.run(ctx, b); err != nil && ctx.Err() == nil {
			c.logger.Error(ctx, "subscription consumer exited: "+err.Error())
		}
	})
}

// stop stops every consumer and waits for them to return, for up to grace.
// It reports whether they all did.
func (c *subscriptionConsumers) stop(grace time.Duration) bool {
	c.mu.Lock()
	for _, cancel := range c.running {
		cancel()
	}
	c.mu.Unlock()
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// runOneSubscription consumes one binding's topic from its tenant's queues
// until ctx ends.
func (e *Executor) runOneSubscription(ctx context.Context, b domain.Subscription) error {
	filter, err := codeq.ParseFilter(b.Filter)
	if err != nil {
		// Invalid filters are rejected at create time, but a stale binding
		// (e.g. left over from an older schema) is still possible. It
		// consumes nothing.
		return fmt.Errorf("skipping subscription with invalid filter: %w", err)
	}
	concurrency := 1
	if b.Mode == domain.SubscriptionModeUnordered {
		concurrency = b.MaxConcurrency
	}
	return codeq.RunSubscription(ctx, e.broker, b.Tenant, b.Topic, concurrency, filter, e.subscriptionHandler(b))
}

// subscriptionHandler makes the function of a binding the worker of its
// topic: it runs the function for each message and answers the message with
// the outcome of the function, which whoever queued the message reads from
// codeQ. A failure that the retry policy repeats returns the message to the
// queue instead. A message that finds no room in the invoker waits for it in
// the binding's consumer.
//
// The activation and request IDs derive from the binding and the message, so
// a message delivered again continues the same invocation instead of
// starting a second one.
func (e *Executor) subscriptionHandler(b domain.Subscription) codeq.SubscriptionHandler {
	return func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		id := uuid.NewSHA1(uuid.NameSpaceOID, []byte("subscription:"+b.Tenant+":"+b.Namespace+":"+b.Name+":"+d.ID)).String()
		// The function gets the message as a value, as it would after a trip
		// through JSON; a message that is not JSON, as text.
		var event any
		if err := json.Unmarshal(d.Body, &event); err != nil {
			event = string(d.Body)
		}
		return e.runWhenRoom(ctx, domain.InvocationRequest{
			ActivationID: id,
			RequestID:    "req_" + strings.ReplaceAll(id, "-", ""),
			Tenant:       b.Tenant,
			Namespace:    b.Namespace,
			Ref: domain.Ref{
				Function: b.Ref.Function,
				Alias:    b.Ref.Alias,
				Version:  b.Ref.Version,
			},
			Trigger: domain.Trigger{
				Type: "subscription",
				Source: map[string]any{
					"binding":     b.Name,
					"topic":       b.Topic,
					"envelope_id": d.ID,
					"delivery":    d.Number,
				},
			},
			Principal: domain.Principal{Sub: "subscription:" + b.Name, Roles: []string{"role:subscription"}},
			Event:     event,
		})
	}
}

// subscriptionKey is the in-memory identity used to decide whether a running
// goroutine still satisfies a binding after reconcile. Changing the topic,
// mode, filter, or function ref produces a new key so the consumer is
// restarted with the fresh config.
func subscriptionKey(b domain.Subscription) string {
	return b.Tenant + "/" + b.Namespace + "/" + b.Name + "@" + b.Topic + "|" + b.Mode + "|" + b.Filter
}
