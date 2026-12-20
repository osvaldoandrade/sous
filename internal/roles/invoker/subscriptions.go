package invoker

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/codeq"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// subscriptionRefreshDefault is the fallback reconciliation interval for the
// in-process subscription runner. It is overridable via
// cs_control.subscriptions.refresh_seconds.
const subscriptionRefreshDefault = 10 * time.Second

// runSubscriptions reconciles the set of enabled SubscriptionBindings against
// running consumer goroutines on a refresh tick. New bindings spawn a
// goroutine; bindings that disappear from persistence (delete / disable) have
// their consumer context cancelled. The loop exits when ctx is cancelled.
func (e *Executor) runSubscriptions(ctx context.Context) {
	interval := subscriptionRefreshDefault
	if v := e.cfg.CSControl.Subscriptions.RefreshSeconds; v > 0 {
		interval = time.Duration(v) * time.Second
	}
	mu := &sync.Mutex{}
	active := map[string]context.CancelFunc{}

	startBinding := func(b api.SubscriptionBinding) {
		bindCtx, cancel := context.WithCancel(ctx)
		key := subscriptionKey(b)
		mu.Lock()
		active[key] = cancel
		mu.Unlock()
		go func() {
			defer func() {
				mu.Lock()
				delete(active, key)
				mu.Unlock()
			}()
			if err := e.runOneSubscription(bindCtx, b); err != nil && bindCtx.Err() == nil {
				e.logger.Error(bindCtx, "subscription consumer exited: "+err.Error())
			}
		}()
	}

	reconcile := func() {
		bindings, err := e.store.ListAllSubscriptionBindings(ctx)
		if err != nil {
			e.logger.Error(ctx, "failed to list subscriptions: "+err.Error())
			return
		}
		want := map[string]api.SubscriptionBinding{}
		for _, b := range bindings {
			if !b.Enabled {
				continue
			}
			want[subscriptionKey(b)] = b
		}
		mu.Lock()
		for k, cancel := range active {
			if _, ok := want[k]; !ok {
				cancel()
			}
		}
		// Capture the set of currently-running keys before unlocking so we
		// can start new goroutines outside the lock.
		runningKeys := make(map[string]struct{}, len(active))
		for k := range active {
			runningKeys[k] = struct{}{}
		}
		mu.Unlock()
		for k, b := range want {
			if _, ok := runningKeys[k]; ok {
				continue
			}
			startBinding(b)
		}
	}

	reconcile()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			mu.Lock()
			for _, cancel := range active {
				cancel()
			}
			mu.Unlock()
			return
		case <-ticker.C:
			reconcile()
		}
	}
}

// runOneSubscription consumes one binding's topic from its tenant's queues
// until ctx ends.
func (e *Executor) runOneSubscription(ctx context.Context, b api.SubscriptionBinding) error {
	filter, err := codeq.ParseFilter(b.Filter)
	if err != nil {
		// We already rejected invalid filters at create time, but a stale
		// binding (e.g. left over from an older schema) is still possible.
		e.logger.Error(ctx, "skipping subscription with invalid filter: "+err.Error())
		return nil
	}
	concurrency := 1
	if b.Mode == api.SubscriptionModeUnordered {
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
func (e *Executor) subscriptionHandler(b api.SubscriptionBinding) codeq.SubscriptionHandler {
	return func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		id := uuid.NewSHA1(uuid.NameSpaceOID, []byte("subscription:"+b.Tenant+":"+b.Namespace+":"+b.Name+":"+d.ID)).String()
		// The function gets the message as a value, as it would after a trip
		// through JSON; a message that is not JSON, as text.
		var event any
		if err := json.Unmarshal(d.Body, &event); err != nil {
			event = string(d.Body)
		}
		return e.runWhenRoom(ctx, api.InvocationRequest{
			ActivationID: id,
			RequestID:    "req_" + strings.ReplaceAll(id, "-", ""),
			Tenant:       b.Tenant,
			Namespace:    b.Namespace,
			Ref: api.FunctionRef{
				Function: b.FunctionRef.Function,
				Alias:    b.FunctionRef.Alias,
				Version:  b.FunctionRef.Version,
			},
			Trigger: api.Trigger{
				Type: "subscription",
				Source: map[string]any{
					"binding":     b.Name,
					"topic":       b.Topic,
					"envelope_id": d.ID,
					"delivery":    d.Number,
				},
			},
			Principal: api.Principal{Sub: "subscription:" + b.Name, Roles: []string{"role:subscription"}},
			Event:     event,
		})
	}
}

// subscriptionKey is the in-memory identity used to decide whether a running
// goroutine still satisfies a binding after reconcile. Changing the topic,
// mode, filter, or function ref produces a new key so the consumer is
// restarted with the fresh config.
func subscriptionKey(b api.SubscriptionBinding) string {
	return b.Tenant + "/" + b.Namespace + "/" + b.Name + "@" + b.Topic + "|" + b.Mode + "|" + b.Filter
}
