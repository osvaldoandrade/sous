package poller

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// refreshLoop reconciles the poll loops with the stored bindings at once and
// then every cs_cadence_poller.refresh_seconds, until ctx ends.
func (p *poller) refreshLoop(ctx context.Context) {
	interval := time.Duration(max(1, p.cfg.CSCadencePoller.RefreshSeconds)) * time.Second
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := p.refreshBindings(ctx); err != nil {
			p.logger.Warn(ctx, "binding refresh failed: "+err.Error())
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// refreshBindings starts the poll loops of the enabled bindings that have
// none and stops those of the bindings that are gone or disabled.
func (p *poller) refreshBindings(ctx context.Context) error {
	bindings, err := p.store.ListAllWorkerBindings(ctx)
	if err != nil {
		return err
	}
	desired := make(map[string]domain.WorkerBinding)
	for _, b := range bindings {
		if b.Enabled {
			desired[bindingKey(b)] = b
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	for key, cancel := range p.running {
		if _, ok := desired[key]; !ok {
			cancel()
			delete(p.running, key)
			delete(p.bindingSems, key)
		}
	}
	for key, binding := range desired {
		if _, ok := p.running[key]; ok {
			continue
		}
		pollCtx, cancel := context.WithCancel(ctx)
		p.running[key] = cancel
		sem := make(chan struct{}, max(1, binding.Limits.MaxInflightTasks))
		p.bindingSems[key] = sem
		p.startPollLoops(pollCtx, binding, sem)
	}
	return nil
}

// startPollLoops starts the pollers.activity poll loops of a binding. A
// workflow-kind binding (E8.01) polls decision tasks and runs the workflow
// executor inline; an activity-kind binding, the default, and any binding
// from before E8.01 with an empty Kind, polls activity tasks.
func (p *poller) startPollLoops(ctx context.Context, binding domain.WorkerBinding, sem chan struct{}) {
	loop := p.pollLoop
	if binding.Kind == domain.CadenceBindingKindWorkflow {
		loop = p.pollDecisionLoop
	}
	for range max(1, binding.Pollers.Activity) {
		go loop(ctx, binding, sem)
	}
}

// bindingKey identifies a binding among those of every tenant.
func bindingKey(b domain.WorkerBinding) string {
	return b.Tenant + ":" + b.Namespace + ":" + b.Name
}

// takeSlot takes a slot of a binding's semaphore before a poll, waiting
// while every slot is held. It reports false when ctx ended first.
func takeSlot(ctx context.Context, sem chan struct{}) bool {
	for {
		select {
		case <-ctx.Done():
			return false
		case sem <- struct{}{}:
			return true
		default:
			time.Sleep(slotWait)
		}
	}
}

// releaseSlot gives back a slot of a binding's semaphore.
func releaseSlot(sem chan struct{}) {
	select {
	case <-sem:
	default:
	}
}

const (
	// slotWait is how often a poll loop whose binding has no free slot
	// looks for one again.
	slotWait = 100 * time.Millisecond
	// pollRetryWait is how long a poll loop waits after a failed poll.
	pollRetryWait = 200 * time.Millisecond
)
