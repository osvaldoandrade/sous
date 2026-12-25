package poller

import (
	"context"
	"fmt"
	"reflect"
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

// runningBinding is a binding whose poll loops run: the settings they run
// with, how to stop them, and the semaphore that bounds the binding's
// activities in flight.
type runningBinding struct {
	binding domain.WorkerBinding
	cancel  context.CancelFunc
	sem     chan struct{}
}

// refreshBindings reconciles the poll loops with the stored bindings: it
// starts those of the enabled bindings that have none, restarts with their
// new settings those of the bindings that changed, and stops those of the
// bindings that are gone or disabled. A binding whose tenant does not own its
// domain is left out like a disabled one: no task of it is taken. Activities
// already accepted are not affected; they answer Cadence on their own.
func (p *poller) refreshBindings(ctx context.Context) error {
	bindings, err := p.store.ListAllWorkerBindings(ctx)
	if err != nil {
		return err
	}
	desired := make(map[string]domain.WorkerBinding)
	unowned := make(map[string]domain.WorkerBinding)
	for _, b := range bindings {
		switch {
		case !b.Enabled:
		case !p.domains.Owns(b.Tenant, b.Domain):
			unowned[bindingKey(b)] = b
		default:
			desired[bindingKey(b)] = b
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.leaveOut(ctx, unowned)
	for key, run := range p.running {
		binding, ok := desired[key]
		switch {
		case !ok:
			run.cancel()
			delete(p.running, key)
		case !reflect.DeepEqual(binding, run.binding):
			run.cancel()
			p.running[key] = p.startBinding(ctx, binding, run.sem)
		}
	}
	for key, binding := range desired {
		if _, ok := p.running[key]; !ok {
			p.running[key] = p.startBinding(ctx, binding, nil)
		}
	}
	return nil
}

// leaveOut takes note of the enabled bindings that a refresh leaves out
// because their tenant does not own their domain, and counts them in
// cs_cadence_bindings_unowned. It logs a binding when it is first left out,
// not at every refresh: again only for another domain, or after a refresh
// that did not leave it out. The caller holds mu.
func (p *poller) leaveOut(ctx context.Context, unowned map[string]domain.WorkerBinding) {
	noted := make(map[string]string, len(unowned))
	for key, b := range unowned {
		if was, seen := p.unowned[key]; !seen || was != b.Domain {
			p.logger.Warn(ctx, fmt.Sprintf("worker binding %s/%s/%s is not polled: its tenant does not own the Cadence domain %q (cs_cadence_poller.tenant_domains)",
				b.Tenant, b.Namespace, b.Name, b.Domain))
		}
		noted[key] = b.Domain
	}
	p.unowned = noted
	p.metrics.UnownedBindings(len(noted))
}

// startBinding starts the poll loops of a binding. A binding restarted with
// the same limit of activities in flight keeps its semaphore, previous, so
// that the activities it accepted before still count against the limit.
func (p *poller) startBinding(ctx context.Context, binding domain.WorkerBinding, previous chan struct{}) *runningBinding {
	sem := previous
	if size := max(1, binding.Limits.MaxInflightTasks); sem == nil || cap(sem) != size {
		sem = make(chan struct{}, size)
	}
	pollCtx, cancel := context.WithCancel(ctx)
	p.startPollLoops(pollCtx, binding, sem)
	return &runningBinding{binding: binding, cancel: cancel, sem: sem}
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
		p.work.Go(func() { loop(ctx, binding, sem) })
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
