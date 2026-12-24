package invoker

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// job is an invocation on its way through the executor: what it runs, what
// is kept of it, and what the function is given.
type job struct {
	req    domain.InvocationRequest
	waits  bool
	target invocation.Target
	code   invocation.Code

	activation domain.Activation
	ttl        time.Duration
	sampling   sampling
	// recorded says that the sampling keeps a record of the activation.
	recorded bool
	// live is the run whose log is written live; nil for another.
	live *liveRun

	env    map[string]string
	egress *egress.Policy
}

// resolver reads what invocations name from the store, as the reading of the
// process says, and keeps the bundles it read.
func (e *Executor) resolver() *invocation.Resolver {
	if e.bundles == nil {
		return invocation.NewReadingResolver(e.store, nil, e.reading)
	}
	return invocation.NewReadingResolver(e.store, e.bundles, e.reading)
}

// recordTo returns the recorder of the activations.
func (e *Executor) recordTo() invocation.Recorder {
	if e.recorder != nil {
		return e.recorder
	}
	return invocation.NewDurableRecorder(e.store)
}

func (e *Executor) activationTTL() time.Duration {
	return time.Duration(e.cfg.CSControl.Limits.ActTTLSeconds) * time.Second
}

// admit takes a place in the invoker and in the tenant's share of it, and
// counts a refusal by the limit that refused.
func (e *Executor) admit(ctx context.Context, req domain.InvocationRequest) (release func(), err error) {
	release, err = e.gate.Admit(ctx, req)
	if code := errorCode(err); code == cserrors.CSConcurrencyLimit {
		e.metrics.Refused("invoker")
	} else if code == cserrors.CSTenantInflightLim {
		e.metrics.Refused("tenant")
		if e.logger != nil {
			e.logger.Warn(ctx, "tenant inflight rejection tenant="+req.Tenant+" trigger="+req.Trigger.Type)
		}
	}
	return release, err
}

// finished answers an invocation whose activation already finished with
// what was stored. done is false when it has yet to run. The activation that
// a caller who waits was given a moment ago is not looked for: nothing can
// have recorded it. Every other one may be on record: the retry of a call
// with an Idempotency-Key, work that a queue delivers again, a Cadence
// activity.
func (e *Executor) finished(ctx context.Context, req domain.InvocationRequest) (result domain.InvocationResult, done bool, err error) {
	if req.NewActivation && req.CallerWaits() {
		return domain.InvocationResult{}, false, nil
	}
	var (
		finished bool
		existing domain.Activation
	)
	ctx, read := e.tracing.Span(ctx, "cs.read.activation")
	err = e.reading.Budget.Read(ctx, func(ctx context.Context) (err error) {
		finished, existing, err = e.store.IsActivationTerminal(ctx, req.Tenant, req.ActivationID)
		return err
	})
	read(err)
	if err != nil || !finished {
		return domain.InvocationResult{}, false, err
	}
	return invocation.Stored(req, existing), true, nil
}

// resolve finds the live function, the version and the checked code that
// the invocation runs, in the stages resolve and code. An invocation whose
// activation finished already is answered with what was stored: done.
func (e *Executor) resolve(ctx context.Context, inv *observability.Invocation, req domain.InvocationRequest) (j *job, stored domain.InvocationResult, done bool, err error) {
	resolveCtx, resolved := inv.Stage(ctx, observability.StageResolve)
	resolver := e.resolver()
	var target invocation.Target
	stored, done, err = e.finished(resolveCtx, req)
	if !done && err == nil {
		target, err = resolver.Resolve(resolveCtx, req)
	}
	resolved(err)
	if done || err != nil {
		return nil, stored, done, err
	}
	req.Ref.Version = target.Version.Version
	codeCtx, checked := inv.Stage(ctx, observability.StageCode)
	code, err := resolver.Code(codeCtx, target)
	checked(err)
	if err != nil {
		return nil, domain.InvocationResult{}, false, err
	}
	return &job{req: req, waits: req.CallerWaits(), target: target, code: code, ttl: e.activationTTL()}, domain.InvocationResult{}, false, nil
}

// enterVersion takes a max_concurrency place of the version. Work from a
// queue gets its whole timeout from the moment it has one, however long it
// waited.
func (e *Executor) enterVersion(ctx context.Context, j *job) (leave func(), err error) {
	leave, err = e.gate.EnterVersion(ctx, j.req, j.target.Version.Config.MaxConcurrency)
	if err != nil {
		if errorCode(err) == cserrors.CSConcurrencyLimit {
			e.metrics.Refused("function")
		}
		return nil, err
	}
	if !j.waits {
		j.req.DeadlineMS = e.clock().Add(j.target.Timeout()).UnixMilli()
	}
	return leave, nil
}

// begin starts the activation: where it stands in its tree, what its
// sampling keeps, and for queued work its record, so that a second delivery
// finds it. done is true when another delivery finished the activation
// meanwhile; the result is then the stored one.
func (e *Executor) begin(ctx context.Context, j *job) (stored domain.InvocationResult, done bool, err error) {
	j.activation = invocation.Running(j.req, e.clock().UnixMilli())
	invocation.Lineage(ctx, e.store, &j.activation)
	j.sampling = e.startSampling(j.req, j.target.Version.Config)
	j.activation.SamplingDecision = j.sampling.initial.Reason
	j.recorded = j.sampling.initial.PersistFull || j.sampling.initial.Skeleton
	if j.recorded && !j.waits {
		started, err := e.recordTo().Start(ctx, j.activation, j.ttl)
		if err != nil {
			return domain.InvocationResult{}, false, err
		}
		if !started {
			existing, err := e.store.GetActivation(ctx, j.req.Tenant, j.req.ActivationID)
			if err != nil {
				return domain.InvocationResult{}, false, err
			}
			return invocation.Stored(j.req, existing), true, nil
		}
	}
	if parent := j.activation.ParentActivationID; parent != "" {
		// The tree is for observability: a link that cannot be written does
		// not fail the invocation.
		if err := e.store.AppendActivationChild(ctx, j.activation.Tenant, parent, j.activation.ActivationID, j.ttl); err != nil && e.logger != nil {
			e.logger.Warn(ctx, "failed to append activation child: "+err.Error())
		}
	}
	return domain.InvocationResult{}, false, nil
}

// prepare gives the function what it runs with: its secrets, resolved after
// the bundle was verified and before user code runs, and the tenant's egress
// policy.
func (e *Executor) prepare(ctx context.Context, j *job) error {
	env, err := e.resolveSecrets(ctx, j.req, j.target.Version.Config.Secrets)
	if err != nil {
		return err
	}
	j.env = env
	j.egress = e.loadEgressPolicy(ctx, j.req.Tenant)
	return nil
}

// functionContext is the context the function runs in. It carries the
// activation, which cs.http.fetch passes to the gateway's hosts as
// X-CS-Parent-Activation, and to no other host.
func (e *Executor) functionContext(ctx context.Context, j *job) context.Context {
	return observability.WithParentHosts(observability.WithParent(ctx, j.activation.ActivationID), e.cfg.CSInvokerPool.ParentActivationHosts)
}

// record measures the run, keeps what its sampling keeps, and answers the
// caller once the record is durable, so that what it was told can be read
// back; or, when the record may be written later (invocation.Deferrable),
// once the recorder holds it.
func (e *Executor) record(ctx context.Context, j *job, out runtime.ExecutionOutput) (domain.InvocationResult, error) {
	// What the function logged, or failed with, does not give its secrets
	// away to whoever may read its activations.
	redactSecrets(&out, j.env)
	e.metrics.Invocation(j.req.Tenant, j.req.Namespace, j.req.Ref.Function, j.req.Trigger.Type, out.Runtime, out.Status, ranFor(out))
	if j.code.Cold {
		e.metrics.ColdStart(out.Runtime)
	}
	e.code.count(out.Timing)
	if out.Truncated && e.logger != nil {
		e.logger.Warn(ctx, "activation truncated tenant="+j.req.Tenant+" activation_id="+j.req.ActivationID+" code="+string(cserrors.CSResultTooLarge))
	}
	output := outputOf(out).Marked()
	keep := j.sampling.keep(output)
	if invocation.LiveLogged(j.target.Version.Config, j.recorded) {
		keep = invocation.KeepLive(keep)
	}
	if j.recorded {
		terminal, logs := invocation.Finished(j.activation, output, keep, e.clock().UnixMilli())
		rec := invocation.Record{
			Activation: terminal, Logs: logs, TTL: j.ttl, Started: !j.waits,
			Deferred: invocation.Deferrable(j.req, j.target.Version.Config),
			Written:  e.dropLiveLog(ctx, j),
		}
		if err := e.recordTo().Finish(ctx, rec); err != nil {
			return domain.InvocationResult{}, err
		}
		e.finishedActivation(j.req.Tenant, j.req.ActivationID)
	}
	return invocation.Answer(j.req, output), nil
}

// ranFor is how long the function ran in its runtime: as the runtime measured
// it, or, from a process that was ended, as the invoker did.
func ranFor(out runtime.ExecutionOutput) time.Duration {
	if out.Timing.Ran > 0 {
		return out.Timing.Ran
	}
	return time.Duration(out.DurationMS) * time.Millisecond
}

// outputOf is what the invoker received from a runtime.
func outputOf(out runtime.ExecutionOutput) invocation.Output {
	return invocation.Output{
		Status: out.Status, DurationMS: out.DurationMS, Result: out.Result, Error: out.Error,
		Logs: out.Logs, Truncated: out.Truncated,
	}
}

// errorCode returns the code of a Sous error, or "".
func errorCode(err error) cserrors.Code {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		return csErr.Code
	}
	return ""
}
