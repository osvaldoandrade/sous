package observability

import (
	"context"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// The stages of an invocation, as cs_invocation_stage_seconds names them.
// They do not overlap: their times add up to about the time the invoker
// spent on the invocation.
const (
	// StageAdmission: waiting for a place in the invoker, in the tenant's
	// share of it and among the copies of the function (max_concurrency).
	StageAdmission = "admission"
	// StageResolve: finding what the invocation runs: the function, the
	// version an alias names and its record, from the caches or the
	// storage, and, for an invocation that may have run before, its record.
	StageResolve = "resolve"
	// StageCode: the bundle, from the cache or the storage, checked against
	// its digest and its signature.
	StageCode = "code"
	// StagePrepare: what comes before the function runs: the record of the
	// activation that queued work starts, its place in the tree of calls,
	// the secrets and the egress policy.
	StagePrepare = "prepare"
	// StageHandOver: taking a process for the function, handing it the
	// invocation and getting the outcome back: the time of the run in a
	// process of its own that its runtime did not spend.
	StageHandOver = "handover"
	// StageCompile: having the code compiled, or finding it compiled, in
	// the runtime.
	StageCompile = "compile"
	// StageExecute: the rest of the time of the runtime: running the
	// function.
	StageExecute = "execute"
	// StageRecord: making the outcome durable: writing the activation, or
	// handing it to the writer of the activations with durability async.
	StageRecord = "record"
)

// stages are the stages in their order.
var stages = [...]string{StageAdmission, StageResolve, StageCode, StagePrepare, StageHandOver, StageCompile, StageExecute, StageRecord}

// newStageHistogram is cs_invocation_stage_seconds.
func newStageHistogram() *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "cs_invocation_stage_seconds",
		Help:    "How long the stages of invocations took, in seconds, by stage: admission, resolve, code, prepare, handover, compile, execute, record.",
		Buckets: durationBuckets,
	}, []string{"stage"})
}

// Stages measure where the time of the invocations of a process goes, stage
// by stage: in cs_invocation_stage_seconds and, when the process traces, in
// a span for each invocation (cs.invocation) with a span for each of its
// stages (cs.admission, cs.resolve, and so on). A nil *Stages measures
// nothing.
type Stages struct {
	metrics *Metrics
	tracing *Tracing
}

// NewStages returns the stages of the invocations of a process, measured in
// metrics and traced with tracing. Without either it measures nothing.
func NewStages(metrics *Metrics, tracing *Tracing) *Stages {
	if metrics == nil && tracing == nil {
		return nil
	}
	return &Stages{metrics: metrics, tracing: tracing}
}

// Invocation follows one invocation through its stages. A stage it enters
// more than once, as admission, counts once in the histogram, with all its
// time, and has a span each time. A nil *Invocation measures nothing.
type Invocation struct {
	stages *Stages
	span   trace.Span
	took   [len(stages)]time.Duration
	seen   [len(stages)]bool
}

// Begin starts following the invocation req. The returned context carries
// its span, of which the spans of its stages, and whatever the function
// calls of the installation, are children. The span links to the one that
// LinkTo left in ctx, if any; those of the functions it calls do not.
func (s *Stages) Begin(ctx context.Context, req domain.InvocationRequest) (context.Context, *Invocation) {
	if s == nil {
		return ctx, nil
	}
	ctx, opts := takeLink(ctx)
	ctx, span := s.tracing.Start(ctx, "cs.invocation", append(opts, trace.WithAttributes(
		attribute.String("cs.tenant", req.Tenant),
		attribute.String("cs.namespace", req.Namespace),
		attribute.String("cs.function", req.Ref.Function),
		attribute.String("cs.ref", refOf(req.Ref)),
		attribute.String("cs.activation_id", req.ActivationID),
		attribute.String("cs.request_id", req.RequestID),
		attribute.String("cs.trigger", req.Trigger.Type),
	))...)
	return ctx, &Invocation{stages: s, span: span}
}

// refOf names what an invocation asked for: an alias, or a version.
func refOf(ref domain.Ref) string {
	if ref.Alias != "" {
		return ref.Alias
	}
	return strconv.FormatInt(ref.Version, 10)
}

// Stage starts stage: its time, and its span, a child of the one ctx
// carries. The returned function ends it, with the error the stage failed
// with, if any.
func (i *Invocation) Stage(ctx context.Context, stage string) (context.Context, func(error)) {
	if i == nil {
		return ctx, func(error) {}
	}
	began := time.Now()
	ctx, span := i.stages.tracing.Start(ctx, "cs."+stage)
	return ctx, func(err error) {
		i.Add(stage, time.Since(began))
		endSpan(span, err)
	}
}

// Span starts the span of stage alone, for a stage whose time is counted
// apart (Add), as the hand-over, which is the time of a run in a process
// that its runtime did not spend.
func (i *Invocation) Span(ctx context.Context, stage string) (context.Context, func(error)) {
	if i == nil {
		return ctx, func(error) {}
	}
	ctx, span := i.stages.tracing.Start(ctx, "cs."+stage)
	return ctx, func(err error) { endSpan(span, err) }
}

// Spent adds stage, measured elsewhere, as the runtime measures what it
// compiled: it began at start and took took. Its span is a child of the one
// ctx carries.
func (i *Invocation) Spent(ctx context.Context, stage string, start time.Time, took time.Duration) {
	if i == nil || took < 0 {
		return
	}
	i.Add(stage, took)
	_, span := i.stages.tracing.Start(ctx, "cs."+stage, trace.WithTimestamp(start))
	span.End(trace.WithTimestamp(start.Add(took)))
}

// Add adds took to the time of stage, with no span.
func (i *Invocation) Add(stage string, took time.Duration) {
	if i == nil || took < 0 {
		return
	}
	for n, name := range stages {
		if name == stage {
			i.took[n] += took
			i.seen[n] = true
			return
		}
	}
}

// Outcome says how the function ended: the runtime that ran it and its
// status.
func (i *Invocation) Outcome(runtime, status string) {
	if i == nil {
		return
	}
	i.span.SetAttributes(attribute.String("cs.runtime", runtime), attribute.String("cs.status", status))
	if status != "success" {
		i.span.SetStatus(codes.Error, status)
	}
}

// End ends the invocation, which failed with err before it had an outcome
// when err is not nil. Its stages go to the histogram, and its span ends.
func (i *Invocation) End(err error) {
	if i == nil {
		return
	}
	for n, stage := range stages {
		if i.seen[n] {
			i.stages.metrics.stage(stage, i.took[n])
		}
	}
	endSpan(i.span, err)
}
