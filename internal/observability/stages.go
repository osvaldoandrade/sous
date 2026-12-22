package observability

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"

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
var stages = []string{StageAdmission, StageResolve, StageCode, StagePrepare, StageHandOver, StageCompile, StageExecute, StageRecord}

// newStageHistogram is cs_invocation_stage_seconds.
func newStageHistogram() *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "cs_invocation_stage_seconds",
		Help:    "How long the stages of invocations took, in seconds, by stage: admission, resolve, code, prepare, handover, compile, execute, record.",
		Buckets: durationBuckets,
	}, []string{"stage"})
}

// Stages measure where the time of the invocations of a process goes, stage
// by stage (cs_invocation_stage_seconds). A nil *Stages measures nothing.
type Stages struct {
	metrics *Metrics
}

// NewStages returns the stages of the invocations of a process, measured
// in metrics.
func NewStages(metrics *Metrics) *Stages {
	if metrics == nil {
		return nil
	}
	return &Stages{metrics: metrics}
}

// Invocation follows one invocation through its stages. A stage it enters
// more than once, as admission, counts once, with all its time. A nil
// *Invocation measures nothing.
type Invocation struct {
	stages *Stages
	took   [8]time.Duration
	seen   [8]bool
}

// Begin starts following the invocation req.
func (s *Stages) Begin(ctx context.Context, _ domain.InvocationRequest) (context.Context, *Invocation) {
	if s == nil {
		return ctx, nil
	}
	return ctx, &Invocation{stages: s}
}

// Stage starts stage. The returned function ends it, with the error the
// stage failed with, if any.
func (i *Invocation) Stage(ctx context.Context, stage string) (context.Context, func(error)) {
	if i == nil {
		return ctx, func(error) {}
	}
	began := time.Now()
	return ctx, func(error) { i.Add(stage, time.Since(began)) }
}

// Add adds took to the time of stage: time measured elsewhere, as the
// runtime measures what it compiled.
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

// End ends the invocation. Its stages go to the histogram.
func (i *Invocation) End() {
	if i == nil {
		return
	}
	for n, stage := range stages {
		if i.seen[n] {
			i.stages.metrics.stage(stage, i.took[n])
		}
	}
}
