package invoker

import (
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
)

// samplerCache memoises a Decider per normalized SamplingPolicy so that
// stateful samplers (HeadSampler, which holds rolling-minute counters)
// keep their state across activations that share a policy. The cache key
// is the policy's fields rendered into a stable string.
type samplerCache struct {
	mu sync.Mutex
	by map[string]observability.Decider
}

func newSamplerCache() *samplerCache {
	return &samplerCache{by: map[string]observability.Decider{}}
}

// deciderFor returns the Decider for the supplied policy; nil is the
// always-on one. An unknown or invalid policy falls back to the always-on
// decider so the invoker never silently drops traffic when the operator's
// config is broken.
func (c *samplerCache) deciderFor(sampling *domain.SamplingPolicy, clock func() time.Time) observability.Decider {
	policy, err := sampling.Normalize()
	if err != nil {
		policy = domain.DefaultSamplingPolicy()
	}
	key := samplerCacheKey(policy)
	c.mu.Lock()
	defer c.mu.Unlock()
	if d, ok := c.by[key]; ok {
		return d
	}
	d := observability.NewDecider(policy, clock)
	c.by[key] = d
	return d
}

// samplerCacheKey renders a SamplingPolicy into a stable cache key.
// Probability is bucketed to 6 decimal places so float jitter never
// fragments stateful samplers.
func samplerCacheKey(p domain.SamplingPolicy) string {
	tail := "0"
	if p.TailOnError {
		tail = "1"
	}
	return strings.Join([]string{
		p.Mode,
		strconv.Itoa(p.HeadPerMinute),
		tail,
		strconv.Itoa(p.TailOnSlowMs),
		strconv.Itoa(int(p.Probability * 1_000_000)),
	}, "|")
}

// samplingMetaFromRequest builds the observability.SamplingMeta the
// Decider expects from the in-flight invocation request.
func samplingMetaFromRequest(req domain.InvocationRequest) observability.SamplingMeta {
	return observability.SamplingMeta{
		Tenant:       req.Tenant,
		Namespace:    req.Namespace,
		Function:     req.Ref.Function,
		Version:      req.Ref.Version,
		ActivationID: req.ActivationID,
	}
}

// sampler returns the Decider for the supplied policy. It lazily
// constructs samplers per normalized policy so stateful samplers (head)
// keep their per-minute counters across invocations.
func (e *Executor) sampler(policy *domain.SamplingPolicy) observability.Decider {
	if e.samplers == nil {
		e.samplers = newSamplerCache()
	}
	return e.samplers.deciderFor(policy, e.clock)
}

// sampling is the sampling of one activation: the decider of its policy
// (invocation.SamplingPolicyOf: its trigger's, or else its version's) and
// what the decider said when the activation started. Head samplers decide
// then whether to record the activation at all; tail samplers may promote a
// skeleton to a full record once the outcome is known. See
// wiki/Operators-Observability.md.
type sampling struct {
	decider observability.Decider
	meta    observability.SamplingMeta
	initial observability.SamplingDecision
}

// startSampling starts the sampling of the activation of req, an invocation
// of a version whose configuration is cfg.
func (e *Executor) startSampling(req domain.InvocationRequest, cfg domain.VersionConfig) sampling {
	decider := e.sampler(invocation.SamplingPolicyOf(req, cfg))
	meta := samplingMetaFromRequest(req)
	return sampling{decider: decider, meta: meta, initial: decider.OnStart(meta)}
}

// keep asks the decider, now that the outcome is known, what to keep of the
// activation.
func (s sampling) keep(out invocation.Output) invocation.Keep {
	final := s.decider.OnComplete(s.meta, observability.SamplingOutcome{Status: out.Status, DurationMS: out.DurationMS}, s.initial)
	return invocation.Keep{Full: final.PersistFull, Logs: final.PersistLogs, Reason: final.Reason}
}
