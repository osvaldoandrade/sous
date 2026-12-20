package invoker

import (
	"math/rand/v2"
	"sync/atomic"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// defaultRand is the source of the jitter in the waits between attempts.
type defaultRand struct{}

// Float64 returns a number in [0, 1). The jitter spreads retries in time;
// nothing depends on it being unpredictable.
func (defaultRand) Float64() float64 { return rand.Float64() } //nolint:gosec // jitter of a retry wait, not a secret

// retryMetrics counts the attempts that will be repeated, the invocations
// that succeeded after a failed attempt, and the ones that ended dead-lettered.
type retryMetrics struct {
	retry        atomic.Uint64
	retrySuccess atomic.Uint64
	dlq          atomic.Uint64
}

func (m *retryMetrics) incRetry()        { m.retry.Add(1) }
func (m *retryMetrics) incRetrySuccess() { m.retrySuccess.Add(1) }
func (m *retryMetrics) incDLQ()          { m.dlq.Add(1) }

// RetryStats is a snapshot of the running counters.
type RetryStats struct {
	Retry        uint64
	RetrySuccess uint64
	DLQ          uint64
}

func (m *retryMetrics) snapshot() RetryStats {
	return RetryStats{Retry: m.retry.Load(), RetrySuccess: m.retrySuccess.Load(), DLQ: m.dlq.Load()}
}

// retryRules are the rules of retry of this invoker: its default policy, and
// no more attempts than the queue delivers a message.
func (e *Executor) retryRules() invocation.RetryRules {
	return invocation.RetryRules{Default: e.defaultRetryPolicy, MaxAttempts: config.MaxRetryAttempts}
}

// defaultRetryPolicyFromConfig reads cs_invoker_pool.retry. Missing fields
// take the platform default.
func defaultRetryPolicyFromConfig(cfg config.Config) domain.RetryPolicy {
	r := cfg.CSInvokerPool.Retry
	return domain.RetryPolicy{
		MaxAttempts:     r.MaxAttempts,
		BaseMs:          r.BaseMs,
		MaxMs:           r.MaxMs,
		JitterPct:       r.JitterPct,
		RetryableErrors: r.RetryableErrors,
		DLQTopic:        r.DLQTopic,
	}.Resolved()
}

// namedID is the UUID that a name stands for: the same name gives the same
// ID, in every process and every release.
func namedID(name string) string {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(name)).String()
}
