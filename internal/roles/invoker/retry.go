package invoker

import (
	"encoding/json"
	"math/rand"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// maxRetryAttempts bounds how often work from a queue runs. Every run but
// the last uses up a delivery of the message, and codeQ dead-letters a
// message that was delivered too often (see the codeq driver).
const maxRetryAttempts = config.MaxRetryAttempts

// retryRand is the source of the jitter in the waits between attempts.
type retryRand interface {
	Float64() float64
}

type defaultRand struct{}

func (defaultRand) Float64() float64 { return rand.Float64() }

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

// triggerRetryPolicy returns the retry policy of an invocation: the one its
// trigger carries under trigger.source["retry_policy"], or fallback. A policy
// that cannot be read or is out of range counts as missing.
func triggerRetryPolicy(req domain.InvocationRequest, fallback domain.RetryPolicy) domain.RetryPolicy {
	policy := fallback
	if raw, ok := req.Trigger.Source["retry_policy"]; ok && raw != nil {
		// The value is a RetryPolicy or, after a trip through the queue, the
		// map it decoded to.
		var carried domain.RetryPolicy
		if buf, err := json.Marshal(raw); err == nil && json.Unmarshal(buf, &carried) == nil && carried.Validate() == nil {
			policy = carried
		}
	}
	policy = policy.Resolved()
	policy.MaxAttempts = min(policy.MaxAttempts, maxRetryAttempts)
	return policy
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

// computeBackoff returns how long to wait after the failed attempt:
// base_ms doubled per attempt, capped at max_ms, moved by up to jitter_pct
// percent either way.
func computeBackoff(p domain.RetryPolicy, attempt int, r retryRand) time.Duration {
	pp := p.Resolved()
	shift := min(max(attempt, 1)-1, 30)
	delay := pp.BaseMs * (int64(1) << uint(shift))
	if delay <= 0 || delay > pp.MaxMs {
		delay = pp.MaxMs
	}
	if pp.JitterPct > 0 && r != nil {
		frac := (r.Float64()*2 - 1) * float64(pp.JitterPct) / 100.0
		delay = min(max(int64(float64(delay)*(1+frac)), 0), pp.MaxMs)
	}
	return time.Duration(delay) * time.Millisecond
}

// attemptOf returns the invocation as its nth attempt runs it. The first
// attempt is the invocation itself; each later one has an activation of its
// own, whose ID follows from the first and the number, so that a message
// delivered again finds the attempts that already ran.
func attemptOf(req domain.InvocationRequest, n int) domain.InvocationRequest {
	source := make(map[string]any, len(req.Trigger.Source)+2)
	for k, v := range req.Trigger.Source {
		source[k] = v
	}
	source["attempt"] = n
	if n > 1 {
		source["retry_of"] = req.ActivationID
		req.ActivationID = uuid.NewSHA1(uuid.NameSpaceOID, []byte("attempt:"+req.ActivationID+":"+itoa(n))).String()
	}
	req.Trigger.Source = source
	return req
}

func isSuccessResult(r domain.InvocationResult) bool {
	return r.Status == "success" && (r.Error == nil || r.Error.Type == "")
}

// extractTerminalError names the failure of a result the way a retry policy
// lists it: the error type the runtime reported, or a code for the status.
func extractTerminalError(r domain.InvocationResult) (string, string) {
	if r.Error != nil && r.Error.Type != "" {
		return r.Error.Type, r.Error.Message
	}
	switch r.Status {
	case "timeout":
		return "CS_RUNTIME_TIMEOUT", "function timed out"
	case "error":
		return "CS_RUNTIME_EXCEPTION", "function returned a non-success status"
	}
	return "", ""
}
