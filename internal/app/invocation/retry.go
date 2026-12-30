package invocation

import (
	"encoding/json"
	"strconv"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Rand is the source of the jitter in the waits between attempts.
type Rand interface {
	Float64() float64
}

// RetryRules decide how often work that nobody waits for runs.
type RetryRules struct {
	// Default is the policy of work that carries none of its own.
	Default domain.RetryPolicy
	// MaxAttempts bounds how often work runs, whatever its policy: every
	// run but the last uses up a delivery of the message, and the queue
	// dead-letters a message that was delivered too often.
	MaxAttempts int
}

// PolicyOf returns the retry policy of an invocation: the one its trigger
// carries under trigger.source["retry_policy"], or the default. A policy
// that cannot be read or is out of range counts as missing.
func (r RetryRules) PolicyOf(req domain.InvocationRequest) domain.RetryPolicy {
	policy := r.Default
	if raw, ok := req.Trigger.Source["retry_policy"]; ok && raw != nil {
		// The value is a RetryPolicy or, after a trip through the queue, the
		// map it decoded to.
		var carried domain.RetryPolicy
		if buf, err := json.Marshal(raw); err == nil && json.Unmarshal(buf, &carried) == nil && carried.Validate() == nil {
			policy = carried
		}
	}
	policy = policy.Resolved()
	policy.MaxAttempts = min(policy.MaxAttempts, r.MaxAttempts)
	return policy
}

// Backoff returns how long to wait after the failed attempt: base_ms doubled
// per attempt, capped at max_ms, moved by up to jitter_pct percent either
// way. Without r there is no jitter.
func Backoff(p domain.RetryPolicy, attempt int, r Rand) time.Duration {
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

// Work from the installation's queues that finds no room goes back to its
// queue: for a second at first, twice as long every time it goes back, up to
// five minutes, give or take a fifth, so that work that went back together
// does not come back together. The queue does not count such a return as a
// delivery of the message, but it bounds how often a message may come back
// uncounted (codeQ: a thousand times unless the task says otherwise); the
// waits grow so that a message can wait for room for days within that bound.
var roomWait = domain.RetryPolicy{BaseMs: 1000, MaxMs: 300_000, JitterPct: 20}

// RoomWait returns how long work that found no room for the nth time stays
// on its queue.
func RoomWait(n int, r Rand) time.Duration { return Backoff(roomWait, n, r) }

// Work whose consumer serves it alone, as the consumers of a subscription
// do, waits for room in its consumer, and looks again after waits that
// double from RoomPollMin up to RoomPollMax.
const (
	RoomPollMin = 50 * time.Millisecond
	RoomPollMax = time.Second
)

// Attempt returns the invocation as its nth attempt runs it. The first
// attempt is the invocation itself; each later one has an activation of its
// own, whose ID named derives from the first and the number, so that a
// message delivered again finds the attempts that already ran.
func Attempt(req domain.InvocationRequest, n int, named func(name string) string) domain.InvocationRequest {
	source := make(map[string]any, len(req.Trigger.Source)+2)
	for k, v := range req.Trigger.Source {
		source[k] = v
	}
	source["attempt"] = n
	if n > 1 {
		source["retry_of"] = req.ActivationID
		req.ActivationID = named("attempt:" + req.ActivationID + ":" + strconv.Itoa(n))
	}
	req.Trigger.Source = source
	return req
}

// Succeeded reports whether the function answered without failing.
func Succeeded(r domain.InvocationResult) bool {
	return r.Status == "success" && (r.Error == nil || r.Error.Type == "")
}

// Failure names the failure of a result the way a retry policy lists it:
// the code the function chose for it, or else the error type the runtime
// reported, or else a code for the status. It also returns what the
// failure says.
func Failure(r domain.InvocationResult) (code, message string) {
	if r.Error != nil && r.Error.Code != "" {
		return r.Error.Code, r.Error.Message
	}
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

// Repeats reports whether the policy runs the work again after this failed
// attempt.
//
// A function that said whether its failure may be repeated is taken at its
// word within the policy: a failure it called not retryable never runs
// again, and one it called retryable runs again while the trigger is one
// the platform retries and the policy has attempts left. Otherwise the
// policy decides by the names of the failure: the code the function chose,
// the error type the runtime reported, such as "Exception", or the code of
// its status, such as CS_RUNTIME_TIMEOUT.
func Repeats(policy domain.RetryPolicy, trigger string, result domain.InvocationResult, attempt int) bool {
	if result.Error != nil && result.Error.Retryable != nil {
		return *result.Error.Retryable && domain.IsRetryableTrigger(trigger) && attempt < policy.Resolved().MaxAttempts
	}
	names := []string{}
	if result.Error != nil && result.Error.Code != "" {
		names = append(names, result.Error.Code)
	}
	if result.Error != nil && result.Error.Type != "" {
		names = append(names, result.Error.Type)
	}
	switch result.Status {
	case "timeout":
		names = append(names, "CS_RUNTIME_TIMEOUT")
	case "error":
		names = append(names, "CS_RUNTIME_EXCEPTION")
	}
	for _, name := range names {
		if policy.ShouldRetry(trigger, name, attempt) {
			return true
		}
	}
	return false
}
