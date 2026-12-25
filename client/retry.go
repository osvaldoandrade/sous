package client

import (
	"context"
	"net/http"
	"time"
)

// The defaults of RetryPolicy.
const (
	DefaultMaxAttempts = 3
	DefaultBaseDelay   = 200 * time.Millisecond
	DefaultMaxDelay    = 30 * time.Second
)

// RetryPolicy says when and how often a call is repeated. Its zero value is
// the default policy: 3 attempts in all.
//
// A call is repeated only when repeating it cannot do the work twice: a call
// that carries an Idempotency-Key, whatever its method; a GET, PUT or DELETE
// of the control plane; and a GET or HEAD through the gateway, whose other
// methods reach a function that may not be idempotent. SigningKeys.Rotate is
// never repeated.
//
// A call is repeated after an attempt that got no complete answer, a network
// failure before any answer or a body that broke off while it was read, and
// after an answer 429 or 503, which say that nothing ran; through the
// gateway, only when that answer is the gateway's own error, not the
// function's (see InvocationsService.HTTP). It waits for the Retry-After of
// the answer when there is one, and otherwise for an exponential backoff with
// jitter. It is never repeated after 500 or 504: 504 means that the function
// itself ran out of time. Nor is it after an answer longer than the client
// reads (ErrAnswerTooLarge): the same request would get it again.
type RetryPolicy struct {
	// MaxAttempts is the most attempts of a call, the first included: 3 when
	// 0. 1 turns retries off.
	MaxAttempts int
	// BaseDelay is the backoff before the second attempt, which doubles for
	// each attempt after it: 200ms when 0.
	BaseDelay time.Duration
	// MaxDelay is the longest wait between two attempts: 30s when 0. An
	// answer whose Retry-After asks for a longer wait is returned to the
	// caller, with its RetryAfter, instead of being waited for.
	MaxDelay time.Duration
}

func (p RetryPolicy) attempts() int {
	if p.MaxAttempts <= 0 {
		return DefaultMaxAttempts
	}
	return p.MaxAttempts
}

func (p RetryPolicy) maxDelay() time.Duration {
	if p.MaxDelay <= 0 {
		return DefaultMaxDelay
	}
	return p.MaxDelay
}

// backoff is the wait before attempt n+1 after n attempts: half of the
// exponential delay, plus a random part of the other half.
func (p RetryPolicy) backoff(n int, jitter func(int64) int64) time.Duration {
	base := p.BaseDelay
	if base <= 0 {
		base = DefaultBaseDelay
	}
	ceiling := p.maxDelay()
	d := base
	for i := 1; i < n && d < ceiling; i++ {
		d *= 2
	}
	d = min(d, ceiling)
	half := d / 2
	if half <= 0 {
		return d
	}
	return half + time.Duration(jitter(int64(half)+1))
}

// repeatable reports whether a call can be sent again without doing its work
// twice: it carries an Idempotency-Key, or its method is one whose
// repetition is harmless. Through the gateway, web, those are GET and HEAD
// alone: a PUT or a DELETE reaches a function, which may not be idempotent.
func repeatable(method, idempotencyKey string, web bool) bool {
	if idempotencyKey != "" {
		return true
	}
	switch method {
	case http.MethodGet:
		return true
	case http.MethodHead:
		return web
	case http.MethodPut, http.MethodDelete:
		return !web
	}
	return false
}

// transient reports whether an answer says that nothing ran and that the
// call may be repeated.
func transient(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable
}

// sleep waits for d or until ctx ends, whichever comes first.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// fitsDeadline reports whether a wait of d ends before the deadline of ctx.
func fitsDeadline(ctx context.Context, now time.Time, d time.Duration) bool {
	deadline, ok := ctx.Deadline()
	return !ok || now.Add(d).Before(deadline)
}
