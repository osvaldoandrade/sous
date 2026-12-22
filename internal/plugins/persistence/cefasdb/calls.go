package cefasdb

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// call runs one request, creating the tables first if this process has not
// seen them yet. repeated reports that an earlier attempt went unanswered and
// may have taken effect.
func (c *client) call(ctx context.Context, do func(context.Context) error) (repeated bool, err error) {
	if err := c.ensureTables(ctx); err != nil {
		return false, err
	}
	return c.send(ctx, do)
}

// send runs one request with a token of the installation. It replaces a
// token that CefasDB refuses once, and repeats a transient failure after a
// growing wait, up to callAttempts times.
func (c *client) send(ctx context.Context, do func(context.Context) error) (repeated bool, err error) {
	backoff := minBackoff
	replaced := false
	for attempt := 1; ; {
		token, err := c.key.Token(ctx)
		if err != nil {
			return repeated, err
		}
		attemptCtx, cancel := context.WithTimeout(ctx, c.timeout)
		err = do(metadata.AppendToOutgoingContext(attemptCtx, "authorization", "Bearer "+token))
		cancel()
		if status.Code(err) == codes.Unauthenticated && !replaced && c.key.Replace(token) {
			replaced = true
			continue
		}
		if !transient(err) || attempt == callAttempts || ctx.Err() != nil {
			return repeated, err
		}
		repeated = true
		attempt++
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return repeated, err
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// transient reports whether the same call may succeed if repeated.
func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return true
	default:
		return false
	}
}

// conditionFailed tells a write condition that did not hold from the other
// failed preconditions, such as a node that does not lead its shard. CefasDB
// distinguishes them only in the message.
func conditionFailed(err error) bool {
	return status.Code(err) == codes.FailedPrecondition && strings.Contains(status.Convert(err).Message(), "condition failed")
}
