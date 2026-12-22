package codeq

import (
	"context"
	"errors"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// retry repeats a call that is safe to repeat while codeQ is unreachable.
func (p *Provider) retry(ctx context.Context, call func() error) error {
	backoff := minBackoff
	for attempt := 1; ; attempt++ {
		err := call()
		if err == nil || !retryable(err) || attempt == callAttempts || ctx.Err() != nil {
			return err
		}
		pause(ctx, backoff)
		backoff *= 2
	}
}

// asCSError keeps an error that already carries a Sous code, such as a tenant
// without a credential, and gives any other the code of the operation.
func asCSError(err error, code cserrors.Code, message string) error {
	var cserr *cserrors.CSError
	if errors.As(err, &cserr) {
		return cserr
	}
	if retryable(err) {
		code = cserrors.CSCodeQUnavailable
	}
	return cserrors.Wrap(code, message, err)
}

// pause waits d, or until ctx ends.
func pause(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
