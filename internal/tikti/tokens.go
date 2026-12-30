package tikti

import (
	"context"
	"errors"
	"sync"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Tokens keeps the access token that Issue gets, and gets the next one
// before it expires, while calls go on using it. They depend on Tikti only
// when there is no valid token.
type Tokens struct {
	Now func() time.Time
	// Issue gets a new token and says how long it is valid.
	Issue func(ctx context.Context) (token string, lifetime time.Duration, err error)

	mu        sync.Mutex
	token     string
	issuedAt  time.Time
	refreshAt time.Time
	expiresAt time.Time
	// request is the token request under way, shared by all who wait for it.
	request *tokenRequest
	// Until waitUntil no token is asked for, and calls without one fail with
	// failure: Tikti said how long to wait.
	waitUntil time.Time
	failure   error
}

type tokenRequest struct {
	done  chan struct{}
	token string
	err   error
}

// waiter is an error of Tikti that says how long to wait before the next
// request.
type waiter interface{ Wait() time.Duration }

// Token returns an access token that has not expired.
func (k *Tokens) Token(ctx context.Context) (string, error) {
	k.mu.Lock()
	now := k.Now()
	token := k.token
	if token != "" && !now.Before(k.expiresAt) {
		token = ""
	}
	if token != "" && now.Before(k.refreshAt) {
		k.mu.Unlock()
		return token, nil
	}
	if token == "" && k.failure != nil && now.Before(k.waitUntil) {
		err := k.failure
		k.mu.Unlock()
		return "", err
	}
	request := k.request
	if request == nil {
		request = &tokenRequest{done: make(chan struct{})}
		k.request = request
		// Others may wait for the same token, so it is not bound to the
		// call that happens to ask first.
		go k.renew(context.WithoutCancel(ctx), request)
	}
	k.mu.Unlock()
	if token != "" {
		return token, nil
	}
	select {
	case <-request.done:
		return request.token, request.err
	case <-ctx.Done():
		return "", cserrors.Wrap(cserrors.CSIdentityUnavailable, "wait for an access token from Tikti", ctx.Err())
	}
}

func (k *Tokens) renew(ctx context.Context, request *tokenRequest) {
	ctx, cancel := context.WithTimeout(ctx, tokenRequestTimeout)
	defer cancel()
	token, lifetime, err := k.Issue(ctx)
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.Now()
	if err == nil {
		k.token = token
		k.issuedAt = now
		k.refreshAt = now.Add(lifetime * 4 / 5)
		k.expiresAt = now.Add(lifetime)
		k.failure = nil
	} else {
		pause := renewalPause
		var asked waiter
		if errors.As(err, &asked) {
			pause = max(pause, asked.Wait())
			k.waitUntil, k.failure = now.Add(pause), err
		}
		k.refreshAt = now.Add(pause)
	}
	request.token, request.err = token, err
	k.request = nil
	close(request.done)
}

// Replace reports whether a call that was refused with this token is worth
// repeating with another one: a token that a concurrent call already fetched,
// or a new one when the refused token is old enough.
func (k *Tokens) Replace(refused string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.token != refused {
		return true
	}
	if k.Now().Sub(k.issuedAt) < minTokenAge {
		return false
	}
	k.token = ""
	return true
}

// Forget drops the token, so that the next call gets a new one: what the
// token has to say changed.
func (k *Tokens) Forget() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.token = ""
}
