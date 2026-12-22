package invoker

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// invoker is the name the tests of this package know the Executor by.
type invoker = Executor

// handleInvocation runs one invocation as Invoke does and returns only
// whether it could run.
func (e *Executor) handleInvocation(ctx context.Context, _ messaging.Envelope, req domain.InvocationRequest) error {
	_, err := e.Invoke(ctx, req)
	return err
}

// executeOnce runs one invocation and returns its outcome.
func (e *Executor) executeOnce(ctx context.Context, _ messaging.Envelope, req domain.InvocationRequest) (domain.InvocationResult, error) {
	return e.Invoke(ctx, req)
}

// maxRetryAttempts bounds how often work from a queue runs.
const maxRetryAttempts = config.MaxRetryAttempts

// triggerRetryPolicy is the retry policy an executor whose default is
// fallback gives an invocation.
func triggerRetryPolicy(req domain.InvocationRequest, fallback domain.RetryPolicy) domain.RetryPolicy {
	return (&Executor{defaultRetryPolicy: fallback}).retryRules().PolicyOf(req)
}

// attemptOf is the invocation as the executor runs its nth attempt.
func attemptOf(req domain.InvocationRequest, n int) domain.InvocationRequest {
	return invocation.Attempt(req, n, namedID)
}

// computeBackoff is the wait after a failed attempt.
func computeBackoff(p domain.RetryPolicy, attempt int, r invocation.Rand) time.Duration {
	return invocation.Backoff(p, attempt, r)
}

// shareTenants gives each tenant capacity places of the bench's invoker, and
// returns the shares.
func (b *bench) shareTenants(capacity int) *invocation.TenantShares {
	b.shares = newTenantInflight(capacity)
	b.exec.gate = invocation.NewGate(b.exec.cfg.CSInvokerPool.Workers.MaxInflight, b.shares)
	return b.shares
}

// holdVersion takes a max_concurrency place of version 1 of a function of
// testTenant, until the returned function, which may be called more than
// once, gives it back.
func (b *bench) holdVersion(function string, maxConcurrency int) (free func()) {
	b.t.Helper()
	free, err := b.exec.gate.EnterVersion(context.Background(), domain.InvocationRequest{
		Tenant: testTenant, Namespace: "default", Ref: domain.Ref{Function: function, Version: 1},
	}, maxConcurrency)
	if err != nil {
		b.t.Fatal(err)
	}
	return free
}
