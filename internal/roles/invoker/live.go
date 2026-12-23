package invoker

import (
	"context"
	"crypto/rand"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/app/invocation/livelog"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// What the writers of live logs write to and report through.
var _ livelog.Metrics = (*observability.Metrics)(nil)

// startLiveLog starts the writer of the log of j while its function runs,
// when its version's log is live and its activation is recorded
// (invocation.LiveLogged). Otherwise it returns nil, a writer that does
// nothing, and the default path costs no more than that check.
func (e *Executor) startLiveLog(ctx context.Context, j *job) *livelog.Writer {
	if !invocation.LiveLogged(j.target.Version.Config, j.recorded) {
		return nil
	}
	target := livelog.Target{Tenant: j.req.Tenant, ActivationID: j.req.ActivationID, Run: rand.Text(), TTL: j.ttl}
	return livelog.Start(ctx, e.store, target, e.liveLogs)
}

// liveSink is what the runtime, or the process of the function, hands each
// line to: the writer, once the secrets of the version are taken out of the
// line, as they are of the log stored at the end (redactSecrets), so that a
// line read while the function runs is the line read afterwards. Nil for a
// nil writer.
func liveSink(w *livelog.Writer, secrets map[string]string) func(line string) {
	if w == nil {
		return nil
	}
	if len(secrets) == 0 {
		return w.Write
	}
	return func(line string) { w.Write(runtime.Redact(line, secrets)) }
}
