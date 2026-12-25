package invoker

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/hostservices"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/worker"
)

// maxTimeoutMS is the longest a function may run. A version always has a
// timeout of its own; this is the deadline of an invocation whose version
// has none on record.
const maxTimeoutMS = 900_000

// run executes the function: in a process of its own, or inside the invoker
// when the installation is set up so. An error means the function did not
// run. Where its time went are stages of inv (timeRun). logs, when set, is
// handed each line the function logs as it logs it (liveSink).
func (e *Executor) run(ctx context.Context, inv *observability.Invocation, bundleBytes []byte, req domain.InvocationRequest, meta domain.Version, env map[string]string, policy *egress.Policy, logs func(string)) (out runtime.ExecutionOutput, err error) {
	version := meta.Config
	began := time.Now()
	if e.workers != nil {
		deadline := time.UnixMilli(req.DeadlineMS)
		if req.DeadlineMS <= 0 {
			deadline = e.clock().Add(time.Duration(cmp.Or(version.TimeoutMS, maxTimeoutMS)) * time.Millisecond)
		}
		ctx, handedOver := inv.Span(ctx, observability.StageHandOver)
		out, err := e.workers.Execute(ctx, worker.Job{
			// A process runs one version of one function of one tenant,
			// and nothing else as long as it lives.
			Function: strings.Join([]string{req.Tenant, req.Namespace, req.Ref.Function, strconv.FormatInt(req.Ref.Version, 10), meta.SHA256}, "\x00"),
			Bundle:   bundleBytes, Request: req, Env: env, Egress: policy,
			// What the function may ask of the platform: the manifest of the
			// bundle resolved here, whose digest the version records, and
			// which the host in the process enforces too. The pool checks
			// every call of the process against it.
			Capabilities: e.bundles.capabilitiesOf(meta.SHA256, bundleBytes),
			MemoryMB:     version.MemoryMB, Deadline: deadline,
			Trace: e.tracing.Carry(ctx),
			Log:   logs,
		})
		handedOver(err)
		if err != nil {
			return out, cserrors.Wrap(cserrors.CSInvokerUnavailable, "the invoker could not give the invocation to a process", err)
		}
		timeRun(ctx, inv, out.Timing, began, time.Since(began), true)
		return out, nil
	}
	fnCtx := runtime.WithEnv(ctx, env)
	fnCtx = runtime.WithEgressMatcher(fnCtx, hostservices.EgressMatcher(policy))
	fnCtx = runtime.WithLimits(fnCtx, runtime.Limits{MemoryMB: version.MemoryMB})
	// Also when logs is nil: a function that another runs here does not
	// hand its lines to the writer of its caller.
	fnCtx = runtime.WithLogSink(fnCtx, logs)
	out = e.safeExecute(fnCtx, bundleBytes, req)
	timeRun(ctx, inv, out.Timing, began, time.Since(began), false)
	return out, nil
}

// timeRun adds the stages of a run that began at began and took took, as
// its runtime reports them: compile, when the runtime compiles code, and
// execute, with spans that are children of the one ctx carries; and, for a
// run in a process of its own (apart), the rest as the hand-over. A run
// whose runtime reported nothing, as a process that was ended, is all
// execute. The span of compile is drawn where the runtime began, before
// execute: the runtime does not say when it compiled.
func timeRun(ctx context.Context, inv *observability.Invocation, t runtime.Timing, began time.Time, took time.Duration, apart bool) {
	if t.Ran <= 0 {
		inv.Spent(ctx, observability.StageExecute, began, took)
		return
	}
	start := t.Started
	if start.IsZero() {
		start = began
	}
	if t.CodeHits+t.CodeMisses > 0 {
		inv.Spent(ctx, observability.StageCompile, start, t.Compile)
	}
	inv.Spent(ctx, observability.StageExecute, start.Add(t.Compile), t.Ran-t.Compile)
	if apart {
		inv.Add(observability.StageHandOver, max(took-t.Ran, 0))
	}
}

// safeExecute runs the function and turns a panic of the runtime into a
// failed invocation: one function must not take down the invoker and every
// tenant's work with it.
func (e *Executor) safeExecute(ctx context.Context, bundleBytes []byte, req domain.InvocationRequest) (out runtime.ExecutionOutput) {
	defer func() {
		if rec := recover(); rec != nil {
			if e.logger != nil {
				e.logger.Warn(ctx, fmt.Sprintf("runtime panic activation=%s tenant=%s: %v", req.ActivationID, req.Tenant, rec))
			}
			out = runtime.ExecutionOutput{
				Status:       "error",
				Error:        &domain.InvocationError{Type: "RuntimePanic", Message: "the runtime failed while executing the function"},
				ResolvedCode: cserrors.CSRuntimeException,
			}
		}
	}()
	return e.runner.Execute(ctx, bundleBytes, req)
}

// runtimeOfBundle reads the runtime a bundle is for from its manifest, and
// answers "unknown" for a bundle without one that can be read.
func runtimeOfBundle(raw []byte) string {
	manifest, ok := manifestOfBundle(raw)
	if !ok {
		return "unknown"
	}
	return domain.NormalizeRuntime(manifest.Runtime)
}

// capabilitiesOfBundle are the capabilities of the manifest of a bundle:
// none, which grant nothing, for a bundle without one that can be read.
func capabilitiesOfBundle(raw []byte) domain.ManifestCapabilities {
	manifest, _ := manifestOfBundle(raw)
	return manifest.Capabilities
}

// manifestOfBundle reads the manifest of a bundle, and reports whether it
// has one that can be read.
func manifestOfBundle(raw []byte) (domain.Manifest, bool) {
	reader := tar.NewReader(bytes.NewReader(raw))
	for {
		header, err := reader.Next()
		if err != nil {
			return domain.Manifest{}, false
		}
		if header.Name != "manifest.json" {
			continue
		}
		content, err := io.ReadAll(io.LimitReader(reader, 1<<20))
		if err != nil {
			return domain.Manifest{}, false
		}
		manifest, err := domain.ParseManifest(content)
		if err != nil {
			return domain.Manifest{}, false
		}
		return manifest, true
	}
}

// redactSecrets removes the values of the function's secrets from its log
// and from its error. A function sees its secrets in the clear and may print
// them, by mistake or in a stack trace; whoever may read the activation is
// not for that reason entitled to them. The result of the function is its
// answer to its caller and is left alone. The runtime that knows the
// secrets has taken them out already, before it cut anything to its limits;
// this is the same again on the outcome as the invoker received it.
func redactSecrets(out *runtime.ExecutionOutput, secrets map[string]string) {
	if len(secrets) == 0 {
		return
	}
	for i, line := range out.Logs {
		out.Logs[i] = runtime.Redact(line, secrets)
	}
	if out.Error != nil {
		redacted := *out.Error
		redacted.Message = runtime.Redact(redacted.Message, secrets)
		redacted.Stack = runtime.Redact(redacted.Stack, secrets)
		out.Error = &redacted
	}
}
