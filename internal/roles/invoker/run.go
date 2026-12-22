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
// run.
func (e *Executor) run(ctx context.Context, bundleBytes []byte, req domain.InvocationRequest, meta domain.Version, env map[string]string, policy *egress.Policy) (runtime.ExecutionOutput, error) {
	version := meta.Config
	if e.workers != nil {
		deadline := time.UnixMilli(req.DeadlineMS)
		if req.DeadlineMS <= 0 {
			deadline = e.clock().Add(time.Duration(cmp.Or(version.TimeoutMS, maxTimeoutMS)) * time.Millisecond)
		}
		out, err := e.workers.Execute(ctx, worker.Job{
			// A process runs one version of one function of one tenant,
			// and nothing else as long as it lives.
			Function: strings.Join([]string{req.Tenant, req.Namespace, req.Ref.Function, strconv.FormatInt(req.Ref.Version, 10), meta.SHA256}, "\x00"),
			Bundle:   bundleBytes, Request: req, Env: env, Egress: policy,
			// What the function may ask of the platform: the manifest of the
			// bundle resolved here, whose digest the version records, and
			// which the host in the process enforces too. The pool checks
			// every call of the process against it.
			Capabilities: capabilitiesOfBundle(bundleBytes),
			MemoryMB:     version.MemoryMB, Deadline: deadline,
		})
		if err != nil {
			return out, cserrors.Wrap(cserrors.CSInvokerUnavailable, "the invoker could not give the invocation to a process", err)
		}
		return out, nil
	}
	ctx = runtime.WithEnv(ctx, env)
	ctx = runtime.WithEgressMatcher(ctx, compileEgress(policy))
	ctx = runtime.WithLimits(ctx, runtime.Limits{MemoryMB: version.MemoryMB})
	return e.safeExecute(ctx, bundleBytes, req), nil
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
