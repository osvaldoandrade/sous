package invocation

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// The keys of the source of a TriggerInvoke.
const (
	// SourceParent is the activation of the function that called.
	SourceParent = "parent_activation_id"
	// SourceRoot is the first activation of the chain of calls.
	SourceRoot = "root_activation_id"
	// SourceDepth is how many calls of cs.invoke lead from the root to the
	// activation.
	SourceDepth = "depth"
)

// LatestVersions reads the latest version of a function.
type LatestVersions interface {
	GetLatestVersion(ctx context.Context, tenant, namespace, function string) (domain.Version, error)
}

// Nested runs the calls that functions make to other functions of their
// tenant (cs.invoke), as Calls runs those of the API: the function a call
// names is resolved in the tenant of the caller, and runs now, while the
// caller waits.
//
// The called function runs as an activation of its own, a child of the
// caller's: its trigger is TriggerInvoke, whose source names the caller's
// activation, the root of their tree and the depth of the call in it, and it
// is invoked as the calling function (FunctionPrincipal). Its deadline is
// the earliest of the caller's, its own timeout and the timeout of the call.
// A chain of calls goes at most maxDepth calls deep from its root, so that
// functions that call each other end.
//
// The invoker that runs the called function keeps its rules of admission
// for it as for a caller that waits, with one more: it does not wait for a
// max_concurrency place of the function, since its caller holds a place
// meanwhile (Gate.EnterVersion).
type Nested struct {
	calls    *Calls
	latest   LatestVersions
	maxDepth int
	now      func() time.Time
}

// NewNested returns the calls of functions to functions, run by calls, which
// read the latest version of a function from latest, at most maxDepth calls
// deep, at least one. now is the clock.
func NewNested(calls *Calls, latest LatestVersions, maxDepth int, now func() time.Time) *Nested {
	return &Nested{calls: calls, latest: latest, maxDepth: max(1, maxDepth), now: now}
}

// InvokeFunction runs call for caller, the invocation of the function that
// makes it, and returns the outcome of the called function. An error means
// that it did not run: the chain is too deep, the caller has no time left,
// the function, its alias or its version does not exist, or the invoker
// refused it.
func (n *Nested) InvokeFunction(ctx context.Context, caller domain.InvocationRequest, call domain.FunctionCall) (domain.InvocationResult, error) {
	if err := validateCall(call); err != nil {
		return domain.InvocationResult{}, err
	}
	depth := Depth(caller.Trigger) + 1
	if depth > n.maxDepth {
		return domain.InvocationResult{}, cserrors.New(cserrors.CSInvokeDepthExceeded,
			fmt.Sprintf("cs.invoke: the call would be %d calls deep from the first function of the chain, and the invoker allows %d", depth, n.maxDepth))
	}
	ref, err := n.pin(ctx, caller.Tenant, call)
	if err != nil {
		return domain.InvocationResult{}, err
	}
	target, err := n.calls.Resolve(ctx, caller.Tenant, call.Namespace, ref)
	if err != nil {
		return domain.InvocationResult{}, err
	}
	now := n.now()
	deadline := nestedDeadline(now, caller, target, call)
	if !deadline.After(now) {
		return domain.InvocationResult{}, cserrors.New(cserrors.CSRuntimeTimeout, "cs.invoke: the calling function has no time left for the call")
	}
	req := n.calls.Request(Call{
		Target:    target,
		Principal: FunctionPrincipal(caller),
		Trigger:   nestedTrigger(caller, depth),
		Event:     call.Event,
		Deadline:  deadline,
	})
	return n.calls.Run(ctx, target, req)
}

// validateCall refuses a call that names no function of the tenant. The host
// of the calling function reads its ref, but a process that runs a function
// hands its calls over as they are, and nothing is read for one that names
// nothing.
func validateCall(call domain.FunctionCall) error {
	switch {
	case domain.ValidateNamespace(call.Namespace) != nil:
	case domain.ValidateFunction(call.Ref.Function) != nil:
	case domain.ValidateAlias(call.Ref.Alias) != nil:
	case call.Ref.Version < 0, call.TimeoutMS < 0:
	default:
		return nil
	}
	return cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf("cs.invoke: the call names no function of the tenant: %s/%s", call.Namespace, call.Ref.Function))
}

// pin returns the ref of call, with the number of the latest version of its
// function when it names neither an alias nor a version.
func (n *Nested) pin(ctx context.Context, tenant string, call domain.FunctionCall) (domain.Ref, error) {
	ref := call.Ref
	if ref.Alias != "" || ref.Version > 0 {
		return ref, nil
	}
	latest, err := n.latest.GetLatestVersion(ctx, tenant, call.Namespace, ref.Function)
	if err != nil {
		return domain.Ref{}, failed(StepVersion, err)
	}
	ref.Version = latest.Version
	return ref, nil
}

// longestRun is the longest a function may run: the deadline of a call that
// nothing else bounds.
const longestRun = 15 * time.Minute

// nestedDeadline is when the called function must end: the earliest of the
// caller's deadline, the function's timeout and the call's.
func nestedDeadline(now time.Time, caller domain.InvocationRequest, target Target, call domain.FunctionCall) time.Time {
	deadline := now.Add(longestRun)
	if timeout := target.Timeout(); timeout > 0 {
		deadline = earlier(deadline, now.Add(timeout))
	}
	if call.TimeoutMS > 0 {
		deadline = earlier(deadline, now.Add(time.Duration(call.TimeoutMS)*time.Millisecond))
	}
	if caller.DeadlineMS > 0 {
		deadline = earlier(deadline, time.UnixMilli(caller.DeadlineMS))
	}
	return deadline
}

func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// nestedTrigger is the trigger of a function that caller calls, at depth in
// the tree: its parent is the caller's activation, its root the caller's
// root, when the caller knows it.
func nestedTrigger(caller domain.InvocationRequest, depth int) domain.Trigger {
	source := map[string]any{SourceParent: caller.ActivationID, SourceDepth: depth}
	if root := rootOf(caller); root != "" {
		source[SourceRoot] = root
	}
	return domain.Trigger{Type: domain.TriggerInvoke, Source: source}
}

// rootOf is the root of the tree of the caller's activation: the one its
// trigger names, its own when it has no parent, and "" when only the record
// of its parent knows it, as for a function that another started over HTTP.
func rootOf(caller domain.InvocationRequest) string {
	if root, _ := caller.Trigger.Source[SourceRoot].(string); strings.TrimSpace(root) != "" && caller.Trigger.Type == domain.TriggerInvoke {
		return strings.TrimSpace(root)
	}
	if ParentOf(caller.Trigger) == "" {
		return caller.ActivationID
	}
	return ""
}

// Depth is how many calls of cs.invoke lead from the root of the tree of an
// activation to it: the depth its trigger names when a function called it,
// and 0 otherwise. A number that came through JSON is read in any of the
// forms it may take.
func Depth(t domain.Trigger) int {
	if t.Type != domain.TriggerInvoke {
		return 0
	}
	switch v := t.Source[SourceDepth].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	case json.Number:
		n, _ := v.Int64()
		return int(n)
	}
	return 0
}

// FunctionPrincipal is who a function that another called is invoked as:
// the calling function, by namespace and name, with no roles. The roles of
// whoever invoked the caller do not travel along: a function that needs them
// passes them in the event.
func FunctionPrincipal(caller domain.InvocationRequest) domain.Principal {
	return domain.Principal{Sub: "function:" + caller.Namespace + "/" + caller.Ref.Function, Roles: []string{}}
}
