package invocation

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// GetLatestVersion reads version 3, the only one there is, or fails as a
// function without versions does.
func (s *memStore) GetLatestVersion(context.Context, string, string, string) (domain.Version, error) {
	s.reads["GetLatestVersion"]++
	if s.version.Version == 0 {
		return domain.Version{}, domain.NotFound("version")
	}
	return s.version, nil
}

// recordingInvoker is an Invoker that records what it was asked to run, and
// the target it was handed with it.
type recordingInvoker struct {
	reqs    []domain.InvocationRequest
	targets []Target
}

func (r *recordingInvoker) Invoke(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
	r.reqs = append(r.reqs, req)
	target, _ := targetFrom(ctx)
	r.targets = append(r.targets, target)
	return domain.InvocationResult{ActivationID: req.ActivationID, Status: "success"}, nil
}

var nestedNow = time.UnixMilli(1_700_000_000_000)

func nestedHarness(maxDepth int) (*Nested, *memStore, *recordingInvoker) {
	store := newMemStore("code")
	invoker := &recordingInvoker{}
	ids := 0
	calls := NewCalls(store, invoker, nil, func() string { ids++; return "id-" + string(rune('0'+ids)) }, WithClock(func() time.Time { return nestedNow }))
	return NewNested(calls, store, maxDepth, func() time.Time { return nestedNow }), store, invoker
}

// caller is an invocation of orders/checkout through the gateway, the root of
// its tree, with five seconds left.
func caller() domain.InvocationRequest {
	return domain.InvocationRequest{
		ActivationID: "act-root", RequestID: "req-root", Tenant: "acme", Namespace: "orders",
		Ref:        domain.Ref{Function: "checkout", Alias: "prod", Version: 2},
		Trigger:    domain.Trigger{Type: "http", Source: map[string]any{"path": "/v1/web/acme/orders/checkout/prod"}},
		Principal:  domain.Principal{Sub: "user:ana", Roles: []string{"role:shop"}},
		DeadlineMS: nestedNow.Add(5 * time.Second).UnixMilli(),
	}
}

// A call runs the function it names in the caller's tenant, as a child of the
// caller's activation and the root of its tree, invoked as the calling
// function, until the earlier of the caller's deadline and its own timeout.
func TestANestedCallRunsTheFunctionItNames(t *testing.T) {
	n, _, invoker := nestedHarness(8)
	call := domain.FunctionCall{Namespace: "billing", Ref: domain.Ref{Function: "charge", Alias: "prod"}, Event: map[string]any{"amount": 7.0}}
	result, err := n.InvokeFunction(t.Context(), caller(), call)
	if err != nil || result.Status != "success" {
		t.Fatalf("InvokeFunction = %+v, %v", result, err)
	}
	if len(invoker.reqs) != 1 {
		t.Fatalf("ran %d invocations", len(invoker.reqs))
	}
	got := invoker.reqs[0]
	want := domain.InvocationRequest{
		ActivationID: got.ActivationID, RequestID: got.RequestID, Tenant: "acme", Namespace: "billing",
		Ref: domain.Ref{Function: "charge", Alias: "prod", Version: 3},
		Trigger: domain.Trigger{Type: domain.TriggerInvoke, Source: map[string]any{
			"parent_activation_id": "act-root", "root_activation_id": "act-root", "depth": 1,
		}},
		Principal:  domain.Principal{Sub: "function:orders/checkout", Roles: []string{}},
		DeadlineMS: nestedNow.Add(1500 * time.Millisecond).UnixMilli(),
		Event:      map[string]any{"amount": 7.0},
		// The call made its activation id, which no earlier run can have
		// finished: the executor does not look it up.
		NewActivation: true,
	}
	if !reflect.DeepEqual(got, want) || got.ActivationID == "" || got.ActivationID == "act-root" {
		t.Fatalf("ran\n %+v\nwant\n %+v", got, want)
	}
	// The invoker is handed the version that was read, and reads it no more.
	if target := invoker.targets[0]; target.Tenant != "acme" || target.Namespace != "billing" || target.Version.Version != 3 {
		t.Fatalf("the target = %+v", target)
	}
}

// The deadline of a call is the earliest of the caller's, the timeout of the
// function and the timeout of the call; a caller without time left calls
// nothing.
func TestTheDeadlineOfANestedCall(t *testing.T) {
	for _, tc := range []struct {
		name       string
		callerLeft time.Duration
		timeoutMS  int
		want       time.Duration
	}{
		{"the function's timeout", 5 * time.Second, 0, 1500 * time.Millisecond},
		{"the caller's deadline", 900 * time.Millisecond, 0, 900 * time.Millisecond},
		{"the call's timeout", 5 * time.Second, 200, 200 * time.Millisecond},
		{"a call's timeout longer than the function's", 5 * time.Second, 60_000, 1500 * time.Millisecond},
	} {
		n, _, invoker := nestedHarness(8)
		c := caller()
		c.DeadlineMS = nestedNow.Add(tc.callerLeft).UnixMilli()
		_, err := n.InvokeFunction(t.Context(), c, domain.FunctionCall{Namespace: "billing", Ref: domain.Ref{Function: "charge", Alias: "prod"}, TimeoutMS: tc.timeoutMS})
		if err != nil || invoker.reqs[0].DeadlineMS != nestedNow.Add(tc.want).UnixMilli() {
			t.Errorf("%s: %v, deadline in %v", tc.name, err, time.UnixMilli(invoker.reqs[0].DeadlineMS).Sub(nestedNow))
		}
	}
	n, _, invoker := nestedHarness(8)
	c := caller()
	c.DeadlineMS = nestedNow.UnixMilli()
	if _, err := n.InvokeFunction(t.Context(), c, domain.FunctionCall{Namespace: "billing", Ref: domain.Ref{Function: "charge", Alias: "prod"}}); codeOf(err) != cserrors.CSRuntimeTimeout || len(invoker.reqs) != 0 {
		t.Fatalf("a caller at its deadline: %v after %d runs", err, len(invoker.reqs))
	}
}

// A chain of calls goes as deep as the limit and no deeper: the depth is
// counted along the tree, from the trigger of the caller, whatever form the
// number took on its way, and the root is the chain's.
func TestTheDepthOfANestedCall(t *testing.T) {
	call := domain.FunctionCall{Namespace: "orders", Ref: domain.Ref{Function: "checkout", Version: 3}}
	for _, depth := range []any{7, int64(7), 7.0, json.Number("7")} {
		n, _, invoker := nestedHarness(8)
		c := caller()
		c.Trigger = domain.Trigger{Type: domain.TriggerInvoke, Source: map[string]any{"parent_activation_id": "act-6", "root_activation_id": "act-first", "depth": depth}}
		if _, err := n.InvokeFunction(t.Context(), c, call); err != nil {
			t.Fatalf("a call at depth 8 of 8 (%T): %v", depth, err)
		}
		source := invoker.reqs[0].Trigger.Source
		if source["depth"] != 8 || source["root_activation_id"] != "act-first" || source["parent_activation_id"] != "act-root" {
			t.Fatalf("the trigger of a call at depth 8: %v", source)
		}
		// The function it called calls again: one too many.
		_, err := n.InvokeFunction(t.Context(), invoker.reqs[0], call)
		if codeOf(err) != cserrors.CSInvokeDepthExceeded || len(invoker.reqs) != 1 {
			t.Fatalf("a call at depth 9 of 8: %v after %d runs", err, len(invoker.reqs))
		}
	}
	// A caller that another function started over HTTP is not a root, and
	// does not know the root: the record of its parent says it.
	n, _, invoker := nestedHarness(8)
	c := caller()
	c.Trigger.Source["parent_activation_id"] = "act-upstream"
	if _, err := n.InvokeFunction(t.Context(), c, call); err != nil {
		t.Fatal(err)
	}
	if source := invoker.reqs[0].Trigger.Source; source["depth"] != 1 || source["root_activation_id"] != nil {
		t.Fatalf("the trigger of a call of a child of another function: %v", source)
	}
}

// A call that names neither an alias nor a version runs the latest version,
// and one that names nothing there is fails as not found.
func TestANestedCallOfTheLatestVersion(t *testing.T) {
	n, store, invoker := nestedHarness(8)
	if _, err := n.InvokeFunction(t.Context(), caller(), domain.FunctionCall{Namespace: "billing", Ref: domain.Ref{Function: "charge"}}); err != nil {
		t.Fatal(err)
	}
	if ref := invoker.reqs[0].Ref; ref != (domain.Ref{Function: "charge", Version: 3}) || store.reads["GetLatestVersion"] != 1 {
		t.Fatalf("ran %+v after %d reads of the latest version", ref, store.reads["GetLatestVersion"])
	}
	for _, call := range []domain.FunctionCall{
		{Namespace: "billing", Ref: domain.Ref{Function: "charge", Alias: "canary"}},
		{Namespace: "billing", Ref: domain.Ref{Function: "charge", Version: 9}},
	} {
		if _, err := n.InvokeFunction(t.Context(), caller(), call); codeOf(err) != cserrors.CSNotFound {
			t.Errorf("%+v: %v", call.Ref, err)
		}
	}
	store.version.Version = 0
	if _, err := n.InvokeFunction(t.Context(), caller(), domain.FunctionCall{Namespace: "billing", Ref: domain.Ref{Function: "charge"}}); codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("the latest version of a function without versions: %v", err)
	}
}

// A function that another called does not wait for a max_concurrency place
// of its version: its caller holds a place meanwhile, so that functions that
// call each other could hold every place and wait for one another until their
// deadlines. It is refused at once, as a caller is at a full invoker.
func TestANestedCallDoesNotWaitForItsFunction(t *testing.T) {
	g := NewGate(4, nil)
	req := domain.InvocationRequest{
		Tenant: "acme", Namespace: "orders", Ref: domain.Ref{Function: "checkout", Version: 1},
		Trigger: domain.Trigger{Type: domain.TriggerInvoke}, DeadlineMS: time.Now().Add(2 * time.Second).UnixMilli(),
	}
	leave, err := g.EnterVersion(t.Context(), req, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer leave()
	started := time.Now()
	if _, err := g.EnterVersion(t.Context(), req, 1); codeOf(err) != cserrors.CSConcurrencyLimit || time.Since(started) > 500*time.Millisecond {
		t.Fatalf("a nested call at max_concurrency: %v after %v", err, time.Since(started))
	}
}

// The root of an activation that another function called is the one its
// trigger names: the record of its parent, which may not be written yet, is
// not read.
func TestTheLineageOfANestedCall(t *testing.T) {
	store := activations{}
	rec := domain.Activation{ActivationID: "act-2", Trigger: domain.Trigger{Type: domain.TriggerInvoke, Source: map[string]any{
		"parent_activation_id": "act-1", "root_activation_id": "act-0", "depth": 2,
	}}}
	Lineage(t.Context(), store, &rec)
	if rec.ParentActivationID != "act-1" || rec.RootActivationID != "act-0" {
		t.Fatalf("parent %q, root %q", rec.ParentActivationID, rec.RootActivationID)
	}
}

// A call that names no function of the tenant is refused before anything is
// read, whoever built it: a process that runs a function hands its calls
// over as they are.
func TestANestedCallMustNameAFunction(t *testing.T) {
	n, store, invoker := nestedHarness(8)
	for _, call := range []domain.FunctionCall{
		{Namespace: "../other", Ref: domain.Ref{Function: "charge", Alias: "prod"}},
		{Namespace: "billing", Ref: domain.Ref{Function: "Charge", Alias: "prod"}},
		{Namespace: "billing", Ref: domain.Ref{Function: "charge", Alias: "Prod!"}},
		{Namespace: "billing", Ref: domain.Ref{Function: "charge", Version: -2}},
		{Namespace: "billing", Ref: domain.Ref{Function: "charge", Alias: "prod"}, TimeoutMS: -1},
	} {
		if _, err := n.InvokeFunction(t.Context(), caller(), call); codeOf(err) != cserrors.CSValidationFailed {
			t.Errorf("%+v: %v", call, err)
		}
	}
	if len(invoker.reqs) != 0 || store.reads["ResolveVersion"]+store.reads["GetLatestVersion"] != 0 {
		t.Fatalf("a refused call ran %d invocations and read %v", len(invoker.reqs), store.reads)
	}
}
