package runtime

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// errDriver is a failure of a service that carries no code of the platform.
var errDriver = errors.New("the driver broke")

// plainServices fail every call with err.
type plainServices struct{ err error }

func (p plainServices) Get(context.Context, string, string) (string, error) { return "", p.err }

func (p plainServices) Set(context.Context, string, string, string, int) error { return p.err }

func (p plainServices) Del(context.Context, string, string) error { return p.err }

func (p plainServices) Incr(context.Context, string, string, int64, int) (int64, error) {
	return 0, p.err
}

func (p plainServices) SetIf(context.Context, string, string, string, domain.KVCondition, int) (bool, error) {
	return false, p.err
}

func (p plainServices) Publish(context.Context, string, string, any) error { return p.err }

func (p plainServices) RecordActivityTaskHeartbeat(context.Context, []byte, []byte) (bool, error) {
	return false, p.err
}

func (p plainServices) InvokeFunction(context.Context, domain.InvocationRequest, domain.FunctionCall) (domain.InvocationResult, error) {
	return domain.InvocationResult{}, p.err
}

func (p plainServices) RoundTrip(*http.Request) (*http.Response, error) { return nil, p.err }

func (p plainServices) StartWorkflow(context.Context, string, domain.WorkflowStart) (domain.WorkflowRun, error) {
	return domain.WorkflowRun{}, p.err
}

func (p plainServices) SignalWorkflow(context.Context, string, domain.WorkflowSignal) error {
	return p.err
}

func (p plainServices) SignalWithStartWorkflow(context.Context, string, domain.WorkflowSignalWithStart) (domain.WorkflowRun, error) {
	return domain.WorkflowRun{}, p.err
}

func (p plainServices) QueryWorkflow(context.Context, string, domain.WorkflowQuery) ([]byte, error) {
	return nil, p.err
}

func (p plainServices) CancelWorkflow(context.Context, string, domain.WorkflowCancel) error {
	return p.err
}

func (p plainServices) TerminateWorkflow(context.Context, string, domain.WorkflowTerminate) error {
	return p.err
}

func (p plainServices) DescribeWorkflow(context.Context, string, domain.WorkflowRef) (domain.WorkflowDescription, error) {
	return domain.WorkflowDescription{}, p.err
}

func (p plainServices) WorkflowResult(context.Context, string, domain.WorkflowRef, time.Duration) ([]byte, error) {
	return nil, p.err
}

// plainHost is the host of a Cadence activity that may make every call, and
// whose services fail with err.
func plainHost(ctx context.Context, err error) *Host {
	p := plainServices{err: err}
	caps := domain.ManifestCapabilities{
		KV:      domain.ManifestKVCaps{Prefixes: []string{"k:"}, Ops: domain.KVOps},
		CodeQ:   domain.ManifestCodeQCaps{PublishTopics: []string{"jobs"}},
		HTTP:    domain.ManifestHTTPCaps{AllowHosts: []string{"example.com"}, TimeoutMS: 1000},
		Invoke:  &domain.ManifestInvokeCaps{Functions: []string{"charge"}},
		Cadence: &domain.ManifestCadenceCaps{Domains: []string{"orders"}},
	}
	request := domain.InvocationRequest{Tenant: "t1", Namespace: "default", Trigger: domain.Trigger{Type: "cadence"}, CadenceTaskToken: []byte("token")}
	return NewHost(ctx, Services{KV: p, CodeQ: p, Cadence: p, Workflows: p, Invoker: p, HTTP: &http.Client{Transport: p}}, caps, request)
}

// hostCalls makes each call of h that reaches a service, by the name of the
// call in the contract, and returns what it failed with.
func hostCalls(ctx context.Context, h *Host) map[string]error {
	_, _, get := h.KVGet(ctx, "k:a")
	_, incr := h.KVIncr(ctx, "k:a", 1, 0)
	_, setIf := h.KVSetIf(ctx, "k:a", "1", domain.KVCondition{Absent: true}, 0)
	_, fetch := h.Fetch(ctx, FetchRequest{URL: "http://example.com/"})
	_, invoke := h.Invoke(ctx, InvokeRequest{Ref: "charge"})
	ref := domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7"}
	start := domain.WorkflowStart{Domain: "orders", WorkflowID: "order-7", WorkflowType: "T", TaskList: "tl", ExecutionStartToCloseTimeoutSeconds: 60}
	_, started := h.StartWorkflow(ctx, start)
	_, signaledWithStart := h.SignalWithStartWorkflow(ctx, domain.WorkflowSignalWithStart{WorkflowStart: start, SignalName: "s"})
	_, queried := h.QueryWorkflow(ctx, domain.WorkflowQuery{WorkflowRef: ref, QueryType: "q"})
	_, described := h.DescribeWorkflow(ctx, ref)
	_, result := h.WorkflowResult(ctx, WorkflowResultRequest{WorkflowRef: ref})
	return map[string]error{
		"kv.get": get, "kv.set": h.KVSet(ctx, "k:a", "1", 0), "kv.del": h.KVDel(ctx, "k:a"), "kv.incr": incr, "kv.setIf": setIf,
		"codeq.publish": h.Publish(ctx, "jobs", map[string]any{}), "http.fetch": fetch,
		"cadence.heartbeat": h.Heartbeat(ctx, nil), "invoke": invoke,
		"cadence.startWorkflow": started, "cadence.signalWorkflow": h.SignalWorkflow(ctx, domain.WorkflowSignal{WorkflowRef: ref, SignalName: "s"}),
		"cadence.signalWithStartWorkflow": signaledWithStart, "cadence.queryWorkflow": queried,
		"cadence.cancelWorkflow": h.CancelWorkflow(ctx, domain.WorkflowCancel{WorkflowRef: ref}), "cadence.terminateWorkflow": h.TerminateWorkflow(ctx, domain.WorkflowTerminate{WorkflowRef: ref}),
		"cadence.describeWorkflow": described, "cadence.workflowResult": result,
	}
}

// A service that fails with an error that carries no code of the platform
// fails the host call with the code of the failure of that call, the same in
// every runtime, and the error as its cause; CS_INTERNAL is left for an
// error nothing gave a code to.
func TestAHostCallFailsWithTheCodeOfItsCall(t *testing.T) {
	want := map[string]cserrors.Code{
		"kv.get": cserrors.CSStorageReadFailed, "kv.set": cserrors.CSStorageWriteFailed, "kv.del": cserrors.CSStorageWriteFailed,
		"kv.incr": cserrors.CSStorageWriteFailed, "kv.setIf": cserrors.CSStorageWriteFailed,
		"codeq.publish": cserrors.CSCodeQPublishFailed, "http.fetch": cserrors.CSHTTPFetchFailed,
		"cadence.heartbeat": cserrors.CSCadenceHBFailed, "invoke": cserrors.CSInvokerUnavailable,
		"cadence.startWorkflow": cserrors.CSCadenceUnavailable, "cadence.signalWorkflow": cserrors.CSCadenceUnavailable,
		"cadence.signalWithStartWorkflow": cserrors.CSCadenceUnavailable, "cadence.queryWorkflow": cserrors.CSCadenceUnavailable,
		"cadence.cancelWorkflow": cserrors.CSCadenceUnavailable, "cadence.terminateWorkflow": cserrors.CSCadenceUnavailable,
		"cadence.describeWorkflow": cserrors.CSCadenceUnavailable, "cadence.workflowResult": cserrors.CSCadenceUnavailable,
	}
	for call, err := range hostCalls(t.Context(), plainHost(t.Context(), errDriver)) {
		if code := HostErrorCode(err); code != want[call] || !errors.Is(err, errDriver) {
			t.Errorf("%s failed with %v: code %s, want %s with the error as its cause", call, err, code, want[call])
		}
	}
}

// A failure that carries a code keeps it, and one of the end of the
// invocation is still that end.
func TestAHostCallKeepsTheCodeItFailedWith(t *testing.T) {
	coded := cserrors.New(cserrors.CSStorageUnavailable, "the storage does not answer")
	for call, err := range hostCalls(t.Context(), plainHost(t.Context(), coded)) {
		if call == "http.fetch" || call == "cadence.heartbeat" {
			continue // they wrap whatever their service fails with
		}
		if code := HostErrorCode(err); code != cserrors.CSStorageUnavailable {
			t.Errorf("%s failed with %v: code %s", call, err, code)
		}
	}
	for call, err := range hostCalls(t.Context(), plainHost(t.Context(), context.DeadlineExceeded)) {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s failed with %v, which is not the end of the context", call, err)
		}
	}
}
