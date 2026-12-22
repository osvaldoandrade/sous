//go:build unix

package worker

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// fakeChild is the far end of the pipes of a process the pool serves. It
// sends calls as it likes, as a process whose host checks nothing could.
type fakeChild struct {
	toParent   *os.File
	fromParent *bufio.Reader
	served     chan served
}

// serveFake has p serve job for a fake child, and returns the child.
func serveFake(t *testing.T, p *Pool, job Job) *fakeChild {
	t.Helper()
	parentReads, childWrites, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	childReads, parentWrites, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, f := range []*os.File{parentReads, childWrites, childReads, parentWrites} {
			_ = f.Close()
		}
	})
	w := &process{to: parentWrites, from: parentReads, reader: bufio.NewReader(parentReads)}
	c := &fakeChild{toParent: childWrites, fromParent: bufio.NewReader(childReads), served: make(chan served, 1)}
	go func() { c.served <- p.serve(t.Context(), w, job) }()
	return c
}

// ask sends call and returns the reply.
func (c *fakeChild) ask(t *testing.T, call callMessage) replyMessage {
	t.Helper()
	if err := writeJSON(c.toParent, frameCall, call); err != nil {
		t.Fatal(err)
	}
	kind, payload, err := readFrame(c.fromParent, maxFrameBytes)
	if err != nil || kind != frameReply {
		t.Fatalf("the pool answered %q, %v", kind, err)
	}
	var reply replyMessage
	if err := json.Unmarshal(payload, &reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

// finish ends the invocation as a process does.
func (c *fakeChild) finish(t *testing.T) {
	t.Helper()
	if err := writeJSON(c.toParent, frameDone, doneMessage{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.served:
	case <-time.After(5 * time.Second):
		t.Fatal("the pool did not end the conversation")
	}
}

// countingCadence counts the heartbeats it is sent.
type countingCadence struct {
	mu    sync.Mutex
	beats int
}

func (c *countingCadence) RecordActivityTaskHeartbeat(context.Context, []byte, []byte) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.beats++
	return false, nil
}

// The invoker checks every call of a process against the capabilities of
// the function's manifest, as the host in the process does, and does not
// carry out one they do not allow: a process whose host was got around gets
// no more than the manifest grants. A refused call answers what the host
// would have answered, code and message.
func TestTheInvokerChecksTheCallsOfAProcess(t *testing.T) {
	kv, codeq, cadence := &recordingKV{}, &recordingCodeQ{}, &countingCadence{}
	invoker := &waitingInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "success"}}
	p := &Pool{cfg: Config{KV: kv, CodeQ: codeq, Cadence: cadence, Invoker: invoker}}
	caps := domain.ManifestCapabilities{
		KV:     domain.ManifestKVCaps{Prefixes: []string{"app:"}, Ops: []string{domain.KVOpGet}},
		CodeQ:  domain.ManifestCodeQCaps{PublishTopics: []string{"jobs.*"}},
		Invoke: &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}},
	}
	job := jobFor("acme", nil, 64, 10*time.Second)
	job.Capabilities = caps
	ctx := t.Context()
	// The host of the function, with services that are never reached.
	host := runtime.NewHost(ctx, runtime.Services{KV: runtime.NewMemoryKV(), CodeQ: runtime.NopCodeQ{}}, caps, job.Request)
	setIf := domain.KVCondition{Absent: true}
	for _, tc := range []struct {
		name string
		call callMessage
		host func() error
	}{
		{"a key outside the prefixes", callMessage{Op: opKVGet, Key: "other:a"}, func() error { _, _, err := host.KVGet(ctx, "other:a"); return err }},
		{"a set the manifest does not grant", callMessage{Op: opKVSet, Key: "app:a", Value: "1"}, func() error { return host.KVSet(ctx, "app:a", "1", 0) }},
		{"a delete the manifest does not grant", callMessage{Op: opKVDel, Key: "app:a"}, func() error { return host.KVDel(ctx, "app:a") }},
		{"an increment the manifest does not grant", callMessage{Op: opKVIncr, Key: "app:n", Delta: 1}, func() error { _, err := host.KVIncr(ctx, "app:n", 1, 0); return err }},
		{"a conditional set the manifest does not grant", callMessage{Op: opKVSetIf, Key: "app:a", Value: "1", Cond: &setIf}, func() error {
			_, err := host.KVSetIf(ctx, "app:a", "1", setIf, 0)
			return err
		}},
		{"a topic the manifest does not list", callMessage{Op: opCodeQPublish, Topic: "orders", Payload: json.RawMessage(`{}`)}, func() error {
			return host.Publish(ctx, "orders", map[string]any{})
		}},
		{"a topic of the platform", callMessage{Op: opCodeQPublish, Topic: "cs.invoke", Payload: json.RawMessage(`{}`)}, func() error {
			return host.Publish(ctx, "cs.invoke", map[string]any{})
		}},
		{"a function the manifest does not list", callMessage{Op: opInvoke, Call: &domain.FunctionCall{Namespace: "default", Ref: domain.Ref{Function: "refund", Alias: "prod"}}}, func() error {
			_, err := host.Invoke(ctx, runtime.InvokeRequest{Ref: "refund@prod"})
			return err
		}},
		{"a heartbeat outside a Cadence activity", callMessage{Op: opCadenceHeartbeat}, func() error { return host.Heartbeat(ctx, nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hostErr := tc.host()
			if hostErr == nil {
				t.Fatal("the host allows the call")
			}
			child := serveFake(t, p, job)
			tc.call.ID = 7
			got := child.ask(t, tc.call)
			child.finish(t)
			if want := failedReply(7, hostErr); got != want {
				t.Errorf("the invoker answered %+v, the host %+v", got, want)
			}
			if got.Code != string(cserrors.CSRuntimeCapDenied) {
				t.Errorf("the code is %s", got.Code)
			}
		})
	}
	if len(kv.calls) != 0 || len(codeq.published) != 0 || len(invoker.calls) != 0 || cadence.beats != 0 {
		t.Fatalf("the invoker carried out refused calls: keys %v, messages %v, calls %v, heartbeats %d", kv.calls, codeq.published, invoker.calls, cadence.beats)
	}

	// What the manifest grants is carried out.
	child := serveFake(t, p, job)
	if got := child.ask(t, callMessage{ID: 1, Op: opKVGet, Key: "app:a"}); got.Failed {
		t.Errorf("a key the manifest grants: %+v", got)
	}
	if got := child.ask(t, callMessage{ID: 2, Op: opCodeQPublish, Topic: "jobs.a", Payload: json.RawMessage(`{}`)}); got.Failed {
		t.Errorf("a topic the manifest lists: %+v", got)
	}
	if got := child.ask(t, callMessage{ID: 3, Op: opInvoke, Call: &domain.FunctionCall{Namespace: "billing", Ref: domain.Ref{Function: "charge"}}}); got.Failed {
		t.Errorf("a function the manifest lists: %+v", got)
	}
	child.finish(t)
	if len(kv.calls) != 1 || len(codeq.published) != 1 || len(invoker.calls) != 1 {
		t.Fatalf("the invoker carried out keys %v, messages %v, calls %v", kv.calls, codeq.published, invoker.calls)
	}
}

// A heartbeat of a Cadence activity is carried out, by the token of its task.
func TestTheInvokerCarriesOutTheHeartbeatOfAnActivity(t *testing.T) {
	cadence := &countingCadence{}
	p := &Pool{cfg: Config{Cadence: cadence}}
	job := jobFor("acme", nil, 64, 10*time.Second)
	job.Request.Trigger = domain.Trigger{Type: "cadence", Source: map[string]any{}}
	job.Request.CadenceTaskToken = []byte("token")
	child := serveFake(t, p, job)
	if got := child.ask(t, callMessage{ID: 1, Op: opCadenceHeartbeat}); got.Failed {
		t.Errorf("a heartbeat of an activity: %+v", got)
	}
	child.finish(t)
	if cadence.beats != 1 {
		t.Fatalf("Cadence was sent %d heartbeats", cadence.beats)
	}
}
