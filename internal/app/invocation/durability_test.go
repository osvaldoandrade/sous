package invocation

import (
	"context"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Only an invocation whose caller waits, which nothing asks for again under
// the same activation, may be answered before its record is written, and
// only when its function says so.
func TestWhichRecordsMayBeWrittenAfterTheAnswer(t *testing.T) {
	api := func(mode string) domain.Trigger {
		return domain.Trigger{Type: "api", Source: map[string]any{"mode": mode}}
	}
	for _, tt := range []struct {
		name       string
		trigger    domain.Trigger
		keyed      bool
		durability string
		deferred   bool
	}{
		{"a web call", domain.Trigger{Type: "http"}, false, domain.DurabilityAsync, true},
		{"a synchronous API call", api(domain.InvokeModeSync), false, domain.DurabilityAsync, true},
		{"a web call of a function that says sync", domain.Trigger{Type: "http"}, false, domain.DurabilitySync, false},
		{"a web call of a function that says nothing", domain.Trigger{Type: "http"}, false, "", false},
		{"a web call with an Idempotency-Key", domain.Trigger{Type: "http"}, true, domain.DurabilityAsync, false},
		{"a synchronous API call with an Idempotency-Key", api(domain.InvokeModeSync), true, domain.DurabilityAsync, false},
		{"a Cadence activity", domain.Trigger{Type: "cadence"}, false, domain.DurabilityAsync, false},
		{"an asynchronous API call", api(domain.InvokeModeAsync), false, domain.DurabilityAsync, false},
		{"a tick of a schedule", domain.Trigger{Type: "schedule"}, false, domain.DurabilityAsync, false},
		{"a message of a subscription", domain.Trigger{Type: "subscription"}, false, domain.DurabilityAsync, false},
	} {
		req := domain.InvocationRequest{Trigger: tt.trigger, Keyed: tt.keyed}
		if got := Deferrable(req, domain.VersionConfig{Durability: tt.durability}); got != tt.deferred {
			t.Errorf("%s: Deferrable = %v, want %v", tt.name, got, tt.deferred)
		}
	}
}

// A call that names its activation, as one with an Idempotency-Key does, may
// come again under that name: its invocation says so. One that does not gets
// a new activation and does not.
func TestACallThatNamesItsActivationIsKeyed(t *testing.T) {
	calls := NewCalls(newMemStore("code"), &invoked{}, &queueOf{}, func() string { return "new" })
	trigger := domain.Trigger{Type: "http"}
	if req := calls.Request(Call{ActivationID: "named-by-the-key", Trigger: trigger, Deadline: time.UnixMilli(1)}); !req.Keyed || req.ActivationID != "named-by-the-key" {
		t.Fatalf("named: %+v", req)
	}
	if req := calls.Request(Call{Trigger: trigger, Deadline: time.UnixMilli(1)}); req.Keyed || req.ActivationID != "new" {
		t.Fatalf("not named: %+v", req)
	}
}

// The durable recorder writes every record before it returns, deferrable or
// not.
func TestTheDurableRecorderWritesADeferrableRecordAtOnce(t *testing.T) {
	w := &writes{}
	if err := NewDurableRecorder(w).Finish(context.Background(), Record{Deferred: true}); err != nil {
		t.Fatal(err)
	}
	if len(w.calls) != 1 || w.calls[0] != "record" {
		t.Fatalf("writes: %v", w.calls)
	}
}
