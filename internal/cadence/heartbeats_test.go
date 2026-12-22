package cadence

import (
	"context"
	"errors"
	"testing"
	"time"
)

type recordedHeartbeat struct {
	token, details string
}

type recorder struct {
	sent   []recordedHeartbeat
	cancel bool
	err    error
}

func (r *recorder) RecordActivityTaskHeartbeat(_ context.Context, token, details []byte) (bool, error) {
	r.sent = append(r.sent, recordedHeartbeat{string(token), string(details)})
	return r.cancel, r.err
}

// At most the given number of heartbeats a second goes to Cadence for each
// task; one that comes sooner gets the answer the last one got.
func TestHeartbeatsAreThrottledForEachTask(t *testing.T) {
	now := time.Unix(1000, 0)
	rec := &recorder{}
	hb := NewHeartbeats(rec, 2, func() time.Time { return now })
	ctx := context.Background()
	send := func(token, details string) bool {
		t.Helper()
		cancelled, err := hb.RecordActivityTaskHeartbeat(ctx, []byte(token), []byte(details))
		if err != nil {
			t.Fatal(err)
		}
		return cancelled
	}
	send("a", "1")
	send("a", "2")
	send("b", "1")
	now = now.Add(600 * time.Millisecond)
	rec.cancel = true
	if !send("a", "3") {
		t.Fatal("the cancellation Cadence answered was not reported")
	}
	if !send("a", "4") {
		t.Fatal("a heartbeat that was not sent forgot the cancellation of the last one")
	}
	want := []recordedHeartbeat{{"a", "1"}, {"b", "1"}, {"a", "3"}}
	if len(rec.sent) != len(want) {
		t.Fatalf("sent %v, want %v", rec.sent, want)
	}
	for i := range want {
		if rec.sent[i] != want[i] {
			t.Fatalf("sent %v, want %v", rec.sent, want)
		}
	}
}

// A heartbeat that failed does not hold back the next one.
func TestAFailedHeartbeatIsNotCounted(t *testing.T) {
	rec := &recorder{err: errors.New("down")}
	hb := NewHeartbeats(rec, 1, nil)
	ctx := context.Background()
	if _, err := hb.RecordActivityTaskHeartbeat(ctx, []byte("a"), nil); err == nil {
		t.Fatal("the failure was not reported")
	}
	rec.err = nil
	if _, err := hb.RecordActivityTaskHeartbeat(ctx, []byte("a"), nil); err != nil || len(rec.sent) != 2 {
		t.Fatalf("after a failure: %v, %d sent; want the heartbeat sent", err, len(rec.sent))
	}
}

// The tasks that sent nothing for a minute are forgotten.
func TestOldHeartbeatsAreForgotten(t *testing.T) {
	now := time.Unix(1000, 0)
	hb := NewHeartbeats(&recorder{}, 1, func() time.Time { return now })
	ctx := context.Background()
	for _, token := range []string{"a", "b", "c"} {
		if _, err := hb.RecordActivityTaskHeartbeat(ctx, []byte(token), nil); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(2 * forgetHeartbeatsAfter)
	if _, err := hb.RecordActivityTaskHeartbeat(ctx, []byte("d"), nil); err != nil {
		t.Fatal(err)
	}
	if len(hb.sent) != 1 {
		t.Fatalf("%d tasks are remembered, want the one that sent last", len(hb.sent))
	}
}
