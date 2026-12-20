package idempotency

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReserveDedupesSameFingerprint(t *testing.T) {
	s := NewMemoryStore(nil)
	ctx := context.Background()

	body := []byte(`{"x":1}`)
	fp := Fingerprint(body)

	first, err := s.Reserve(ctx, "k1", "act_1", fp, time.Hour)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	if !first.Created {
		t.Fatal("first reserve should have Created=true")
	}

	second, err := s.Reserve(ctx, "k1", "act_2", fp, time.Hour)
	if err != nil {
		t.Fatalf("second reserve: %v", err)
	}
	if second.Created {
		t.Fatal("second reserve should observe existing record")
	}
	if second.Record.ActivationID != "act_1" {
		t.Fatalf("activation_id should be sticky; got %s", second.Record.ActivationID)
	}
}

func TestReserveConflictsOnDifferentFingerprint(t *testing.T) {
	s := NewMemoryStore(nil)
	ctx := context.Background()
	if _, err := s.Reserve(ctx, "k1", "act_1", Fingerprint([]byte("A")), time.Hour); err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	_, err := s.Reserve(ctx, "k1", "act_2", Fingerprint([]byte("B")), time.Hour)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}
}

func TestCommitAndReplay(t *testing.T) {
	s := NewMemoryStore(nil)
	ctx := context.Background()
	fp := Fingerprint([]byte("body"))
	if _, err := s.Reserve(ctx, "k1", "act_1", fp, time.Hour); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if err := s.Commit(ctx, "k1", fp, []byte("OK"), ""); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, ok := s.Get(ctx, "k1")
	if !ok || !got.Terminal {
		t.Fatalf("expected terminal record, got %+v ok=%v", got, ok)
	}
	if string(got.Result) != "OK" {
		t.Fatalf("result=%q", got.Result)
	}
}

func TestTTLExpiry(t *testing.T) {
	cur := time.Unix(1000, 0)
	s := NewMemoryStore(func() time.Time { return cur })
	ctx := context.Background()
	fp := Fingerprint([]byte("body"))
	if _, err := s.Reserve(ctx, "k1", "act_1", fp, 10*time.Second); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	cur = cur.Add(20 * time.Second)
	if _, ok := s.Get(ctx, "k1"); ok {
		t.Fatal("expected expired record to be absent")
	}
	// A fresh reserve after TTL must succeed with Created=true.
	res, err := s.Reserve(ctx, "k1", "act_2", Fingerprint([]byte("other")), 10*time.Second)
	if err != nil {
		t.Fatalf("reserve after expiry: %v", err)
	}
	if !res.Created || res.Record.ActivationID != "act_2" {
		t.Fatalf("expected fresh reservation, got %+v", res)
	}
}

// Start lets one caller run a request, and tells every other one what became
// of it: running, answered, or free again because its run let go of it.
func TestStartLetsOneRunHoldTheRecord(t *testing.T) {
	ctx := context.Background()
	fp := Fingerprint([]byte("body"))
	type step struct {
		name    string
		advance time.Duration
		do      func(s Store, held *string) (Started, error)
		wantRun bool
		wantErr error
		answer  string
	}
	start := func(s Store, _ *string) (Started, error) {
		return s.Start(ctx, "k1", "act_1", fp, time.Hour, time.Minute)
	}
	release := func(runner func(*string) string) func(Store, *string) (Started, error) {
		return func(s Store, held *string) (Started, error) {
			if err := s.Release(ctx, "k1", runner(held)); err != nil {
				return Started{}, err
			}
			return s.Start(ctx, "k1", "act_1", fp, time.Hour, time.Minute)
		}
	}
	for name, steps := range map[string][]step{
		"a hold that ends": {
			{name: "the first request", do: start, wantRun: true},
			{name: "the same request at once", do: start},
			{name: "the same request just before the hold ends", advance: 59 * time.Second, do: start},
			{name: "the same request after the hold ended", advance: 2 * time.Second, do: start, wantRun: true},
		},
		"a release": {
			{name: "the first request", do: start, wantRun: true},
			{name: "a release by another run", do: release(func(*string) string { return "another run" })},
			{name: "a release by the run that holds it", do: release(func(held *string) string { return *held }), wantRun: true},
		},
		"an answer": {
			{name: "the first request", do: start, wantRun: true},
			{name: "the answer", do: func(s Store, held *string) (Started, error) {
				if err := s.Commit(ctx, "k1", fp, []byte("OK"), ""); err != nil {
					return Started{}, err
				}
				return start(s, held)
			}, answer: "OK"},
			{name: "a release after the answer", do: release(func(held *string) string { return *held }), answer: "OK"},
			{name: "the same request after the hold would have ended", advance: time.Hour - time.Second, do: start, answer: "OK"},
		},
		"another request with the key": {
			{name: "the first request", do: start, wantRun: true},
			{name: "another body", do: func(s Store, _ *string) (Started, error) {
				return s.Start(ctx, "k1", "act_2", Fingerprint([]byte("other")), time.Hour, time.Minute)
			}, wantErr: ErrConflict},
		},
	} {
		t.Run(name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			s := NewMemoryStore(func() time.Time { return now })
			var held string
			for _, st := range steps {
				now = now.Add(st.advance)
				got, err := st.do(s, &held)
				if !errors.Is(err, st.wantErr) {
					t.Fatalf("%s: err = %v, want %v", st.name, err, st.wantErr)
				}
				if got.Run != st.wantRun || string(got.Record.Result) != st.answer || got.Record.Terminal != (st.answer != "") {
					t.Fatalf("%s: %+v", st.name, got)
				}
				if got.Run {
					if got.Record.Runner == "" || got.Record.Runner == held || !got.Record.Running(now) || got.Record.ActivationID != "act_1" {
						t.Fatalf("%s: the run holds %+v", st.name, got.Record)
					}
					held = got.Record.Runner
				}
			}
		})
	}
}

// A held record lives at least as long as its hold, whatever its own TTL.
func TestAHeldRecordOutlivesItsHold(t *testing.T) {
	now := time.Unix(1000, 0)
	s := NewMemoryStore(func() time.Time { return now })
	ctx := context.Background()
	if got, err := s.Start(ctx, "k1", "act_1", "fp", time.Second, time.Minute); err != nil || !got.Run {
		t.Fatalf("start = %+v, %v", got, err)
	}
	now = now.Add(30 * time.Second)
	if got, err := s.Start(ctx, "k1", "act_1", "fp", time.Second, time.Minute); err != nil || got.Run {
		t.Fatalf("start during the hold = %+v, %v", got, err)
	}
}
