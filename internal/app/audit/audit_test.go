package audit

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// history keeps the appended events of one tenant, newest first.
type history struct {
	events [][]byte
	ttls   []time.Duration
	listed []int
	err    error
}

func (h *history) AppendAuditEvent(_ context.Context, _, _ string, _ time.Time, event []byte, ttl time.Duration) error {
	if h.err != nil {
		return h.err
	}
	h.events = append([][]byte{event}, h.events...)
	h.ttls = append(h.ttls, ttl)
	return nil
}

func (h *history) ListAuditEvents(_ context.Context, _ string, limit int) ([][]byte, error) {
	h.listed = append(h.listed, limit)
	return h.events[:min(limit, len(h.events))], h.err
}

type sink struct {
	got []domain.AuditEvent
	err error
}

func (s *sink) Emit(_ context.Context, e domain.AuditEvent) error {
	s.got = append(s.got, e)
	return s.err
}

func (s *sink) Name() string { return "test" }

type warnings []string

func (w *warnings) Warn(_ context.Context, m string) { *w = append(*w, m) }

var clock = time.Date(2026, 12, 20, 10, 0, 0, 0, time.FixedZone("BRT", -3*3600))

func newRecorder(s Sink, h HistoryStore, l Logger, limit int) *Recorder {
	return NewRecorder(s, h, l, Options{HistoryLimit: limit, Now: func() time.Time { return clock }, NewID: func() string { return "evt_1" }})
}

func TestAfterCommitFillsWhatTheEventLacks(t *testing.T) {
	s, h := &sink{}, &history{}
	if err := newRecorder(s, h, nil, 0).AfterCommit(t.Context(), domain.AuditEvent{Tenant: "acme", Action: "schedule.create"}); err != nil {
		t.Fatal(err)
	}
	want := domain.AuditEvent{SchemaVersion: domain.AuditSchemaVersion, EventID: "evt_1", Timestamp: clock.UTC(), Tenant: "acme", Action: "schedule.create", Outcome: domain.AuditSuccess}
	if len(s.got) != 1 || s.got[0].EventID != want.EventID || !s.got[0].Timestamp.Equal(want.Timestamp) ||
		s.got[0].Timestamp.Location() != time.UTC || s.got[0].SchemaVersion != want.SchemaVersion || s.got[0].Outcome != want.Outcome {
		t.Fatalf("emitted %+v, want %+v", s.got, want)
	}
	if len(h.events) != 1 || !slices.Equal(h.ttls, []time.Duration{defaultHistoryTTL}) {
		t.Fatalf("history %d events, lifetimes %v", len(h.events), h.ttls)
	}
}

func TestEmitFailureRecordsAnError(t *testing.T) {
	s := &sink{}
	r := newRecorder(s, nil, nil, 0)
	for _, outcome := range []domain.AuditOutcome{"", domain.AuditSuccess, domain.AuditDenied} {
		if err := r.EmitFailure(t.Context(), domain.AuditEvent{Tenant: "acme", Outcome: outcome}); err != nil {
			t.Fatal(err)
		}
	}
	got := []domain.AuditOutcome{s.got[0].Outcome, s.got[1].Outcome, s.got[2].Outcome}
	if !slices.Equal(got, []domain.AuditOutcome{domain.AuditError, domain.AuditError, domain.AuditDenied}) {
		t.Fatalf("outcomes = %v", got)
	}
}

// The mutation is already durable: a sink or history that fails is logged,
// and only the sink's failure is returned.
func TestFailuresAfterTheCommitAreLogged(t *testing.T) {
	var logged warnings
	boom := errors.New("boom")
	r := newRecorder(&sink{err: boom}, &history{err: errors.New("full")}, &logged, 0)
	if err := r.AfterCommit(t.Context(), domain.AuditEvent{Tenant: "acme"}); !errors.Is(err, boom) {
		t.Fatalf("AfterCommit = %v, want the sink's error", err)
	}
	if len(logged) != 2 {
		t.Fatalf("logged %v, want the sink and the history", logged)
	}
	r = newRecorder(nil, &history{err: errors.New("full")}, nil, 0)
	if err := r.AfterCommit(t.Context(), domain.AuditEvent{Tenant: "acme"}); err != nil {
		t.Fatalf("a failing history fails the call: %v", err)
	}
}

func TestReadHistorySelectsAndCaps(t *testing.T) {
	h := &history{}
	r := newRecorder(nil, h, nil, 3)
	for i, actor := range []string{"ana", "bia", "ana", "bia"} {
		e := domain.AuditEvent{Tenant: "acme", Actor: actor, Action: "a", Timestamp: time.UnixMilli(int64(1000 * (i + 1)))}
		if err := r.AfterCommit(t.Context(), e); err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.ReadHistory(t.Context(), "acme", Query{Actor: "bia", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	// Only the latest three are looked at, and they come oldest first.
	if len(got) != 2 || got[0].Timestamp.UnixMilli() != 2000 || got[1].Timestamp.UnixMilli() != 4000 {
		t.Fatalf("events of bia = %+v", got)
	}
	if h.listed[0] != 3 {
		t.Fatalf("listed %d events, want the history limit", h.listed[0])
	}
	got, _ = r.ReadHistory(t.Context(), "acme", Query{SinceMS: 3000, Limit: 1})
	if len(got) != 1 || got[0].Timestamp.UnixMilli() != 4000 {
		t.Fatalf("latest since 3000 = %+v", got)
	}
	h.events = append([][]byte{[]byte("{")}, h.events...)
	if _, err := r.ReadHistory(t.Context(), "acme", Query{}); err == nil {
		t.Fatal("an event that does not decode is no error")
	}
}

type reader struct{ asked []Query }

func (r *reader) ReadHistory(_ context.Context, _ string, q Query) ([]domain.AuditEvent, error) {
	r.asked = append(r.asked, q)
	return nil, nil
}

func TestAPageHasALimit(t *testing.T) {
	rd := &reader{}
	h := NewHistory(rd)
	for _, limit := range []int{0, -1, MaxPage + 1, MaxPage, 7} {
		if _, err := h.Page(t.Context(), "acme", Query{Limit: limit}); err != nil {
			t.Fatal(err)
		}
	}
	var limits []int
	for _, q := range rd.asked {
		limits = append(limits, q.Limit)
	}
	if !slices.Equal(limits, []int{DefaultPage, DefaultPage, DefaultPage, MaxPage, 7}) {
		t.Fatalf("limits asked = %v", limits)
	}
	var csErr *cserrors.CSError
	if _, err := h.Page(t.Context(), "", Query{}); !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationFailed {
		t.Fatalf("a page without a tenant = %v", err)
	}
}

func TestWithoutAHistoryAPageIsEmpty(t *testing.T) {
	events, err := NewHistory(nil).Page(t.Context(), "acme", Query{})
	raw, _ := json.Marshal(events)
	if err != nil || string(raw) != "[]" {
		t.Fatalf("page = %s, %v; want an empty list", raw, err)
	}
}
