package audit

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// history keeps the appended events of one tenant, newest first. A position
// in it is the index of the event a page starts at.
type history struct {
	events [][]byte
	ttls   []time.Duration
	asked  []domain.AuditFilter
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

func (h *history) ListAuditEvents(_ context.Context, _ string, filter domain.AuditFilter, after string, limit int) ([]domain.AuditEvent, string, error) {
	h.asked = append(h.asked, filter)
	start, _ := strconv.Atoi(after)
	var out []domain.AuditEvent
	for i := start; i < len(h.events); i++ {
		var e domain.AuditEvent
		if err := json.Unmarshal(h.events[i], &e); err != nil {
			return nil, "", err
		}
		if !filter.Selects(e) {
			continue
		}
		if len(out) == limit {
			return out, strconv.Itoa(i), h.err
		}
		out = append(out, e)
	}
	return out, "", h.err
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

// A page holds the events the query selects, newest first, and its cursor
// leads to the rest: no event is skipped.
func TestReadHistoryWalksTheSelectedEventsNewestFirst(t *testing.T) {
	h := &history{}
	r := newRecorder(nil, h, nil, 3)
	for i, actor := range []string{"ana", "bia", "ana", "bia", "bia"} {
		e := domain.AuditEvent{Tenant: "acme", Actor: actor, Action: "a", Timestamp: time.UnixMilli(int64(1000 * (i + 1)))}
		if err := r.AfterCommit(t.Context(), e); err != nil {
			t.Fatal(err)
		}
	}
	var seen []int64
	q := Query{Actor: "bia", Page: paging.Request{Limit: 2}}
	for pages := 0; ; pages++ {
		page, err := r.ReadHistory(t.Context(), "acme", q)
		if err != nil || pages > 3 {
			t.Fatalf("page %d: %+v, %v", pages, page, err)
		}
		for _, e := range page.Events {
			seen = append(seen, e.Timestamp.UnixMilli())
		}
		if page.Next == "" {
			break
		}
		if q.Page, err = paging.Parse("2", page.Next); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(seen, []int64{5000, 4000, 2000}) {
		t.Fatalf("events of bia = %v, want 5000, 4000, 2000", seen)
	}
	if h.asked[0].Actor != "bia" || h.asked[0].Scan != 3 {
		t.Fatalf("asked the store for %+v, want the actor and the history limit", h.asked[0])
	}
	page, err := r.ReadHistory(t.Context(), "acme", Query{SinceMS: 3000, Page: paging.Request{Limit: 1}})
	if err != nil || len(page.Events) != 1 || page.Events[0].Timestamp.UnixMilli() != 5000 || page.Next == "" {
		t.Fatalf("the newest since 3000 = %+v, %v", page, err)
	}
	h.events = append([][]byte{[]byte("{")}, h.events...)
	if _, err := r.ReadHistory(t.Context(), "acme", Query{}); err == nil {
		t.Fatal("a history that fails to read is no error")
	}
}

type reader struct{ asked []Query }

func (r *reader) ReadHistory(_ context.Context, _ string, q Query) (HistoryPage, error) {
	r.asked = append(r.asked, q)
	return HistoryPage{Next: "next"}, nil
}

func TestAPageNeedsATenantAndATimeFrom1970(t *testing.T) {
	rd := &reader{}
	h := NewHistory(rd)
	page, err := h.Page(t.Context(), "acme", Query{Actor: "ana", Page: paging.Request{Limit: 7}})
	if err != nil || page.Next != "next" || page.Events == nil || len(rd.asked) != 1 || rd.asked[0].Page.Limit != 7 {
		t.Fatalf("page = %+v, %v; asked %+v", page, err, rd.asked)
	}
	for _, q := range []Query{{SinceMS: -1}} {
		if _, err := h.Page(t.Context(), "acme", q); codeOf(err) != cserrors.CSValidationFailed {
			t.Fatalf("a page of %+v = %v", q, err)
		}
	}
	if _, err := h.Page(t.Context(), "", Query{}); codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("a page without a tenant = %v", err)
	}
}

func codeOf(err error) cserrors.Code {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		return csErr.Code
	}
	return ""
}

func TestWithoutAHistoryAPageIsEmpty(t *testing.T) {
	page, err := NewHistory(nil).Page(t.Context(), "acme", Query{})
	raw, _ := json.Marshal(page.Events)
	if err != nil || string(raw) != "[]" || page.Next != "" {
		t.Fatalf("page = %s %q, %v; want an empty list", raw, page.Next, err)
	}
}
