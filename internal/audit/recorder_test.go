package audit

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	appaudit "github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// page asks for up to limit events, from the first.
func page(limit int) paging.Request { return paging.Request{Limit: limit} }

// fakeIndex implements HistoryStore in memory.
type fakeIndex struct {
	mu     sync.Mutex
	events map[string][][]byte
}

func newFakeIndex() *fakeIndex { return &fakeIndex{events: map[string][][]byte{}} }

func (f *fakeIndex) AppendAuditEvent(_ context.Context, tenant, eventID string, at time.Time, event []byte, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if eventID == "" || at.IsZero() || ttl <= 0 {
		return errors.New("an event needs an ID, a time and a lifetime")
	}
	f.events[tenant] = append([][]byte{event}, f.events[tenant]...)
	return nil
}

// ListAuditEvents pages the events of a tenant, newest first, as the storage
// does: a position is the index of the event a page starts at, and a page
// looks at no more than filter.Scan events, or limit+1.
func (f *fakeIndex) ListAuditEvents(_ context.Context, tenant string, filter domain.AuditFilter, after string, limit int) ([]domain.AuditEvent, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	events := f.events[tenant]
	start, _ := strconv.Atoi(after)
	end := min(len(events), start+max(filter.Scan, limit+1))
	var out []domain.AuditEvent
	for i := start; i < end; i++ {
		var e domain.AuditEvent
		if err := json.Unmarshal(events[i], &e); err != nil {
			return nil, "", err
		}
		if !filter.Selects(e) {
			continue
		}
		if len(out) == limit {
			return out, strconv.Itoa(i), nil
		}
		out = append(out, e)
	}
	if end < len(events) {
		return out, strconv.Itoa(end), nil
	}
	return out, "", nil
}

type fakeLogger struct {
	warns []string
}

func (l *fakeLogger) Warn(_ context.Context, msg string) { l.warns = append(l.warns, msg) }

// fakeSink keeps a copy of emitted events for assertions.
type fakeSink struct {
	mu      sync.Mutex
	emitted []Event
	err     error
}

func (s *fakeSink) Emit(_ context.Context, ev Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.emitted = append(s.emitted, ev)
	return s.err
}

func (s *fakeSink) Name() string { return "fake" }
func (s *fakeSink) Close() error { return nil }

func TestRecorderAfterCommitFills(t *testing.T) {
	sink := &fakeSink{}
	idx := newFakeIndex()
	rec := NewRecorder(sink, idx, nil, time.Minute, 100)
	ev := Event{Tenant: "t1", Actor: "u1", Action: "function.publish", Resource: "fn://t1/ns/f@v1"}
	if err := rec.AfterCommit(context.Background(), ev); err != nil {
		t.Fatalf("AfterCommit: %v", err)
	}
	if len(sink.emitted) != 1 {
		t.Fatalf("expected 1 emit, got %d", len(sink.emitted))
	}
	got := sink.emitted[0]
	if got.EventID == "" {
		t.Fatalf("EventID not populated")
	}
	if got.SchemaVersion != SchemaVersion {
		t.Fatalf("schema_version=%q", got.SchemaVersion)
	}
	if got.Timestamp.IsZero() {
		t.Fatalf("timestamp not populated")
	}
	if got.Outcome != OutcomeSuccess {
		t.Fatalf("outcome=%q", got.Outcome)
	}

	read, err := rec.ReadHistory(context.Background(), "t1", appaudit.Query{Page: page(100)})
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	history := read.Events
	if len(history) != 1 {
		t.Fatalf("history length=%d", len(history))
	}
	if history[0].Action != "function.publish" {
		t.Fatalf("history action=%q", history[0].Action)
	}
}

func TestRecorderEmitFailureMarksError(t *testing.T) {
	sink := &fakeSink{}
	rec := NewRecorder(sink, nil, nil, 0, 0)
	ev := Event{Tenant: "t1", Action: "function.delete", Resource: "fn://t1/ns/f"}
	if err := rec.EmitFailure(context.Background(), ev); err != nil {
		t.Fatalf("EmitFailure: %v", err)
	}
	if sink.emitted[0].Outcome != OutcomeError {
		t.Fatalf("expected error outcome, got %q", sink.emitted[0].Outcome)
	}
}

func TestRecorderHistoryFiltering(t *testing.T) {
	rec := NewRecorder(nil, newFakeIndex(), nil, time.Minute, 100)
	ctx := context.Background()
	mustEmit := func(actor, action string, atMS int64) {
		ev := Event{Tenant: "t1", Actor: actor, Action: action, Resource: "fn://t1/ns/f", Timestamp: time.UnixMilli(atMS), Outcome: OutcomeSuccess}
		if err := rec.AfterCommit(ctx, ev); err != nil {
			t.Fatalf("AfterCommit: %v", err)
		}
	}
	mustEmit("u1", "function.publish", 1000)
	mustEmit("u1", "function.delete", 2000)
	mustEmit("u2", "function.publish", 3000)

	read := func(q appaudit.Query) ([]Event, error) {
		p, err := rec.ReadHistory(ctx, "t1", q)
		return p.Events, err
	}
	all, err := read(appaudit.Query{Page: page(100)})
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	// The history is read newest first, so that its cursor walks back in
	// time.
	if len(all) != 3 || all[0].Timestamp.UnixMilli() != 3000 || all[1].Timestamp.UnixMilli() != 2000 || all[2].Timestamp.UnixMilli() != 1000 {
		t.Fatalf("all = %+v, want three events, newest first", all)
	}

	since, err := read(appaudit.Query{SinceMS: 1500, Page: page(100)})
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(since) != 2 {
		t.Fatalf("since len=%d", len(since))
	}

	byActor, err := read(appaudit.Query{Actor: "u2", Page: page(100)})
	if err != nil {
		t.Fatalf("byActor: %v", err)
	}
	if len(byActor) != 1 || byActor[0].Actor != "u2" {
		t.Fatalf("byActor: %+v", byActor)
	}

	byAction, err := read(appaudit.Query{Action: "function.publish", Page: page(100)})
	if err != nil {
		t.Fatalf("byAction: %v", err)
	}
	if len(byAction) != 2 {
		t.Fatalf("byAction len=%d", len(byAction))
	}

	capped, err := read(appaudit.Query{Page: page(1)})
	if err != nil {
		t.Fatalf("capped: %v", err)
	}
	if len(capped) != 1 {
		t.Fatalf("capped len=%d", len(capped))
	}
	// Cap returns the most recent entries.
	if capped[0].Actor != "u2" {
		t.Fatalf("capped actor=%q", capped[0].Actor)
	}
}

func TestRecorderHistoryTenantScoping(t *testing.T) {
	rec := NewRecorder(nil, newFakeIndex(), nil, time.Minute, 100)
	ctx := context.Background()
	emit := func(tenant string) {
		ev := Event{Tenant: tenant, Actor: "u", Action: "function.publish", Resource: "fn://" + tenant + "/ns/f"}
		if err := rec.AfterCommit(ctx, ev); err != nil {
			t.Fatalf("AfterCommit: %v", err)
		}
	}
	emit("a")
	emit("a")
	emit("b")

	pageA, _ := rec.ReadHistory(ctx, "a", appaudit.Query{Page: page(100)})
	a := pageA.Events
	if len(a) != 2 {
		t.Fatalf("tenant a expected 2, got %d", len(a))
	}
	pageB, _ := rec.ReadHistory(ctx, "b", appaudit.Query{Page: page(100)})
	if b := pageB.Events; len(b) != 1 {
		t.Fatalf("tenant b expected 1, got %d", len(b))
	}
	for _, ev := range a {
		if ev.Tenant != "a" {
			t.Fatalf("cross-tenant leak: %+v", ev)
		}
	}
}

// The history limit bounds how many stored events a page looks at: a page
// that reaches it stops short, and its cursor leads on to the older events,
// which stay readable.
func TestRecorderHistoryLimitBoundsAPage(t *testing.T) {
	rec := NewRecorder(nil, newFakeIndex(), nil, time.Minute, 3)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		ev := Event{Tenant: "t1", Actor: "u", Action: "function.publish", Resource: "fn://t1/ns/f", Timestamp: time.UnixMilli(int64(i + 1))}
		if i == 0 {
			ev.Action = "function.create"
		}
		if err := rec.AfterCommit(ctx, ev); err != nil {
			t.Fatalf("AfterCommit %d: %v", i, err)
		}
	}
	q := appaudit.Query{Action: "function.create", Page: page(1)}
	first, err := rec.ReadHistory(ctx, "t1", q)
	if err != nil || len(first.Events) != 0 || first.Next == "" {
		t.Fatalf("the first page = %+v, %v; want no event and a cursor, after 3 events", first, err)
	}
	if q.Page, err = paging.Parse("1", first.Next); err != nil {
		t.Fatal(err)
	}
	second, err := rec.ReadHistory(ctx, "t1", q)
	if err != nil || len(second.Events) != 1 || second.Events[0].Action != "function.create" || second.Next != "" {
		t.Fatalf("the second page = %+v, %v; want the oldest event and no cursor", second, err)
	}
}

func TestRecorderSinkFailureWarns(t *testing.T) {
	sink := &fakeSink{err: errors.New("boom")}
	logger := &fakeLogger{}
	rec := NewRecorder(sink, nil, logger, 0, 0)
	ev := Event{Tenant: "t1", Action: "function.publish"}
	// AfterCommit returns the sink error so callers can metric on it,
	// but the kv mutation is already durable so the caller ignores it.
	if err := rec.AfterCommit(context.Background(), ev); err == nil {
		t.Fatalf("expected error from failing sink")
	}
	if len(logger.warns) == 0 {
		t.Fatalf("expected SinkLag warning")
	}
}

func TestRecorderHandlesNilDependencies(t *testing.T) {
	rec := NewRecorder(nil, nil, nil, 0, 0)
	if err := rec.AfterCommit(context.Background(), Event{Tenant: "t1", Action: "x"}); err != nil {
		t.Fatalf("AfterCommit with nil sink/index: %v", err)
	}
	out, err := rec.ReadHistory(context.Background(), "t1", appaudit.Query{Page: page(100)})
	if err != nil {
		t.Fatalf("ReadHistory nil index: %v", err)
	}
	if out.Events != nil || out.Next != "" {
		t.Fatalf("expected nil history without index, got %+v", out)
	}
}
