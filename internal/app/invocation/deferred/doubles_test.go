package deferred

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// store is a storage double. Each write of many activations waits for gate,
// when there is one, and then for the error that fail gives, when there is
// one, before it keeps what it wrote.
type store struct {
	mu sync.Mutex
	// batches are the activations of each write of many, by ID.
	batches [][]string
	// alone are the activations written one at a time, as the durable
	// recorder writes them.
	alone   []string
	written map[string]domain.FinishedActivation
	calls   []string

	gate    chan struct{}
	entered chan struct{}
	fail    func(recs []domain.FinishedActivation) error
	sleep   time.Duration
}

func newStore() *store {
	return &store{written: map[string]domain.FinishedActivation{}, entered: make(chan struct{}, 1000)}
}

func ids(recs []domain.FinishedActivation) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = r.Activation.ActivationID
	}
	return out
}

func (s *store) RecordActivations(ctx context.Context, recs []domain.FinishedActivation) error {
	s.entered <- struct{}{}
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.sleep > 0 {
		time.Sleep(s.sleep)
	}
	if s.fail != nil {
		if err := s.fail(recs); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batches = append(s.batches, ids(recs))
	for _, r := range recs {
		s.written[r.Activation.ActivationID] = r
	}
	return nil
}

func (s *store) StartActivation(context.Context, domain.Activation, time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "start")
	return true, nil
}

func (s *store) CompleteActivation(context.Context, domain.Activation, time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "complete")
	return true, nil
}

func (s *store) RecordActivation(_ context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
	if s.sleep > 0 {
		time.Sleep(s.sleep)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "record")
	s.alone = append(s.alone, rec.ActivationID)
	s.written[rec.ActivationID] = domain.FinishedActivation{Activation: rec, Logs: logs, TTL: ttl}
	return nil
}

func (s *store) SaveActivationLogs(context.Context, domain.Activation, []string, time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "logs")
	return nil
}

// has reports whether the activation is on record.
func (s *store) has(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.written[id]
	return ok
}

func (s *store) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.written)
}

func (s *store) batchSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int, len(s.batches))
	for i, b := range s.batches {
		out[i] = len(b)
	}
	return out
}

func (s *store) aloneIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.alone...)
}

// metrics keeps what a Recorder measures.
type metrics struct {
	mu        sync.Mutex
	depths    []int
	written   []int
	lags      []time.Duration
	fallbacks map[string]int
	failed    int
}

func newMetrics() *metrics { return &metrics{fallbacks: map[string]int{}} }

func (m *metrics) ActivationQueue(depth int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.depths = append(m.depths, depth)
}

func (m *metrics) ActivationsWritten(records int, lag time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.written = append(m.written, records)
	m.lags = append(m.lags, lag)
}

func (m *metrics) ActivationFallback(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fallbacks[reason]++
}

func (m *metrics) ActivationsFailed(records int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed += records
}

func (m *metrics) snapshot() (written int, fallbacks map[string]int, failed int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, n := range m.written {
		written += n
	}
	copied := map[string]int{}
	for k, v := range m.fallbacks {
		copied[k] = v
	}
	return written, copied, m.failed
}

// logger keeps what a Recorder logs.
type logger struct {
	mu    sync.Mutex
	lines []string
}

func (l *logger) Error(_ context.Context, message string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, message)
}

func (l *logger) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

// record is the record of a finished activation that may be written after
// the answer.
func record(id string) invocation.Record {
	return invocation.Record{
		Activation: domain.Activation{ActivationID: id, Tenant: "acme", Function: "pay", Status: "success"},
		Logs:       []string{"a line of " + id},
		TTL:        time.Hour,
		Deferred:   true,
	}
}

// eventually waits until check holds.
func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("not %s after 5s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// entered waits until the store took n more writes of many.
func (s *store) waitEntered(t *testing.T, n int) {
	t.Helper()
	for range n {
		select {
		case <-s.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("no write reached the store")
		}
	}
}

func finish(t *testing.T, r invocation.Recorder, rec invocation.Record) {
	t.Helper()
	if err := r.Finish(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
}

var errDown = errors.New("the storage is down")

func named(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return out
}
