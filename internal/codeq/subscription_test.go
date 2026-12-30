package codeq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// stubConsumer is a work queue holding a fixed list of envelopes: however
// many consumers read it, each envelope is handed out once. Like the real
// provider it ends only with its context, which it cancels when drained.
type stubConsumer struct {
	envs   []Envelope
	mu     sync.Mutex
	active int
	done   context.CancelFunc
	tenant string
	// outcomes holds what the handler decided about each message, by its ID.
	outcomes map[string]messaging.Outcome
}

func (s *stubConsumer) next() (Envelope, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.envs) == 0 {
		return Envelope{}, false
	}
	env := s.envs[0]
	s.envs = s.envs[1:]
	s.active++
	return env, true
}

func (s *stubConsumer) finish(id string, outcome messaging.Outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.outcomes == nil {
		s.outcomes = map[string]messaging.Outcome{}
	}
	s.outcomes[id] = outcome
	s.active--
	if s.active == 0 && len(s.envs) == 0 {
		s.done()
	}
}

func (s *stubConsumer) ConsumeTopic(ctx context.Context, tenant, topic string, workers int, handler messaging.Handler) error {
	s.mu.Lock()
	s.tenant = tenant
	s.mu.Unlock()
	errs := make(chan error, workers)
	for range workers {
		go func() { errs <- s.work(ctx, handler) }()
	}
	var first error
	for range workers {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}

// work is one of the workers of the consumer: it hands the envelopes out one
// at a time.
func (s *stubConsumer) work(ctx context.Context, handler messaging.Handler) error {
	for {
		env, ok := s.next()
		if !ok {
			<-ctx.Done()
			return nil
		}
		outcome, err := handler(ctx, messaging.Delivery{Envelope: env, Number: 1})
		s.finish(env.ID, outcome)
		if err != nil {
			return err
		}
	}
}

func envelopeWithBody(t *testing.T, id, tenant, typ string, body any) Envelope {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}
	return Envelope{
		Schema: "cs.envelope.v1",
		ID:     id,
		Tenant: tenant,
		Type:   typ,
		Body:   raw,
		TSMS:   1,
	}
}

func TestParseFilterAcceptsAndRejects(t *testing.T) {
	cases := []struct {
		raw     string
		wantErr bool
	}{
		{"", false},
		{`event.tenant == "t_x"`, false},
		{`body.kind != "ignored"`, false},
		{`type == "InvocationRequest"`, false},
		{`body.user.id == "u1"`, false},
		{"invalid expression", true},
		{`body.kind = "x"`, true},
		{`body.kind == x`, true},
	}
	for _, tc := range cases {
		_, err := ParseFilter(tc.raw)
		if tc.wantErr && err == nil {
			t.Fatalf("ParseFilter(%q) expected error", tc.raw)
		}
		if !tc.wantErr && err != nil {
			t.Fatalf("ParseFilter(%q) unexpected error: %v", tc.raw, err)
		}
	}
}

func TestFilterMatches(t *testing.T) {
	env := envelopeWithBody(t, "msg_1", "t_abc123", "OrderCreated", map[string]any{
		"kind":   "premium",
		"amount": 42.0,
		"nested": map[string]any{"flag": true},
	})

	cases := []struct {
		raw  string
		want bool
	}{
		{"", true},
		{`event.tenant == "t_abc123"`, true},
		{`event.tenant != "t_other"`, true},
		{`type == "OrderCreated"`, true},
		{`type != "OrderCreated"`, false},
		{`body.kind == "premium"`, true},
		{`body.kind == "basic"`, false},
		{`body.kind != "basic"`, true},
		{`body.nested.flag == "true"`, true},
		{`body.amount == "42"`, true},
		{`body.missing == ""`, true},
		{`kind == "premium"`, true}, // unprefixed -> body
	}
	for _, tc := range cases {
		f, err := ParseFilter(tc.raw)
		if err != nil {
			t.Fatalf("ParseFilter(%q): %v", tc.raw, err)
		}
		if got := f.Matches(env); got != tc.want {
			t.Fatalf("Matches(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}
}

func TestRunSubscriptionOrderedPreservesOrder(t *testing.T) {
	const n = 100
	envs := make([]Envelope, n)
	for i := 0; i < n; i++ {
		envs[i] = envelopeWithBody(t, fmt.Sprintf("msg_%d", i), "t_abc123", "Type", map[string]any{"seq": i, "kind": "match"})
	}
	consumer := &stubConsumer{envs: envs}
	filter, _ := ParseFilter(`body.kind == "match"`)

	var got []int
	var mu sync.Mutex
	handler := func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		var body struct{ Seq int }
		if err := json.Unmarshal(d.Body, &body); err != nil {
			return messaging.Outcome{}, err
		}
		mu.Lock()
		got = append(got, body.Seq)
		mu.Unlock()
		return messaging.Outcome{}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	consumer.done = cancel
	if err := RunSubscription(ctx, consumer, "t_abc123", "topic", 1, filter, handler); err != nil {
		t.Fatalf("RunSubscription returned: %v", err)
	}
	if len(got) != n {
		t.Fatalf("expected %d activations, got %d", n, len(got))
	}
	for i, v := range got {
		if v != i {
			t.Fatalf("expected ordered seq[%d]=%d, got %d", i, i, v)
		}
	}
}

func TestRunSubscriptionUnorderedUsesConcurrency(t *testing.T) {
	const n = 50
	const concurrency = 4
	envs := make([]Envelope, n)
	for i := 0; i < n; i++ {
		envs[i] = envelopeWithBody(t, fmt.Sprintf("msg_%d", i), "t_abc123", "Type", map[string]any{"seq": i, "kind": "match"})
	}
	consumer := &stubConsumer{envs: envs}
	filter, _ := ParseFilter(`body.kind == "match"`)

	var inflight, peak int64
	var processed int64
	gate := make(chan struct{})
	var gateOnce sync.Once

	handler := func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		cur := atomic.AddInt64(&inflight, 1)
		for {
			p := atomic.LoadInt64(&peak)
			if cur <= p || atomic.CompareAndSwapInt64(&peak, p, cur) {
				break
			}
		}
		// Hold each worker until at least `concurrency` are in flight, then
		// allow them to drain. This proves the pool runs in parallel.
		if cur >= int64(concurrency) {
			gateOnce.Do(func() { close(gate) })
		} else {
			select {
			case <-gate:
			case <-time.After(2 * time.Second):
			}
		}
		atomic.AddInt64(&processed, 1)
		atomic.AddInt64(&inflight, -1)
		return messaging.Outcome{}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	consumer.done = cancel
	if err := RunSubscription(ctx, consumer, "t_abc123", "topic", concurrency, filter, handler); err != nil {
		t.Fatalf("RunSubscription returned: %v", err)
	}
	if got := atomic.LoadInt64(&processed); got != n {
		t.Fatalf("expected %d processed, got %d", n, got)
	}
	if got := atomic.LoadInt64(&peak); got < int64(concurrency) {
		t.Fatalf("expected peak inflight >= %d, got %d", concurrency, got)
	}
}

// A message the filter rejects is answered as skipped, so that it does not come
// back, and never reaches the handler. What the handler decides about the
// others reaches the queue as it is.
func TestRunSubscriptionFilterRejectsNonMatching(t *testing.T) {
	envs := []Envelope{
		envelopeWithBody(t, "msg_1", "t_abc123", "T", map[string]any{"kind": "yes"}),
		envelopeWithBody(t, "msg_2", "t_abc123", "T", map[string]any{"kind": "no"}),
		envelopeWithBody(t, "msg_3", "t_abc123", "T", map[string]any{"kind": "yes"}),
	}
	consumer := &stubConsumer{envs: envs}
	filter, _ := ParseFilter(`body.kind == "yes"`)

	decided := map[string]messaging.Outcome{
		"msg_1": {Result: map[string]any{"activation_id": "a1"}},
		"msg_3": {RetryAfter: 30 * time.Second},
	}
	var got []string
	var numbers []int
	handler := func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		got = append(got, d.ID)
		numbers = append(numbers, d.Number)
		return decided[d.ID], nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	consumer.done = cancel
	if err := RunSubscription(ctx, consumer, "t_abc123", "topic", 1, filter, handler); err != nil {
		t.Fatalf("RunSubscription returned: %v", err)
	}
	want := []string{"msg_1", "msg_3"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("filter rejection mismatch: got %v want %v", got, want)
	}
	if fmt.Sprint(numbers) != "[1 1]" {
		t.Fatalf("the handler saw the delivery numbers %v, want those of the queue", numbers)
	}
	skipped := messaging.Outcome{Result: map[string]any{"skipped": "filter"}}
	if got := consumer.outcomes["msg_2"]; !reflect.DeepEqual(got, skipped) {
		t.Fatalf("a rejected message was answered with %+v, want %+v", got, skipped)
	}
	for id, want := range decided {
		if got := consumer.outcomes[id]; !reflect.DeepEqual(got, want) {
			t.Fatalf("the queue got %+v for %s, want what the handler decided: %+v", got, id, want)
		}
	}
}

// dead is a consumer that cannot go on.
type dead struct{}

func (dead) ConsumeTopic(context.Context, string, string, int, messaging.Handler) error {
	return errors.New("no credential")
}

// A subscription whose consumer cannot go on must end, so that the caller
// restarts it.
func TestRunSubscriptionEndsWithItsConsumer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := RunSubscription(ctx, dead{}, "t_abc123", "topic", 3, nil, func(context.Context, messaging.Delivery) (messaging.Outcome, error) {
		return messaging.Outcome{}, nil
	})
	if err == nil || ctx.Err() != nil {
		t.Fatalf("error = %v, context = %v", err, ctx.Err())
	}
	if RunSubscription(ctx, nil, "t", "x", 1, nil, nil) == nil || RunSubscription(ctx, dead{}, "t", "x", 1, nil, nil) == nil {
		t.Fatal("a subscription without a consumer or a handler was accepted")
	}
}
