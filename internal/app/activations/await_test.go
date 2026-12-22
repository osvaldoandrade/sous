package activations

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// progress is the record of one activation, which a test moves on while a
// reader waits, and a count of the reads.
type progress struct {
	store
	mu     sync.Mutex
	status string
	reads  int
	// after, when set, is called at each read with its number.
	after func(read int)
}

func (p *progress) GetActivation(_ context.Context, tenant, id string) (domain.Activation, error) {
	p.mu.Lock()
	p.reads++
	read, after := p.reads, p.after
	p.mu.Unlock()
	if after != nil {
		after(read)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if id != "a1" {
		return domain.Activation{}, domain.NotFound("activation")
	}
	return domain.Activation{ActivationID: id, Tenant: tenant, Status: p.status}, nil
}

func (p *progress) set(status string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.status = status
}

func (p *progress) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reads
}

// A reader that waits gets the record as soon as the activation finished,
// read by polling when nothing tells it sooner.
func TestAwaitPollsUntilTheActivationFinished(t *testing.T) {
	p := &progress{status: domain.ActivationQueued}
	p.after = func(read int) {
		switch read {
		case 2:
			p.set(domain.ActivationRunning)
		case 4:
			p.set("success")
		}
	}
	s := New(p, WithPolling(time.Millisecond, 4*time.Millisecond))
	rec, err := s.Await(context.Background(), "t", "a1", 5*time.Second)
	if err != nil || rec.Status != "success" || p.count() != 4 {
		t.Fatalf("Await = %+v, %v after %d reads", rec, err, p.count())
	}
}

// A wait that ends before the activation answers 200 with what the record
// says then; a wait of nothing reads once; a missing activation is reported
// at once.
func TestAwaitEndsWithTheWait(t *testing.T) {
	p := &progress{status: domain.ActivationRunning}
	s := New(p, WithPolling(time.Millisecond, 2*time.Millisecond))
	start := time.Now()
	rec, err := s.Await(context.Background(), "t", "a1", 50*time.Millisecond)
	if err != nil || rec.Status != domain.ActivationRunning || time.Since(start) < 50*time.Millisecond {
		t.Fatalf("Await = %+v, %v after %v", rec, err, time.Since(start))
	}
	p.reads = 0
	if rec, err := s.Await(context.Background(), "t", "a1", 0); err != nil || rec.Status != domain.ActivationRunning || p.count() != 1 {
		t.Fatalf("no wait: %+v, %v, %d reads", rec, err, p.count())
	}
	start = time.Now()
	if _, err := s.Await(context.Background(), "t", "missing", time.Minute); !errors.Is(err, domain.ErrNotFound) || time.Since(start) > time.Second {
		t.Fatalf("a missing activation: %v after %v", err, time.Since(start))
	}
}

// A reader whose caller goes away stops waiting.
func TestAwaitStopsWithItsCaller(t *testing.T) {
	p := &progress{status: domain.ActivationRunning}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := New(p).Await(ctx, "t", "a1", time.Minute); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Await = %v", err)
	}
}

// A wait is cut to MaxWait, and one below nothing is none.
func TestAWaitIsAtMostAMinute(t *testing.T) {
	for asked, want := range map[time.Duration]time.Duration{-time.Second: 0, 0: 0, 30 * time.Second: 30 * time.Second, time.Minute: time.Minute, time.Hour: time.Minute} {
		if got := WaitOf(asked); got != want {
			t.Errorf("WaitOf(%v) = %v, want %v", asked, got, want)
		}
	}
}

// An invoker in the same process tells the reader that the activation
// finished, which reads it at once instead of at its next poll.
func TestAwaitLearnsFromTheHub(t *testing.T) {
	p := &progress{status: domain.ActivationRunning}
	hub := &Hub{}
	s := New(p, WithWatcher(hub), WithPolling(time.Hour, time.Hour))
	go func() {
		for p.count() == 0 {
			time.Sleep(time.Millisecond)
		}
		p.set("error")
		hub.Finished("t", "other")
		hub.Finished("t", "a1")
	}()
	start := time.Now()
	rec, err := s.Await(context.Background(), "t", "a1", 10*time.Second)
	if err != nil || rec.Status != "error" || time.Since(start) > 5*time.Second || p.count() != 2 {
		t.Fatalf("Await = %+v, %v after %v and %d reads", rec, err, time.Since(start), p.count())
	}
	if len(hub.watchers) != 0 {
		t.Fatalf("watches left behind: %v", hub.watchers)
	}
}

// A watch that ends without news leaves nothing behind, and a nil Hub tells
// nobody.
func TestTheHubForgetsEndedWatches(t *testing.T) {
	hub := &Hub{}
	ch, stop := hub.Watch("t", "a1")
	_, stopOther := hub.Watch("t", "a1")
	stop()
	stopOther()
	hub.Finished("t", "a1")
	select {
	case <-ch:
		t.Fatal("an ended watch was told")
	default:
	}
	if len(hub.watchers) != 0 {
		t.Fatalf("watches left behind: %v", hub.watchers)
	}
	var none *Hub
	never, stopNone := none.Watch("t", "a1")
	none.Finished("t", "a1")
	stopNone()
	select {
	case <-never:
		t.Fatal("a nil hub told")
	default:
	}
}
