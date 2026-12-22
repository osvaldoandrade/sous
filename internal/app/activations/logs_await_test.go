package activations

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

// growing is a log that a test writes while a reader waits for it: the lines
// stored so far, whether it is whole, and a count of the reads.
type growing struct {
	store
	mu    sync.Mutex
	whole bool
	reads int
	// after, when set, is called at each read with its number.
	after func(read int)
}

func (g *growing) ListLogs(_ context.Context, _, _ string, offset, limit int64) (LogPage, error) {
	g.mu.Lock()
	g.reads++
	read, after := g.reads, g.after
	g.mu.Unlock()
	if after != nil {
		after(read)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	end := min(int64(len(g.lines)), offset+limit)
	if offset >= end {
		return LogPage{Lines: []string{}, Next: offset, End: g.whole}, nil
	}
	return LogPage{Lines: g.lines[offset:end], Next: end, End: g.whole && end == int64(len(g.lines))}, nil
}

func (g *growing) write(whole bool, lines ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lines = append(g.lines, lines...)
	g.whole = whole
}

func (g *growing) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.reads
}

// A reader that waits for a log gets the page as soon as it holds a line,
// read again by polling, and only the lines from its offset on.
func TestAwaitLogsReturnsOnceThereIsALine(t *testing.T) {
	g := &growing{store: store{lines: []string{"[info] old"}}}
	g.after = func(read int) {
		if read == 3 {
			g.write(false, "[info] new")
		}
	}
	s := New(g, WithLogPolling(time.Millisecond, 2*time.Millisecond))
	page, err := s.AwaitLogs(context.Background(), "t", "a1", 1, 10, 5*time.Second)
	if err != nil || !slices.Equal(page.Lines, []string{"[info] new"}) || page.First != 1 || page.Next != 2 || page.EOF {
		t.Fatalf("page = %+v, %v", page, err)
	}
	if g.count() != 3 {
		t.Fatalf("%d reads of the log", g.count())
	}
}

// A log that becomes whole without a line more ends the wait with EOF.
func TestAwaitLogsReturnsAtTheEndOfTheLog(t *testing.T) {
	g := &growing{store: store{lines: []string{"a"}}}
	g.after = func(read int) {
		if read == 2 {
			g.write(true)
		}
	}
	page, err := New(g, WithLogPolling(time.Millisecond, time.Millisecond)).AwaitLogs(context.Background(), "t", "a1", 1, 10, 5*time.Second)
	if err != nil || len(page.Lines) != 0 || !page.EOF || page.Next != 1 {
		t.Fatalf("page = %+v, %v", page, err)
	}
}

// A page that has a line, or ends the log, is answered at once, and a read
// without a wait is a page as Logs reads it.
func TestAwaitLogsDoesNotWaitWhenThereIsNoNeed(t *testing.T) {
	for name, g := range map[string]*growing{
		"a line":    {store: store{lines: []string{"a"}}},
		"the end":   {store: store{lines: []string{}}, whole: true},
		"no wait":   {store: store{lines: []string{}}},
		"past wait": {store: store{lines: []string{}}},
	} {
		wait := 5 * time.Second
		if name == "no wait" {
			wait = 0
		}
		if name == "past wait" {
			wait = -time.Second
		}
		page, err := New(g, WithLogPolling(time.Hour, time.Hour)).AwaitLogs(context.Background(), "t", "a1", 0, 10, wait)
		if err != nil || g.count() != 1 {
			t.Errorf("%s: %+v, %v after %d reads", name, page, err, g.count())
		}
	}
}

// The wait is over at its end, with an empty page of a log that goes on.
func TestAwaitLogsEndsWithItsWait(t *testing.T) {
	g := &growing{store: store{lines: []string{}}}
	began := time.Now()
	page, err := New(g, WithLogPolling(time.Millisecond, 5*time.Millisecond)).AwaitLogs(context.Background(), "t", "a1", 0, 10, 60*time.Millisecond)
	if err != nil || len(page.Lines) != 0 || page.EOF {
		t.Fatalf("page = %+v, %v", page, err)
	}
	if took := time.Since(began); took < 60*time.Millisecond || g.count() < 3 {
		t.Fatalf("the wait took %v and %d reads", took, g.count())
	}
}

// The activation finishing in this process ends a wait between two polls.
func TestAwaitLogsReadsAgainWhenTheActivationFinishes(t *testing.T) {
	g := &growing{store: store{lines: []string{}}}
	hub := &Hub{}
	s := New(g, WithWatcher(hub), WithLogPolling(time.Hour, time.Hour))
	go func() {
		for g.count() < 1 {
			time.Sleep(time.Millisecond)
		}
		g.write(true, "[info] all")
		hub.Finished("t", "a1")
	}()
	page, err := s.AwaitLogs(context.Background(), "t", "a1", 0, 10, 5*time.Second)
	if err != nil || !slices.Equal(page.Lines, []string{"[info] all"}) || !page.EOF {
		t.Fatalf("page = %+v, %v", page, err)
	}
}

// A reader that goes away ends its wait with the error of its context.
func TestAwaitLogsEndsWithItsContext(t *testing.T) {
	g := &growing{store: store{lines: []string{}}}
	ctx, cancel := context.WithCancel(context.Background())
	g.after = func(read int) {
		if read == 2 {
			cancel()
		}
	}
	_, err := New(g, WithLogPolling(time.Millisecond, time.Millisecond)).AwaitLogs(ctx, "t", "a1", 0, 10, 5*time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}
