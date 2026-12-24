package python

import (
	"errors"
	goruntime "runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// These tests hold child to its order with a system made up here, so that
// they show on every system what the order rules out: that a process number is
// read once it is another process's. What waitid and the clock of a process
// do on Linux is for the tests of cpu_linux_test.go.

const (
	childPID = 4242
	// ours and others are the processor times of the interpreter and of the
	// process that gets its number next.
	ours   = 1 * time.Second
	others = 99 * time.Second
)

// numbers is a system with one process number, which the next process gets as
// soon as the interpreter is collected.
type numbers struct{ reused atomic.Bool }

func (n *numbers) clock(int) (time.Duration, error) {
	if n.reused.Load() {
		return others, nil
	}
	return ours, nil
}

func (n *numbers) collect() error {
	n.reused.Store(true)
	return nil
}

func ended() error { return nil }

// A read under way holds back the collection of the process, and ends with
// the time of the interpreter.
func TestAReadHoldsBackTheCollectionOfTheProcess(t *testing.T) {
	var system numbers
	c := newChild(nil)
	c.runs(childPID)
	reading, goOn := make(chan struct{}), make(chan struct{})
	read := make(chan time.Duration, 1)
	go func() {
		used, _ := c.measure(nil, func(pid int) (time.Duration, error) {
			close(reading)
			<-goOn
			return system.clock(pid)
		})
		read <- used
	}()
	<-reading

	over, collected := make(chan struct{}), make(chan struct{})
	go func() {
		_ = c.reap(func() error { close(over); return nil }, func() error {
			defer close(collected)
			return system.collect()
		})
	}()
	<-over
	select {
	case <-collected:
		t.Fatal("the process was collected while its processor time was read")
	case <-time.After(50 * time.Millisecond):
	}
	close(goOn)
	if used := <-read; used != ours {
		t.Fatalf("the read under way gave %v, the interpreter used %v", used, ours)
	}
	<-collected
}

// The number of the process is taken away before the process is collected: a
// read that comes the moment another process has the number does not reach the
// clock. The same read, with the process collected before its number is taken
// away, gives the time of the other process, which is what the order is for.
func TestTheNumberOfACollectedProcessIsNotRead(t *testing.T) {
	for name, tc := range map[string]struct {
		reap func(c *child, awaitEnd, collect func() error) error
		used time.Duration
		err  error
	}{
		"in the order of reap": {(*child).reap, 0, errChildGone},
		"collected first": {func(c *child, awaitEnd, collect func() error) error {
			_ = awaitEnd()
			err := collect()
			c.letGo()
			return err
		}, others, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var system numbers
			c := newChild(nil)
			c.runs(childPID)
			var used time.Duration
			var err error
			_ = tc.reap(c, ended, func() error {
				_ = system.collect()
				used, err = c.measure(nil, system.clock)
				return nil
			})
			if used != tc.used || !errors.Is(err, tc.err) {
				t.Fatalf("the read gave %v, %v, want %v, %v", used, err, tc.used, tc.err)
			}
		})
	}
}

// Reads that run at once with the end of the process give the time of the
// interpreter or nothing, never that of the process that got its number.
func TestReadsAtTheEndOfTheProcessNeverReadAnother(t *testing.T) {
	var before, refused atomic.Int64
	for range 2000 {
		var system numbers
		c := newChild(nil)
		c.runs(childPID)
		// The end comes once every reader is reading.
		var readers, reading sync.WaitGroup
		reading.Add(4)
		for range 4 {
			readers.Go(func() {
				first := sync.OnceFunc(reading.Done)
				defer first()
				for {
					used, err := c.measure(nil, func(pid int) (time.Duration, error) {
						first()
						// Leaves room for the collection to come between.
						goruntime.Gosched()
						return system.clock(pid)
					})
					switch {
					case errors.Is(err, errChildGone):
						refused.Add(1)
						return
					case used != ours:
						t.Errorf("a read gave %v, the time of another process", used)
						return
					}
					before.Add(1)
				}
			})
		}
		reading.Wait()
		_ = c.reap(ended, system.collect)
		readers.Wait()
	}
	if refused.Load() != 4*2000 || before.Load() < 4*2000 {
		t.Fatalf("%d readers were refused at the end and %d reads came before it, want %d and as many at least", refused.Load(), before.Load(), 4*2000)
	}
	t.Logf("%d reads came before the end of the process", before.Load())
}

// Where the end of the process cannot be awaited without collecting it, it is
// not measured any more, though it still runs.
func TestAProcessWhoseEndCannotBeAwaitedIsNotMeasured(t *testing.T) {
	c := newChild(nil)
	c.runs(childPID)
	want := errors.New("exit status 3")
	err := c.reap(func() error { return errors.New("no waitid") }, func() error {
		if _, err := c.measure(nil, func(int) (time.Duration, error) {
			t.Error("the clock was read")
			return 0, nil
		}); !errors.Is(err, errChildGone) {
			t.Errorf("measure = %v, want errChildGone", err)
		}
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("reap = %v, want what collecting the process returned", err)
	}
}

// A read waits for the process to run, whose number it does not have before,
// and gives up on one that never does.
func TestAReadWaitsForTheProcessToRun(t *testing.T) {
	calls := 0
	c := newChild(func() { calls++ })
	read := make(chan time.Duration, 1)
	go func() {
		used, _ := c.measure(nil, func(pid int) (time.Duration, error) { return time.Duration(pid), nil })
		read <- used
	}()
	c.runs(childPID)
	if used := <-read; used != childPID {
		t.Fatalf("the clock was read for process %d, want %d", used, childPID)
	}
	if calls != 1 {
		t.Fatalf("started was called %d times", calls)
	}

	never := make(chan struct{})
	close(never)
	if _, err := newChild(nil).measure(never, (&numbers{}).clock); !errors.Is(err, errChildGone) {
		t.Fatalf("measure of a process that never ran = %v, want errChildGone", err)
	}

	// A process nobody measures runs and ends all the same.
	var none *child
	none.runs(childPID)
	if err := none.reap(ended, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
}
