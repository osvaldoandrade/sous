package python

import (
	"slices"
	"strings"
	"testing"
)

// What an interpreter writes on a standard stream is the log of the request
// it serves: a line it ends after the request ended, or writes between two
// requests, is the next one's; a line left without its end is the log of the
// request that wrote it; the end kept for a failure starts with the request;
// and what waits between requests is bounded.
func TestWhatAnInterpreterWritesIsTheLogOfTheRequestItServes(t *testing.T) {
	tail := &tailBuffer{max: 1024}
	s := newStreamLog(tail)
	var first, second []string
	_, _ = s.Write([]byte("as it started\n"))
	s.attach(func(line string) { first = append(first, line) })
	_, _ = s.Write([]byte("one\nno end"))
	s.detach()
	_, _ = s.Write([]byte("between\n"))
	s.forget()
	s.attach(func(line string) { second = append(second, line) })
	_, _ = s.Write([]byte("two\n"))
	s.detach()
	if want := []string{"as it started", "one", "no end"}; !slices.Equal(first, want) {
		t.Fatalf("the first request logged %q, want %q", first, want)
	}
	if want := []string{"between", "two"}; !slices.Equal(second, want) {
		t.Fatalf("the second request logged %q, want %q", second, want)
	}
	if got := tail.String(1024); got != "two" {
		t.Fatalf("the end kept for the second request is %q", got)
	}

	_, _ = s.Write([]byte(strings.Repeat("waits\n", 2*maxWaitingLines)))
	var third []string
	s.attach(func(line string) { third = append(third, line) })
	if len(third) != maxWaitingLines {
		t.Fatalf("%d lines waited for the next request, at most %d may", len(third), maxWaitingLines)
	}
}
