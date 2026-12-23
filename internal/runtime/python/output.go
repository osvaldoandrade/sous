package python

import (
	"bytes"
	"strings"
	"sync"
)

// maxLineBytes is the longest line of standard output or standard error kept
// whole; a longer one goes to the log in parts.
const maxLineBytes = 64 << 10

// lineWriter writes each line written to it, but an empty one, to the log of
// the function. What the interpreter writes on its descriptors 1 and 2
// arrives here: what the function writes through sys.stdout and sys.stderr
// goes over the bridge instead, and this is what is left, such as what
// Python prints when it fails.
type lineWriter struct {
	log     func(line string)
	pending []byte
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.pending = append(w.pending, p...)
	rest := w.pending
	for {
		i := bytes.IndexByte(rest, '\n')
		if i < 0 {
			break
		}
		w.emit(rest[:i])
		rest = rest[i+1:]
	}
	if len(rest) > maxLineBytes {
		w.emit(rest)
		rest = nil
	}
	w.pending = append(w.pending[:0], rest...)
	return len(p), nil
}

// flush writes what is left after the last line.
func (w *lineWriter) flush() {
	w.emit(w.pending)
	w.pending = nil
}

func (w *lineWriter) emit(line []byte) {
	if len(line) > 0 {
		w.log(string(line))
	}
}

// maxWaitingLines is how many lines an interpreter writes on a standard
// stream between two requests that wait for the next one; the rest is lost.
const maxWaitingLines = 64

// streamLog takes what an interpreter writes on one of its standard streams,
// from the goroutine that copies it: each line goes to the log of the request
// the interpreter serves, and what it writes between two requests waits for
// the next one. The stream of standard error keeps its end for the outcome of
// a request the interpreter did not answer.
type streamLog struct {
	mu    sync.Mutex
	lines lineWriter
	// log writes a line to the log of the request served now; nil between
	// requests.
	log     func(line string)
	waiting []string
	// tail is nil for standard output.
	tail *tailBuffer
}

// newStreamLog takes a standard stream, and keeps its end in tail when tail is
// not nil.
func newStreamLog(tail *tailBuffer) *streamLog {
	s := &streamLog{tail: tail}
	s.lines.log = s.deliver
	return s
}

func (s *streamLog) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tail != nil {
		_, _ = s.tail.Write(p)
	}
	return s.lines.Write(p)
}

// deliver writes a line to the log of the request served now, or keeps it for
// the next. s.mu is held.
func (s *streamLog) deliver(line string) {
	if s.log != nil {
		s.log(line)
		return
	}
	if len(s.waiting) < maxWaitingLines {
		s.waiting = append(s.waiting, line)
	}
}

// attach writes the lines to come to log, the log of the request the
// interpreter serves from now on, and the lines that waited for it first.
func (s *streamLog) attach(log func(line string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = log
	for _, line := range s.waiting {
		log(line)
	}
	s.waiting = nil
}

// detach writes what is left of a line to the log of the request that ends,
// and keeps the lines to come for the next one.
func (s *streamLog) detach() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lines.flush()
	s.log = nil
}

// forget lets go of the end of the stream kept so far.
func (s *streamLog) forget() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tail != nil {
		s.tail.buf = s.tail.buf[:0]
	}
}

// tailBuffer keeps the last bytes written to it, at most max: the end of
// what an interpreter that failed wrote, where Python reports why.
type tailBuffer struct {
	max int
	buf []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.buf = append(t.buf, p...)
	if len(t.buf) > 2*t.max {
		t.buf = append(t.buf[:0], t.buf[len(t.buf)-t.max:]...)
	}
	return len(p), nil
}

// String returns the last n bytes kept, at most, without the spaces around
// them.
func (t *tailBuffer) String(n int) string {
	kept := t.buf
	if len(kept) > n {
		kept = kept[len(kept)-n:]
	}
	return strings.TrimSpace(string(kept))
}
