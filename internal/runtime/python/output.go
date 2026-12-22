package python

import (
	"bytes"
	"strings"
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
