package python

import (
	"bytes"
	"strings"
)

// boundedBuffer accumulates child stdio bytes up to a hard cap and
// records whether the cap was hit so the caller can flag truncation
// on the ExecutionOutput. It deliberately does not panic or fail the
// write — exec.Cmd will keep feeding bytes until the child exits, and
// dropping them is safer than tearing the process down mid-write.
type boundedBuffer struct {
	buf       bytes.Buffer
	max       int
	truncated bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if b.max <= 0 || b.buf.Len()+len(p) <= b.max {
		return b.buf.Write(p)
	}
	remaining := b.max - b.buf.Len()
	if remaining > 0 {
		b.buf.Write(p[:remaining])
	}
	b.truncated = true
	// Tell the caller we accepted the full slice so exec.Cmd does not
	// retry. The bytes beyond the cap are simply dropped; that matches
	// cs-js boundedBuffer semantics where Truncated() is the signal.
	return len(p), nil
}

func (b *boundedBuffer) Bytes() []byte   { return b.buf.Bytes() }
func (b *boundedBuffer) Truncated() bool { return b.truncated }

// Lines returns stderr split into log lines. Empty trailing lines are
// dropped so the activation log doesn't carry a phantom "" line after
// every newline-terminated print.
func (b *boundedBuffer) Lines() []string {
	if b.buf.Len() == 0 {
		return nil
	}
	parts := strings.Split(b.buf.String(), "\n")
	out := make([]string, 0, len(parts))
	for _, line := range parts {
		if line == "" {
			continue
		}
		out = append(out, line)
	}
	return out
}

// TailString returns the last n bytes of the buffer as a string. Used
// to bound the error message we surface in the activation record when
// the child exits non-zero.
func (b *boundedBuffer) TailString(n int) string {
	if n <= 0 || b.buf.Len() == 0 {
		return ""
	}
	if b.buf.Len() <= n {
		return strings.TrimSpace(b.buf.String())
	}
	raw := b.buf.Bytes()
	return strings.TrimSpace(string(raw[len(raw)-n:]))
}
