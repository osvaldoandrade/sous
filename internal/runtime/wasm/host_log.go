package wasm

import (
	"context"
	"fmt"
	"sync"

	"github.com/tetratelabs/wazero/api"
)

// logWrite implements cs.log.{info,warn,error}. Level is encoded as
// 0=info / 1=warn / 2=error to keep the ABI numeric. Anything else
// is treated as info.
func (b *hostBridge) logWrite(_ context.Context, mod api.Module, stack []uint64) {
	level := levelName(api.DecodeI32(stack[0]))
	msgPtr := api.DecodeU32(stack[1])
	msgLen := api.DecodeU32(stack[2])

	mem := mod.Memory()
	msg, err := ReadString(mem, msgPtr, msgLen)
	if err != nil {
		stack[0] = status(StatusErrInvalidArg)
		return
	}
	b.logger.append(level, msg)
	stack[0] = status(StatusOK)
}

func levelName(level int32) string {
	switch level {
	case 1:
		return "warn"
	case 2:
		return "error"
	default:
		return "info"
	}
}

// logBuffer is a request-scoped collector that mirrors the cs-js
// runner's logCollector but keeps the type local to this package so
// the wasm runtime never depends on the goja-flavoured original.
type logBuffer struct {
	mu        sync.Mutex
	maxBytes  int
	bytesUsed int
	truncated bool
	lines     []string
	// sink, when set, gets each line as it is written.
	sink func(line string)
}

func (l *logBuffer) keep(line string) {
	l.lines = append(l.lines, line)
	l.bytesUsed += len(line)
	if l.sink != nil {
		l.sink(line)
	}
}

func newLogBuffer(maxBytes int) *logBuffer {
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	return &logBuffer{maxBytes: maxBytes}
}

func (l *logBuffer) append(level, msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	line := fmt.Sprintf("[%s] %s", level, msg)
	if l.bytesUsed+len(line) > l.maxBytes {
		remaining := l.maxBytes - l.bytesUsed
		if remaining > 0 {
			l.keep(line[:remaining])
		}
		l.truncated = true
		return
	}
	l.keep(line)
}

func (l *logBuffer) snapshot() ([]string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.lines))
	copy(out, l.lines)
	return out, l.truncated
}
