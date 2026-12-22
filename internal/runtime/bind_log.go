package runtime

import (
	"fmt"
	"sync"

	"github.com/dop251/goja"
)

// bindLog exposes cs.log.info, cs.log.warn and cs.log.error. Each writes a
// line to logs.
func (r *Runner) bindLog(rt *goja.Runtime, csObj *goja.Object, logs *logCollector) error {
	logObj := rt.NewObject()
	for _, level := range []string{"info", "warn", "error"} {
		lvl := level
		if err := logObj.Set(level, func(call goja.FunctionCall) goja.Value {
			var v any
			if len(call.Arguments) > 0 {
				v = call.Argument(0).Export()
			}
			logs.Append(lvl, v)
			return goja.Undefined()
		}); err != nil {
			return err
		}
	}
	return csObj.Set("log", logObj)
}

// logCollector keeps what a function logs, within maxBytes, with its secrets
// taken out.
type logCollector struct {
	mu        sync.Mutex
	maxBytes  int
	bytesUsed int
	truncated bool
	lines     []string
	// sink, when set, gets each line as it is written.
	sink func(line string)
	// secrets are taken out of each line before it is measured.
	secrets map[string]string
}

func (l *logCollector) keep(line string) {
	l.lines = append(l.lines, line)
	l.bytesUsed += len(line)
	if l.sink != nil {
		l.sink(line)
	}
}

// Append writes value as a line of the given level.
func (l *logCollector) Append(level string, value any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	line := Redact(fmt.Sprintf("[%s] %s", level, JSONString(value)), l.secrets)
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

// Logs returns the lines written so far.
func (l *logCollector) Logs() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.lines))
	copy(out, l.lines)
	return out
}

// Truncated reports whether a line was cut or left out at the limit.
func (l *logCollector) Truncated() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.truncated
}
