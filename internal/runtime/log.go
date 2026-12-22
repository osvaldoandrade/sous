package runtime

import "sync"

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

// LogLine is a line of a function's log, as every runtime writes it:
// "[level] message", where the message is value itself when it is a string
// and value as JSON otherwise (LogText).
func LogLine(level string, value any) string {
	return "[" + level + "] " + LogText(value)
}

// LogText is value as the message of a line of the log: value itself when
// it is a string, and value as JSON otherwise.
func LogText(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	return JSONString(value)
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
	line := Redact(LogLine(level, value), l.secrets)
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
