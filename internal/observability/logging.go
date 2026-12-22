// Package observability is what the roles of the server tell their
// operators: the log they write as JSON lines (Logger), the request ID that
// ties a request's lines together, the metrics they serve at /metrics
// (Metrics), the sampling of activation logs, and the parent activation
// that links an invocation to the one that started it.
package observability

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"os"
	"sync"
	"time"
)

// Logger writes the log of a role as JSON lines, one Entry each, to the
// standard output or to the writer it was built with. It is safe for
// concurrent use.
type Logger struct {
	service string
	base    *log.Logger
	mu      sync.Mutex
}

// Entry is one line of the log.
type Entry struct {
	TsMS         int64  `json:"ts_ms"`
	Level        string `json:"level"`
	Service      string `json:"service"`
	Message      string `json:"message"`
	RequestID    string `json:"request_id,omitempty"`
	Tenant       string `json:"tenant,omitempty"`
	Namespace    string `json:"namespace,omitempty"`
	Function     string `json:"function,omitempty"`
	ActivationID string `json:"activation_id,omitempty"`
}

// NewLogger returns a Logger that writes the lines of service to the
// standard output.
func NewLogger(service string) *Logger {
	return &Logger{service: service, base: log.New(os.Stdout, "", 0)}
}

// NewLoggerWithWriter returns a Logger that writes the lines of service to w.
func NewLoggerWithWriter(service string, w io.Writer) *Logger {
	return &Logger{service: service, base: log.New(w, "", 0)}
}

// Info writes message at the level info, with the request ID of ctx.
func (l *Logger) Info(ctx context.Context, message string) {
	l.write(ctx, "info", message)
}

// Warn writes message at the level warn, with the request ID of ctx.
func (l *Logger) Warn(ctx context.Context, message string) {
	l.write(ctx, "warn", message)
}

// Error writes message at the level error, with the request ID of ctx.
func (l *Logger) Error(ctx context.Context, message string) {
	l.write(ctx, "error", message)
}

func (l *Logger) write(ctx context.Context, level, message string) {
	entry := Entry{
		TsMS:      time.Now().UnixMilli(),
		Level:     level,
		Service:   l.service,
		Message:   message,
		RequestID: RequestIDFromContext(ctx),
	}
	b, err := json.Marshal(entry)
	if err != nil {
		l.base.Printf(`{"ts_ms":%d,"level":"error","service":"%s","message":"failed to marshal log"}`,
			time.Now().UnixMilli(), l.service)
		return
	}
	l.mu.Lock()
	l.base.Println(string(b))
	l.mu.Unlock()
}
