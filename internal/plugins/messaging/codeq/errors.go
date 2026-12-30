package codeq

import (
	"context"
	"errors"
	"log/slog"

	codeq "github.com/osvaldoandrade/codeq/pkg/domain"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
)

// asCSError keeps an error that already carries a Sous code, such as a tenant
// without a credential, and gives any other the code of the operation. A
// failure that passes by itself has the code of a codeQ that is not there:
// codeQ did not answer for as long as the call could take, or it answered
// that the same request may succeed later. What codeQ refuses for what it
// is, such as a task that is too large or a topic it has no name for, it
// says why: the message carries its words, because the message is all that
// whoever asked learns of the failure.
func asCSError(err error, code cserrors.Code, message string) error {
	var cserr *cserrors.CSError
	if errors.As(err, &cserr) {
		return cserr
	}
	if passes(err) {
		code = cserrors.CSCodeQUnavailable
	} else if refused := codeq.AsError(err); refused != nil {
		message += ": codeQ refused it: " + said(refused)
	}
	return cserrors.Wrap(code, message, err)
}

// said is what codeQ said about a refusal, for people: its words, or else
// its code.
func said(refused *codeq.Error) string {
	if refused.Message != "" {
		return refused.Message
	}
	return refused.Code
}

// passes reports whether repeating the same call can succeed.
func passes(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	if _, again := codeq.RetryAfter(err); again {
		return true
	}
	// An error without a code of codeQ is one of the way there: a connection
	// that broke, an address that does not answer.
	return codeq.AsError(err) == nil || errors.Is(err, codeq.ErrInternal) || errors.Is(err, codeq.ErrOutcomeUnknown)
}

// clientLog returns the logger that codeQ's clients write to: the log of the
// driver, with what they say about an outage and its end.
func clientLog(to *observability.Logger) *slog.Logger { return slog.New(clientLogHandler{to: to}) }

// clientLogHandler writes the records of codeQ's clients as lines of the
// driver's log.
type clientLogHandler struct {
	to    *observability.Logger
	attrs []slog.Attr
}

func (h clientLogHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelInfo
}

func (h clientLogHandler) Handle(ctx context.Context, record slog.Record) error {
	message := record.Message
	add := func(a slog.Attr) bool {
		message += " " + a.Key + "=" + a.Value.String()
		return true
	}
	for _, a := range h.attrs {
		add(a)
	}
	record.Attrs(add)
	switch {
	case record.Level >= slog.LevelError:
		h.to.Error(ctx, message)
	case record.Level >= slog.LevelWarn:
		h.to.Warn(ctx, message)
	default:
		h.to.Info(ctx, message)
	}
	return nil
}

func (h clientLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.attrs = append(h.attrs[:len(h.attrs):len(h.attrs)], attrs...)
	return h
}

func (h clientLogHandler) WithGroup(string) slog.Handler { return h }
