// Package failure turns what goes wrong in cs into what its user reads and
// the exit status scripts branch on. The exit status of every failure is
// decided here, and nowhere else:
//
//	0  success
//	1  the command was used wrong, the configuration cannot be used, or the
//	   API refused the request (4xx but 429)
//	2  the API failed (5xx), was busy (429) or could not be reached: the
//	   same command may work if repeated
//	3  the function ran and failed
package failure

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// The exit statuses of cs.
const (
	ExitOK = 0
	// ExitUsage is wrong usage, a configuration that cannot be used, a local
	// file that cannot be read or written, or an answer of the API with a
	// 4xx status other than 429.
	ExitUsage = 1
	// ExitRetry is an answer with a 5xx status or 429, or a request that got
	// no answer: repeating the command may work.
	ExitRetry = 2
	// ExitFunction is a function that ran and failed.
	ExitFunction = 3
)

// ExitStatus is an exit status of cs and what it means.
type ExitStatus struct {
	Code    int
	Meaning string
}

// ExitStatuses lists the exit statuses of cs for its help and its
// reference.
func ExitStatuses() []ExitStatus {
	return []ExitStatus{
		{ExitOK, "success"},
		{ExitUsage, "wrong usage, a configuration or a local file that cannot be used, or the API refused the request (4xx but 429)"},
		{ExitRetry, "the API failed (5xx), was busy (429) or could not be reached: the same command may work if repeated"},
		{ExitFunction, "the function ran and failed"},
	}
}

// Kind is what kind of failure an error is. It decides the exit status.
type Kind int

// The kinds of failure.
const (
	// Local is a failure on this machine: wrong usage, a configuration that
	// cannot be used, a file that cannot be read or written.
	Local Kind = iota + 1
	// Refused is an answer of the API with a 4xx status but 429: the
	// request, as it is, will not be done.
	Refused
	// Unavailable is an answer with a 5xx status, an answer 429 of an API
	// that has no room for the request now, or no answer at all.
	Unavailable
	// FunctionFailed is a function that ran and failed.
	FunctionFailed
)

// ExitCode returns the exit status of the kind.
func (k Kind) ExitCode() int {
	switch k {
	case Unavailable:
		return ExitRetry
	case FunctionFailed:
		return ExitFunction
	default:
		return ExitUsage
	}
}

// Detail is what is wrong with one field of a request the API refused.
type Detail struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// Error is a failure of cs: what failed, why, and what to do about it, with
// what the API said when it answered with an error.
type Error struct {
	Kind Kind
	// Message says in one line what failed.
	Message string
	// Hint is the next step, or empty.
	Hint string
	// Err is the cause, or nil.
	Err error

	// Status, Code, RequestID, RetryAfter and Details are those of an error
	// answer of the API; Status is 0 for any other failure.
	Status     int
	Code       api.ErrorCode
	RequestID  string
	RetryAfter time.Duration
	Details    []Detail

	// ActivationID is the activation of a function that failed.
	ActivationID string
}

// Error is the message and the cause.
func (e *Error) Error() string {
	if e.Err != nil && e.Err.Error() != e.Message {
		return e.Message + ": " + e.Err.Error()
	}
	return e.Message
}

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.Err }

// ExitCode returns the exit status of the failure.
func (e *Error) ExitCode() int { return e.Kind.ExitCode() }

// Usage is a command called wrong.
func Usage(message, hint string) *Error {
	return &Error{Kind: Local, Message: message, Hint: hint}
}

// Usagef is a command called wrong, without a hint.
func Usagef(format string, args ...any) *Error {
	return &Error{Kind: Local, Message: fmt.Sprintf(format, args...)}
}

// Wrap is a local failure with its cause, such as a file that cannot be
// read.
func Wrap(err error, message, hint string) *Error {
	return &Error{Kind: Local, Message: message, Hint: hint, Err: err}
}

// NotImplemented is a command that is not built yet.
func NotImplemented(command string) *Error {
	return &Error{
		Kind:    Local,
		Message: command + " is not implemented yet",
		Hint:    "it is built on the Go SDK (package client), which this build of cs does not use yet",
	}
}

// Answer is an error answer of the API: its status and the fields of its
// envelope {"error":{code,message,request_id,details}}, with Retry-After.
type Answer struct {
	Status     int
	Code       api.ErrorCode
	Message    string
	RequestID  string
	RetryAfter time.Duration
	Details    []Detail
}

// FromAnswer is the failure of a request the API answered with an error.
func FromAnswer(a Answer) *Error {
	e := &Error{
		Kind:       KindOf(a.Status, a.Code),
		Message:    a.Message,
		Status:     a.Status,
		Code:       a.Code,
		RequestID:  a.RequestID,
		RetryAfter: a.RetryAfter,
		Details:    a.Details,
	}
	if e.Message == "" {
		e.Message = fmt.Sprintf("the API answered %d", a.Status)
	}
	e.Hint = hintFor(e)
	return e
}

// isFunctionCode reports whether code is that of a function that ran and
// failed: the API answers such a code when a caller waits for a function
// that does not end well, as a synchronous :invoke does for one that runs
// out of time.
func isFunctionCode(code api.ErrorCode) bool {
	switch code {
	case api.CodeRuntimeTimeout, api.CodeRuntimeException, api.CodeRuntimeMemoryLimit, api.CodeRuntimeCapabilityDenied:
		return true
	default:
		return false
	}
}

// KindOf is the kind of an error answer of the API, by its code first and
// then by its status. A 429 is no refusal: nothing ran, and the same
// request may be done later.
func KindOf(status int, code api.ErrorCode) Kind {
	switch {
	case isFunctionCode(code):
		return FunctionFailed
	case status == http.StatusTooManyRequests:
		return Unavailable
	case status >= 400 && status < 500:
		return Refused
	default:
		return Unavailable
	}
}

// The statuses of an activation that failed.
const (
	activationError   = "error"
	activationTimeout = "timeout"
)

// FromActivation is the failure of a function that ran: nil when the
// activation did not end in error or timeout, as when it succeeded or is
// still queued or running.
func FromActivation(id, status string, cause *api.InvocationError) *Error {
	if status != activationError && status != activationTimeout {
		return nil
	}
	e := &Error{
		Kind:         FunctionFailed,
		Message:      fmt.Sprintf("the function failed: activation %s ended with status %s", id, status),
		ActivationID: id,
	}
	if cause != nil && (cause.Type != "" || cause.Message != "") {
		switch {
		case cause.Type == "":
			e.Err = errors.New(cause.Message)
		case cause.Message == "":
			e.Err = errors.New(cause.Type)
		default:
			e.Err = errors.New(cause.Type + ": " + cause.Message)
		}
	}
	if id != "" {
		e.Hint = "read the log of the activation with cs logs " + id
	}
	return e
}

// Of returns err as a failure of cs: the *Error it is or wraps, or else what
// kind of error it is.
func Of(err error) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	var urlErr *url.Error
	var netErr net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return &Error{Kind: Local, Message: "interrupted", Err: err}
	case errors.As(err, &urlErr):
		return &Error{
			Kind:    Unavailable,
			Message: "could not reach " + origin(urlErr.URL),
			Hint:    "check the URL of the profile (cs auth login --api-url, or CS_API_URL) and that Sous runs there",
			Err:     urlErr.Err,
		}
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr):
		return &Error{Kind: Unavailable, Message: "the request got no answer in time", Hint: "repeat the command", Err: err}
	default:
		return &Error{Kind: Local, Message: err.Error()}
	}
}

// ExitCode returns the exit status of err: 0 for nil.
func ExitCode(err error) int {
	if err == nil {
		return ExitOK
	}
	return Of(err).ExitCode()
}

// origin is the scheme and the host of a URL, which an error may show: the
// path and the query of a request may hold names the user did not type.
func origin(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw
	}
	return u.Scheme + "://" + u.Host
}
