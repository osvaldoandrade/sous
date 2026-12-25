package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/api"
)

// ErrNoTenant is the error of a call that names the tenant made by a client
// without one. Set Options.Tenant, or call WithTenant.
var ErrNoTenant = errors.New("sous: the client has no tenant: set Options.Tenant or call WithTenant")

// ErrInvalidArgument is the cause of the error of a call refused before it
// was sent, such as one with an empty name.
var ErrInvalidArgument = errors.New("sous: invalid argument")

// ErrAnswerTooLarge is the cause of the error of a call whose answer is larger
// than the client reads. The call is not repeated after it: the same request
// would get the same answer.
var ErrAnswerTooLarge = errors.New("sous: the answer is larger than the client reads")

// APIError is an answer of the API outside 2xx. Its fields come from the
// error envelope {"error":{code,message,request_id,details}}. An answer that
// is not an envelope, such as the HTML of a proxy, is an APIError too, with
// the code CS_INTERNAL and the start of the body, its first 512 bytes, as its
// message.
//
// A function that ran and failed is not an APIError: Invocations.Sync returns
// its outcome.
type APIError struct {
	// Status is the HTTP status of the answer.
	Status int
	// Code is the code of the error, which clients branch on.
	Code api.ErrorCode
	// Message says what went wrong, for people.
	Message string
	// RequestID is the X-Request-Id of the request, to report with the error.
	RequestID string
	// RetryAfter is how long the answer asks to wait before the request is
	// repeated, from its Retry-After header, a day at most: a whole number of
	// seconds in digits alone, or an HTTP date in the form IMF-fixdate, such
	// as Sun, 06 Nov 1994 08:49:37 GMT. It is 0 without the header, for one
	// that is neither, for 0 and for a date that has passed.
	RetryAfter time.Duration
	// Details name the fields of the request at fault, for an invalid request.
	Details []api.ErrorDetail
	// Violations are the call sites of a workflow that break its replay, for
	// the code CS_WORKFLOW_NON_DETERMINISTIC.
	Violations []api.DeterminismViolation
}

// Error returns the status, the code and the message, the fields at fault and
// the request ID.
func (e *APIError) Error() string {
	var b strings.Builder
	b.WriteString("sous: ")
	b.WriteString(strconv.Itoa(e.Status))
	b.WriteByte(' ')
	b.WriteString(string(e.Code))
	if e.Message != "" {
		b.WriteString(": ")
		b.WriteString(e.Message)
	}
	for _, d := range e.Details {
		b.WriteString("; ")
		b.WriteString(d.Field)
		b.WriteString(": ")
		b.WriteString(d.Message)
	}
	if e.RequestID != "" {
		b.WriteString(" (request ")
		b.WriteString(e.RequestID)
		b.WriteByte(')')
	}
	return b.String()
}

// AsAPIError returns the APIError in the chain of err, if there is one.
func AsAPIError(err error) (*APIError, bool) {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr, true
	}
	return nil, false
}

// ErrorCodeOf returns the code of the APIError in the chain of err, or ""
// when err is no answer of the API, such as a network failure.
func ErrorCodeOf(err error) api.ErrorCode {
	if apiErr, ok := AsAPIError(err); ok {
		return apiErr.Code
	}
	return ""
}

// StatusOf returns the HTTP status of the APIError in the chain of err, or 0.
func StatusOf(err error) int {
	if apiErr, ok := AsAPIError(err); ok {
		return apiErr.Status
	}
	return 0
}

// IsNotFound reports whether err is the answer CS_NOT_FOUND: a record the
// request names does not exist.
func IsNotFound(err error) bool { return ErrorCodeOf(err) == api.CodeNotFound }

// IsConflict reports whether err is an answer with status 409: another record
// holds the place of the one to create (CS_ALREADY_EXISTS), or an
// Idempotency-Key was used with another request or is in use
// (CS_IDEMPOTENCY_CONFLICT).
func IsConflict(err error) bool { return StatusOf(err) == http.StatusConflict }

// IsUnauthorized reports whether err is an answer with status 401: the call
// had no token, or one the installation does not accept.
func IsUnauthorized(err error) bool { return StatusOf(err) == http.StatusUnauthorized }

// IsForbidden reports whether err is an answer with status 403: the token may
// not do what the call asks.
func IsForbidden(err error) bool { return StatusOf(err) == http.StatusForbidden }

// IsRateLimited reports whether err is an answer with status 429: nothing ran,
// and the call may be repeated after RetryAfter.
func IsRateLimited(err error) bool { return StatusOf(err) == http.StatusTooManyRequests }

// maxMessageBytes bounds the message of an answer that is not an envelope, as
// in the TypeScript and Rust SDKs.
const maxMessageBytes = 512

// envelope is the error envelope with the extension of
// CS_WORKFLOW_NON_DETERMINISTIC, which every error answer fits.
type envelope struct {
	Error *struct {
		Code       api.ErrorCode              `json:"code"`
		Message    string                     `json:"message"`
		RequestID  string                     `json:"request_id"`
		Details    []api.ErrorDetail          `json:"details"`
		Violations []api.DeterminismViolation `json:"violations"`
	} `json:"error"`
}

// isEnvelope reports whether body is an error envelope of the API, whose code
// is a CS_ code.
func isEnvelope(body []byte) bool {
	var env envelope
	return json.Unmarshal(body, &env) == nil && env.Error != nil && strings.HasPrefix(string(env.Error.Code), "CS_")
}

// decodeError turns an answer outside 2xx into an APIError. It never fails:
// an answer that is not an envelope becomes CS_INTERNAL with the start of its
// body as the message.
func decodeError(status int, header http.Header, body []byte, now time.Time) *APIError {
	e := &APIError{Status: status, RetryAfter: retryAfter(header.Get("Retry-After"), now)}
	var env envelope
	if json.Unmarshal(body, &env) == nil && env.Error != nil && env.Error.Code != "" {
		e.Code = env.Error.Code
		e.Message = env.Error.Message
		e.RequestID = env.Error.RequestID
		e.Details = env.Error.Details
		e.Violations = env.Error.Violations
	} else {
		e.Code = api.CodeInternal
		e.Message = bodyStart(body)
		if e.Message == "" {
			e.Message = strings.TrimSpace(strconv.Itoa(status) + " " + http.StatusText(status))
		}
	}
	if e.RequestID == "" {
		e.RequestID = header.Get("X-Request-Id")
	}
	return e
}

// bodyStart is the start of a body, as valid UTF-8 of maxMessageBytes at most,
// for a message.
func bodyStart(body []byte) string {
	s := strings.ToValidUTF8(string(body[:min(len(body), maxMessageBytes)]), string(utf8.RuneError))
	if len(s) > maxMessageBytes {
		// Cut at the start of a character, not inside one.
		cut := maxMessageBytes
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut]
	}
	return strings.TrimSpace(s)
}

// maxRetryAfter is the longest wait a Retry-After gives. A day is longer than
// any wait a client honours; it also keeps a number of seconds within the
// range of a Duration.
const maxRetryAfter = 24 * time.Hour

// retryAfter reads a Retry-After header: a whole number of seconds written in
// digits alone, or an HTTP date in the form IMF-fixdate (RFC 9110, section
// 5.6.7). It returns 0 for anything else, as for a header that is absent, and
// for a wait of 0 or a date that has passed. A longer wait than maxRetryAfter
// is maxRetryAfter.
func retryAfter(value string, now time.Time) time.Duration {
	// The spaces and tabs that HTTP allows around a field value are not part
	// of it.
	value = strings.Trim(value, " \t")
	if value == "" {
		return 0
	}
	if !strings.ContainsFunc(value, func(r rune) bool { return r < '0' || r > '9' }) {
		// Digits fail to parse only as a number too large for 64 bits.
		secs, err := strconv.ParseUint(value, 10, 64)
		if err != nil || secs > uint64(maxRetryAfter/time.Second) {
			return maxRetryAfter
		}
		return time.Duration(secs) * time.Second
	}
	// http.ParseTime also takes the obsolete forms of an HTTP date, and
	// time.Parse an IMF-fixdate written loosely, such as in lower case or
	// with an hour of one digit: the date must read back as it was written.
	at, err := time.Parse(http.TimeFormat, value)
	if err != nil || at.Format(http.TimeFormat) != value || !at.After(now) {
		return 0
	}
	return min(at.Sub(now), maxRetryAfter)
}
