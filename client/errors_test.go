package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/api"
)

var now = time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)

func TestDecodeError(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		header http.Header
		body   string
		want   APIError
	}{
		{
			name:   "an envelope with details",
			status: 400,
			body:   `{"error":{"code":"CS_VALIDATION_FAILED","message":"config.timeout_ms: too large","request_id":"req_1","details":[{"field":"config.timeout_ms","message":"too large"}]}}`,
			want: APIError{
				Status: 400, Code: api.CodeValidationFailed, Message: "config.timeout_ms: too large", RequestID: "req_1",
				Details: []api.ErrorDetail{{Field: "config.timeout_ms", Message: "too large"}},
			},
		},
		{
			name:   "Retry-After in seconds",
			status: 429,
			header: http.Header{"Retry-After": {"7"}},
			body:   `{"error":{"code":"CS_RATE_LIMITED","message":"slow down"}}`,
			want:   APIError{Status: 429, Code: api.CodeRateLimited, Message: "slow down", RetryAfter: 7 * time.Second},
		},
		{
			name:   "Retry-After as a date",
			status: 503,
			header: http.Header{"Retry-After": {now.Add(90 * time.Second).Format(http.TimeFormat)}},
			body:   `{"error":{"code":"CS_STORAGE_UNAVAILABLE","message":"down"}}`,
			want:   APIError{Status: 503, Code: api.CodeStorageUnavailable, Message: "down", RetryAfter: 90 * time.Second},
		},
		{
			name:   "a malformed Retry-After",
			status: 429,
			header: http.Header{"Retry-After": {"soon"}},
			body:   `{"error":{"code":"CS_RATE_LIMITED","message":"m"}}`,
			want:   APIError{Status: 429, Code: api.CodeRateLimited, Message: "m"},
		},
		{
			name:   "the request ID of the header",
			status: 401,
			header: http.Header{"X-Request-Id": {"req_9"}},
			body:   `{"error":{"code":"CS_AUTHN_MISSING_TOKEN","message":"no token"}}`,
			want:   APIError{Status: 401, Code: api.CodeAuthnMissingToken, Message: "no token", RequestID: "req_9"},
		},
		{
			name:   "the violations of a workflow",
			status: 422,
			body:   `{"error":{"code":"CS_WORKFLOW_NON_DETERMINISTIC","message":"1 call","request_id":"r","violations":[{"file":"function.js","line":3,"column":5,"pattern":"Date.now","message":"m"}]}}`,
			want: APIError{
				Status: 422, Code: api.CodeWorkflowNonDeterministic, Message: "1 call", RequestID: "r",
				Violations: []api.DeterminismViolation{{File: "function.js", Line: 3, Column: 5, Pattern: "Date.now", Message: "m"}},
			},
		},
		{
			name:   "the HTML of a proxy",
			status: 502,
			body:   "<html><body>Bad Gateway</body></html>\n",
			want:   APIError{Status: 502, Code: api.CodeInternal, Message: "<html><body>Bad Gateway</body></html>"},
		},
		{
			name:   "an empty answer",
			status: 404,
			want:   APIError{Status: 404, Code: api.CodeInternal, Message: "404 Not Found"},
		},
		{
			name:   "an envelope without a code",
			status: 500,
			body:   `{"error":{"message":"m"}}`,
			want:   APIError{Status: 500, Code: api.CodeInternal, Message: `{"error":{"message":"m"}}`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := tc.header
			if header == nil {
				header = http.Header{}
			}
			got := decodeError(tc.status, header, []byte(tc.body), now)
			if !reflect.DeepEqual(*got, tc.want) {
				t.Errorf("got  %+v\nwant %+v", *got, tc.want)
			}
		})
	}
}

// The message of an answer that is not an envelope is its first 512 bytes,
// as in the TypeScript and Rust SDKs, cut before a character that does not
// fit whole.
func TestTheMessageOfAnAnswerThatIsNotAnEnvelopeIsItsStart(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"a long body", strings.Repeat("a", 600), strings.Repeat("a", 512)},
		{"a body of 512 bytes", strings.Repeat("b", 512), strings.Repeat("b", 512)},
		{"a character across the cut", strings.Repeat("c", 511) + "éd", strings.Repeat("c", 511)},
		{"characters of two bytes", strings.Repeat("é", 400), strings.Repeat("é", 256)},
		{"spaces around it", " \n<html>Bad Gateway</html>\n", "<html>Bad Gateway</html>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := decodeError(502, http.Header{}, []byte(tc.body), now)
			if got.Code != api.CodeInternal || got.Message != tc.want {
				t.Errorf("%s with a message of %d bytes, want %d: %q", got.Code, len(got.Message), len(tc.want), got.Message)
			}
		})
	}
}

// Retry-After is a whole number of seconds written in digits alone, or an
// HTTP date in the form IMF-fixdate. Anything else counts as absent, and so
// do 0 and a date that has passed; a wait longer than a day is a day.
func TestRetryAfterIsDigitsOrAnIMFFixdate(t *testing.T) {
	// now is Monday 21 December 2026, 12:00:00 UTC.
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"3", 3 * time.Second},
		{"007", 7 * time.Second},
		{"120", 2 * time.Minute},
		{"86400", 24 * time.Hour},
		{"86401", 24 * time.Hour},
		{"99999999999999999999", 24 * time.Hour},
		{"0", 0},
		{"", 0},
		{"+3", 0},
		{"-1", 0},
		{"1.5", 0},
		{"1e3", 0},
		{"0x10", 0},
		{"3s", 0},
		{"1 0", 0},
		{"٣", 0},
		{"soon", 0},
		// The spaces and tabs around a field value are not part of it (RFC
		// 9110, section 5.5); net/http drops them before the client reads it.
		{" 3\t", 3 * time.Second},
		{"Mon, 21 Dec 2026 12:01:30 GMT", 90 * time.Second},
		{"Wed, 23 Dec 2026 12:00:00 GMT", 24 * time.Hour},
		{"Mon, 21 Dec 2026 12:00:00 GMT", 0},
		{"Mon, 21 Dec 2026 11:59:00 GMT", 0},
		// The obsolete forms of an HTTP date, RFC 850 and asctime.
		{"Monday, 21-Dec-26 12:01:00 GMT", 0},
		{"Mon Dec 21 12:01:00 2026", 0},
		// An IMF-fixdate written loosely: in lower case, with an hour of one
		// digit, with two spaces for one, with the wrong day of the week, or
		// in another zone.
		{"mon, 21 dec 2026 12:01:00 GMT", 0},
		{"Tue, 22 Dec 2026 9:00:00 GMT", 0},
		{"Mon,  21 Dec 2026 12:01:00 GMT", 0},
		{"Tue, 21 Dec 2026 12:01:00 GMT", 0},
		{"Mon, 21 Dec 2026 12:01:00 UTC", 0},
	} {
		if got := retryAfter(tc.value, now); got != tc.want {
			t.Errorf("Retry-After %q: %v, want %v", tc.value, got, tc.want)
		}
	}
}

func TestTheErrorHelpers(t *testing.T) {
	notFound := fmt.Errorf("deploy: %w", &APIError{Status: 404, Code: api.CodeNotFound})
	conflict := &APIError{Status: 409, Code: api.CodeAlreadyExists}
	network := errors.New("connection refused")
	for _, tc := range []struct {
		name string
		got  bool
		want bool
	}{
		{"IsNotFound of a wrapped CS_NOT_FOUND", IsNotFound(notFound), true},
		{"IsNotFound of a 404 that is not CS_NOT_FOUND", IsNotFound(&APIError{Status: 404, Code: api.CodeInternal}), false},
		{"IsNotFound of a network failure", IsNotFound(network), false},
		{"IsConflict of a 409", IsConflict(conflict), true},
		{"IsConflict of a 404", IsConflict(notFound), false},
		{"IsUnauthorized", IsUnauthorized(&APIError{Status: 401}), true},
		{"IsForbidden", IsForbidden(&APIError{Status: 403}), true},
		{"IsRateLimited", IsRateLimited(&APIError{Status: 429}), true},
	} {
		if tc.got != tc.want {
			t.Errorf("%s: %v", tc.name, tc.got)
		}
	}
	if ErrorCodeOf(notFound) != api.CodeNotFound || ErrorCodeOf(network) != "" || ErrorCodeOf(nil) != "" {
		t.Error("ErrorCodeOf")
	}
	if StatusOf(conflict) != 409 || StatusOf(network) != 0 {
		t.Error("StatusOf")
	}
}

func TestTheTextOfAnAPIError(t *testing.T) {
	err := &APIError{
		Status: 400, Code: api.CodeValidationFailed, Message: "invalid", RequestID: "req_1",
		Details: []api.ErrorDetail{{Field: "name", Message: "is required"}},
	}
	if got, want := err.Error(), "sous: 400 CS_VALIDATION_FAILED: invalid; name: is required (request req_1)"; got != want {
		t.Errorf("%q, want %q", got, want)
	}
}

// An answer outside 2xx reaches the caller as an *APIError, whatever its body.
func TestAnErrorAnswerIsAnAPIError(t *testing.T) {
	h := newHarness(t, func(w http.ResponseWriter, _ request) {
		w.Header().Set("X-Request-Id", "req_proxy")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("upstream connect error"))
	})
	_, err := h.c.Info.Get(context.Background())
	apiErr, ok := AsAPIError(err)
	if !ok || apiErr.Status != 502 || apiErr.Code != api.CodeInternal || apiErr.Message != "upstream connect error" || apiErr.RequestID != "req_proxy" {
		t.Fatalf("error %#v", err)
	}
}

func FuzzDecodeError(f *testing.F) {
	f.Add(400, []byte(`{"error":{"code":"CS_VALIDATION_FAILED","message":"m","details":[{"field":"f","message":"m"}]}}`), "3")
	f.Add(502, []byte("<html>"), "Wed, 21 Oct 2026 07:28:00 GMT")
	f.Add(429, []byte(`{"error":null}`), "-1")
	f.Add(500, []byte(`{"error":{"code":42}}`), "99999999999999999999")
	f.Add(503, []byte{0xff, 0xfe, 0xfd}, "")
	f.Fuzz(func(t *testing.T, status int, body []byte, retry string) {
		got := decodeError(status, http.Header{"Retry-After": {retry}}, body, now)
		if got == nil || got.Status != status || got.Code == "" {
			t.Fatalf("decodeError(%d, %q) = %+v", status, body, got)
		}
		if got.RetryAfter < 0 || got.RetryAfter > 24*time.Hour {
			t.Fatalf("RetryAfter %v of %q", got.RetryAfter, retry)
		}
		if got.Code == api.CodeInternal && !isEnvelope(body) {
			if len(got.Message) > maxMessageBytes || !utf8.ValidString(got.Message) {
				t.Fatalf("message %q", got.Message)
			}
		}
		_ = got.Error()
	})
}
