package failure

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// Every failure ends with the exit status its kind says, wherever it comes
// from.
func TestExitCode(t *testing.T) {
	notFound := FromAnswer(Answer{Status: 404, Code: api.CodeNotFound, Message: "no function f"})
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"success", nil, ExitOK},
		{"usage", Usagef("unknown flag %s", "--x"), ExitUsage},
		{"a local file", Wrap(os.ErrNotExist, "could not read event.json", ""), ExitUsage},
		{"not implemented", NotImplemented("cs fn list"), ExitUsage},
		{"400", FromAnswer(Answer{Status: 400, Code: api.CodeValidationFailed}), ExitUsage},
		{"401", FromAnswer(Answer{Status: 401, Code: api.CodeAuthnInvalidToken}), ExitUsage},
		{"404", notFound, ExitUsage},
		{"404 wrapped", fmt.Errorf("reading f: %w", notFound), ExitUsage},
		{"409", FromAnswer(Answer{Status: 409, Code: api.CodeAlreadyExists}), ExitUsage},
		{"429", FromAnswer(Answer{Status: 429, Code: api.CodeRateLimited}), ExitRetry},
		{"429 of a function at its limit", FromAnswer(Answer{Status: 429, Code: api.CodeConcurrencyLimit}), ExitRetry},
		{"413", FromAnswer(Answer{Status: 413, Code: api.CodeBodyTooLarge}), ExitUsage},
		{"504 without a code of a function", FromAnswer(Answer{Status: 504, Code: api.CodeCodeQCorrelationTimeout}), ExitRetry},
		{"500", FromAnswer(Answer{Status: 500, Code: api.CodeInternal}), ExitRetry},
		{"503", FromAnswer(Answer{Status: 503, Code: api.CodeStorageUnavailable}), ExitRetry},
		{"502 from a proxy", FromAnswer(Answer{Status: 502, Code: api.CodeInternal}), ExitRetry},
		{"a function that ran out of time", FromAnswer(Answer{Status: 504, Code: api.CodeRuntimeTimeout}), ExitFunction},
		{"a function that threw at the gateway", FromAnswer(Answer{Status: 500, Code: api.CodeRuntimeException}), ExitFunction},
		{"a function out of memory", FromAnswer(Answer{Status: 500, Code: api.CodeRuntimeMemoryLimit}), ExitFunction},
		{"a function that used a capability it lacks", FromAnswer(Answer{Status: 500, Code: api.CodeRuntimeCapabilityDenied}), ExitFunction},
		{"an activation in error", FromActivation("a1", "error", nil), ExitFunction},
		{"an activation that timed out", FromActivation("a1", "timeout", nil), ExitFunction},
		{"no answer", &url.Error{Op: "Get", URL: "http://localhost:1/v1/x", Err: errors.New("connection refused")}, ExitRetry},
		{"no answer in time", fmt.Errorf("get: %w", context.DeadlineExceeded), ExitRetry},
		{"a network error", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("refused")}, ExitRetry},
		{"interrupted", context.Canceled, ExitUsage},
		{"anything else", errors.New("disk full"), ExitUsage},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ExitCode(tt.err); got != tt.want {
				t.Fatalf("ExitCode(%v) = %d, want %d", tt.err, got, tt.want)
			}
		})
	}
}

// The meaning of each exit status is listed once, for the help and the
// reference, and covers every status a failure ends with.
func TestExitStatuses(t *testing.T) {
	var codes []int
	for _, s := range ExitStatuses() {
		if s.Meaning == "" {
			t.Errorf("exit status %d has no meaning", s.Code)
		}
		codes = append(codes, s.Code)
	}
	want := []int{ExitOK, ExitUsage, ExitRetry, ExitFunction}
	if fmt.Sprint(codes) != fmt.Sprint(want) {
		t.Fatalf("exit statuses %v, want %v", codes, want)
	}
	for _, k := range []Kind{Local, Refused, Unavailable, FunctionFailed} {
		found := false
		for _, s := range ExitStatuses() {
			found = found || s.Code == k.ExitCode()
		}
		if !found {
			t.Errorf("kind %d exits %d, which is not listed", k, k.ExitCode())
		}
	}
}

func TestFromActivation(t *testing.T) {
	for _, status := range []string{"success", "queued", "running", ""} {
		if e := FromActivation("a1", status, &api.InvocationError{Message: "x"}); e != nil {
			t.Errorf("an activation with status %q failed: %v", status, e)
		}
	}
	tests := []struct {
		cause     *api.InvocationError
		wantCause string
	}{
		{nil, ""},
		{&api.InvocationError{}, ""},
		{&api.InvocationError{Type: "Exception", Message: "boom"}, "Exception: boom"},
		{&api.InvocationError{Message: "boom"}, "boom"},
		{&api.InvocationError{Type: "Timeout"}, "Timeout"},
	}
	for _, tt := range tests {
		e := FromActivation("a1", "error", tt.cause)
		if e.ActivationID != "a1" || !strings.Contains(e.Message, "activation a1 ended with status error") || e.Hint != "read the log of the activation with cs logs a1" {
			t.Fatalf("got %+v", e)
		}
		if got := e.Report().Error.Cause; got != tt.wantCause {
			t.Errorf("cause %q, want %q", got, tt.wantCause)
		}
	}
}

func TestFromAnswerGivesTheNextStep(t *testing.T) {
	tests := []struct {
		answer Answer
		want   string
	}{
		{Answer{Status: 401, Code: api.CodeAuthnExpiredToken}, "log in again with cs auth login"},
		{Answer{Status: 403, Code: api.CodeAuthzDenied}, "cs auth whoami"},
		{Answer{Status: 403, Code: api.CodeAuthzDenied}, "what the operator gives the tenant"},
		{Answer{Status: 404, Code: api.CodeNotFound}, "--namespace"},
		{Answer{Status: 429, Code: api.CodeRateLimited, RetryAfter: 1500 * time.Millisecond}, "repeat the command after 2s"},
		{Answer{Status: 429, Code: api.CodeConcurrencyLimit}, "repeat the command later"},
		{Answer{Status: 500, Code: api.CodeInternal, RequestID: "req_1"}, "the log of the server has request req_1"},
		{Answer{Status: 503}, "repeat the command"},
		{Answer{Status: 409, Code: api.CodeAlreadyExists}, ""},
	}
	for _, tt := range tests {
		e := FromAnswer(tt.answer)
		if tt.want == "" && e.Hint != "" || !strings.Contains(e.Hint, tt.want) {
			t.Errorf("%d %s: hint %q, want %q", tt.answer.Status, tt.answer.Code, e.Hint, tt.want)
		}
	}
	if e := FromAnswer(Answer{Status: 502}); e.Message != "the API answered 502" {
		t.Errorf("an answer without a message: %q", e.Message)
	}
}

func TestOfNamesTheHostAloneOfARequestWithoutAnswer(t *testing.T) {
	err := fmt.Errorf("list: %w", &url.Error{Op: "Get", URL: "https://sous.example.com/v1/tenants/acme/functions?cursor=x", Err: errors.New("no such host")})
	e := Of(err)
	if e.Message != "could not reach https://sous.example.com" || e.Kind != Unavailable || e.Err.Error() != "no such host" {
		t.Fatalf("got %+v", e)
	}
}

func TestWriteForPeople(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"the message alone", Usagef("a command is required"), "error: a command is required\n"},
		{
			"cause and next step", Wrap(errors.New("no such file"), "could not read event.json", "pass --event <file>"),
			"error: could not read event.json\ncause: no such file\nnext step: pass --event <file>\n",
		},
		{
			"an error answer",
			FromAnswer(Answer{Status: 400, Code: api.CodeValidationFailed, Message: "invalid publish", RequestID: "req_9", Details: []Detail{{"config.timeout_ms", "too large"}}}),
			"error: invalid publish\ncode: CS_VALIDATION_FAILED (400), request req_9\nfield config.timeout_ms: too large\n",
		},
		{"an answer without a code", FromAnswer(Answer{Status: 502, Message: "bad gateway"}), "error: bad gateway\nstatus: 502\nnext step: repeat the command\n"},
		{"a foreign error", errors.New("disk full"), "error: disk full\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b bytes.Buffer
			if err := Write(&b, tt.err, false); err != nil {
				t.Fatal(err)
			}
			if b.String() != tt.want {
				t.Fatalf("got\n%s\nwant\n%s", b.String(), tt.want)
			}
		})
	}
}

func TestWriteAsJSON(t *testing.T) {
	var b bytes.Buffer
	err := FromAnswer(Answer{Status: 404, Code: api.CodeNotFound, Message: "no function f", RequestID: "req_1"})
	if werr := Write(&b, fmt.Errorf("get: %w", err), true); werr != nil {
		t.Fatal(werr)
	}
	var got Report
	if jerr := json.Unmarshal(b.Bytes(), &got); jerr != nil {
		t.Fatalf("%v: %s", jerr, b.String())
	}
	want := ReportBody{
		Message: "no function f", Code: api.CodeNotFound, Status: 404, RequestID: "req_1",
		Hint: "check the name and the namespace (--namespace); the list commands show what exists", ExitCode: ExitUsage,
	}
	if fmt.Sprint(got.Error) != fmt.Sprint(want) {
		t.Fatalf("got %+v\nwant %+v", got.Error, want)
	}
	if strings.Count(b.String(), "\n") != 1 {
		t.Fatalf("the report is not one line: %q", b.String())
	}

	b.Reset()
	if werr := Write(&b, FromActivation("a1", "timeout", &api.InvocationError{Type: "Timeout", Message: "deadline"}), true); werr != nil {
		t.Fatal(werr)
	}
	if jerr := json.Unmarshal(b.Bytes(), &got); jerr != nil || got.Error.ActivationID != "a1" || got.Error.ExitCode != ExitFunction || got.Error.Cause != "Timeout: deadline" {
		t.Fatalf("got %+v (%v)", got.Error, jerr)
	}
}

func TestErrorText(t *testing.T) {
	if got := Wrap(errors.New("denied"), "could not write", "").Error(); got != "could not write: denied" {
		t.Errorf("got %q", got)
	}
	if got := Usagef("bad").Error(); got != "bad" {
		t.Errorf("got %q", got)
	}
	cause := errors.New("x")
	if !errors.Is(Wrap(cause, "y", ""), cause) {
		t.Error("the cause is not unwrapped")
	}
}
