package invocation

import (
	"encoding/json"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// result decodes an outcome as it comes back from the process that ran the
// function, or from its record.
func result(t *testing.T, raw string) domain.InvocationResult {
	t.Helper()
	var r domain.InvocationResult
	if err := json.Unmarshal([]byte(raw), &r); err != nil {
		t.Fatal(err)
	}
	return r
}

// A function that says whether its failure may be repeated is taken at its
// word within the policy: false never repeats, true repeats while the
// policy has attempts left, and without it the policy decides by the names
// of the failure, the code the function chose among them.
func TestRepeatsHonoursWhatTheFunctionSays(t *testing.T) {
	exceptions := domain.RetryPolicy{MaxAttempts: 3, RetryableErrors: []string{"Exception"}}
	timeouts := domain.RetryPolicy{MaxAttempts: 3, RetryableErrors: []string{"Timeout"}}
	codes := domain.RetryPolicy{MaxAttempts: 3, RetryableErrors: []string{"UPSTREAM_DOWN"}}
	for _, tc := range []struct {
		name    string
		policy  domain.RetryPolicy
		trigger string
		result  string
		attempt int
		want    bool
	}{
		{"not retryable, though the policy lists its type", exceptions, "subscription", `{"status":"error","error":{"type":"Exception","code":"CARD_DECLINED","retryable":false}}`, 1, false},
		{"retryable, though the policy does not list it", timeouts, "subscription", `{"status":"error","error":{"type":"Exception","code":"UPSTREAM_DOWN","retryable":true}}`, 1, true},
		{"retryable, at the last attempt", timeouts, "schedule", `{"status":"error","error":{"type":"Exception","retryable":true}}`, 3, false},
		{"retryable, where a caller waits", timeouts, "http", `{"status":"error","error":{"type":"Exception","retryable":true}}`, 1, false},
		{"no word, the type listed", exceptions, "api", `{"status":"error","error":{"type":"Exception","message":"boom"}}`, 1, true},
		{"no word, the type not listed", timeouts, "api", `{"status":"error","error":{"type":"Exception","message":"boom"}}`, 1, false},
		{"no word, the code listed", codes, "subscription", `{"status":"error","error":{"type":"Exception","code":"UPSTREAM_DOWN"}}`, 1, true},
		{"no word, a timeout", timeouts, "subscription", `{"status":"timeout","error":{"type":"Timeout"}}`, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Repeats(tc.policy, tc.trigger, result(t, tc.result), tc.attempt); got != tc.want {
				t.Fatalf("Repeats = %v, want %v", got, tc.want)
			}
		})
	}
}

// The dead letter names a failure by the code the function chose, when it
// chose one.
func TestFailureNamesTheCodeTheFunctionChose(t *testing.T) {
	code, message := Failure(result(t, `{"status":"error","error":{"type":"Exception","message":"card declined","code":"CARD_DECLINED","retryable":false}}`))
	if code != "CARD_DECLINED" || message != "card declined" {
		t.Fatalf("Failure = %q, %q", code, message)
	}
	code, _ = Failure(result(t, `{"status":"error","error":{"type":"Exception","message":"boom"}}`))
	if code != "Exception" {
		t.Fatalf("Failure = %q", code)
	}
}
