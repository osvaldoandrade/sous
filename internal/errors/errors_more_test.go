package errors

import (
	stdErrors "errors"
	"strings"
	"testing"
)

func TestCSErrorErrorAndUnwrap(t *testing.T) {
	var nilErr *CSError
	if got := nilErr.Error(); got != "" {
		t.Fatalf("nil error string = %q, want empty", got)
	}
	if nilErr.Unwrap() != nil {
		t.Fatal("nil unwrap should return nil")
	}

	base := New(CSValidationFailed, "bad input")
	if !strings.Contains(base.Error(), "CS_VALIDATION_FAILED: bad input") {
		t.Fatalf("unexpected New error string: %s", base.Error())
	}

	cause := stdErrors.New("root cause")
	wrapped := Wrap(CSRuntimeException, "runtime failed", cause)
	if !stdErrors.Is(wrapped, cause) {
		t.Fatal("wrapped error should unwrap to cause")
	}
	if got := wrapped.Error(); !strings.Contains(got, "runtime failed") || !strings.Contains(got, "root cause") {
		t.Fatalf("unexpected Wrap error string: %s", got)
	}
}

func TestWithRequestID(t *testing.T) {
	base := Wrap(CSRuntimeException, "boom", stdErrors.New("x"))
	withID := WithRequestID(base, "req_123")

	var csErr *CSError
	if !stdErrors.As(withID, &csErr) {
		t.Fatalf("WithRequestID returned %T, want *CSError", withID)
	}
	if csErr.RequestID != "req_123" {
		t.Fatalf("RequestID = %q, want req_123", csErr.RequestID)
	}
	if base.RequestID != "" {
		t.Fatal("WithRequestID should not mutate original error instance")
	}

	plain := stdErrors.New("plain")
	if got := WithRequestID(plain, "req"); !stdErrors.Is(got, plain) || got.Error() != plain.Error() {
		t.Fatal("non-CSError must be returned unchanged")
	}
}
