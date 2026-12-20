package persistence

import (
	"errors"
	"net/http"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A missing record is the client's to know about: it reaches HTTP as 404, and
// code that handles it tests for the cause.
func TestAMissingRecordIsNotFound(t *testing.T) {
	err := NotFound("schedule")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("%v does not wrap ErrNotFound", err)
	}
	status, body := cserrors.Encode(err, "req")
	if status != http.StatusNotFound {
		t.Fatalf("%v answers %d %s, want 404", err, status, body)
	}
}
