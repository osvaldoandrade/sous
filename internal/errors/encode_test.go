package errors

import (
	"bytes"
	"encoding/json"
	stdErrors "errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
)

func decodeEnvelope(t *testing.T, body []byte) HTTPErrorEnvelope {
	t.Helper()
	var env HTTPErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("the body is not the error envelope: %v: %s", err, body)
	}
	return env
}

// captureLog sends what slog logs to a buffer until the test ends.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

// An error without a code is a failure of the server. The client learns that
// and the request ID, never the text of the cause, which may name hosts,
// files or queries; the log has it.
func TestEncodeAnswersAnErrorWithoutACodeAsInternal(t *testing.T) {
	cause := "dial tcp 10.0.0.7:5432: connection refused"
	for _, err := range []error{
		stdErrors.New(cause),
		fmt.Errorf("read the function: %w", stdErrors.New(cause)),
	} {
		t.Run(err.Error(), func(t *testing.T) {
			logged := captureLog(t)
			status, body := Encode(err, "req_2")
			if status != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500", status)
			}
			env := decodeEnvelope(t, body)
			if env.Error.Code != CSInternal || env.Error.RequestID != "req_2" || env.Error.Message == "" {
				t.Fatalf("envelope = %+v, want CS_INTERNAL with a message and request_id req_2", env)
			}
			if strings.Contains(string(body), "10.0.0.7") {
				t.Fatalf("the body carries the cause: %s", body)
			}
			if !strings.Contains(logged.String(), "10.0.0.7") || !strings.Contains(logged.String(), "req_2") {
				t.Fatalf("the log does not have the cause and the request ID: %q", logged.String())
			}
		})
	}
}

// A coded error inside a wrapped chain keeps its code.
func TestEncodeFindsTheCodeOfAWrappedError(t *testing.T) {
	err := fmt.Errorf("read the alias: %w", New(CSNotFound, "alias not found"))
	status, body := Encode(err, "req_3")
	env := decodeEnvelope(t, body)
	if status != http.StatusNotFound || env.Error.Code != CSNotFound || env.Error.Message != "alias not found" || env.Error.RequestID != "req_3" {
		t.Fatalf("Encode = %d %+v, want 404 CS_NOT_FOUND", status, env)
	}
}

// Errors such as the one for a missing tenant are values shared by every
// request. Encoding one must not write the request ID into it: the next
// request would report the ID of another, and concurrent requests race.
func TestEncodeLeavesTheErrorUnchanged(t *testing.T) {
	shared := New(CSValidationFailed, "a tenant is required")
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			want := fmt.Sprintf("req_%d", i)
			if env := decodeEnvelope(t, second(Encode(shared, want))); env.Error.RequestID != want {
				t.Errorf("request_id = %q, want %q", env.Error.RequestID, want)
			}
		}()
	}
	wg.Wait()
	if shared.RequestID != "" {
		t.Fatalf("Encode wrote the request ID %q into the error it was given", shared.RequestID)
	}
}

// A request ID the error already carries wins over the one of the request.
func TestEncodeKeepsTheRequestIDOfTheError(t *testing.T) {
	err := WithRequestID(New(CSRuntimeException, "boom"), "req_origin")
	if env := decodeEnvelope(t, second(Encode(err, "req_here"))); env.Error.RequestID != "req_origin" {
		t.Fatalf("request_id = %q, want req_origin", env.Error.RequestID)
	}
}

func second(_ int, body []byte) []byte { return body }

// An error the server raised as internal keeps its own message, which is
// meant for the client, and its cause goes to the log.
func TestEncodeLogsTheCauseOfAnInternalError(t *testing.T) {
	logged := captureLog(t)
	err := Wrap(CSInternal, "failed to encode the schedule", stdErrors.New("json: unsupported value: NaN"))
	status, body := Encode(err, "req_4")
	env := decodeEnvelope(t, body)
	if status != http.StatusInternalServerError || env.Error.Message != "failed to encode the schedule" || strings.Contains(string(body), "NaN") {
		t.Fatalf("Encode = %d %s", status, body)
	}
	if !strings.Contains(logged.String(), "NaN") {
		t.Fatalf("the log does not have the cause: %q", logged.String())
	}
}
