package idempotent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/idempotency"
)

// stored is an answer as its record keeps it.
type stored struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    []byte            `json:"body,omitempty"`
}

// keyedRun is the run of a request that holds its key.
type keyedRun struct {
	store                    idempotency.Store
	key, fingerprint, runner string
}

// settle stores a successful answer, which the request repeated with its key
// gets from then on, and lets the key go after any other, so that the request
// repeated runs again. A key whose answer could not be stored is let go too.
func (k keyedRun) settle(ctx context.Context, answer *capturingWriter) error {
	if answer.status < 200 || answer.status > 299 {
		return k.store.Release(ctx, k.key, k.runner)
	}
	payload, err := json.Marshal(stored{Status: answer.status, Headers: replayable(answer.Header()), Body: answer.body.Bytes()})
	if err == nil {
		err = k.store.Commit(ctx, k.key, k.fingerprint, payload, "")
	}
	if err != nil {
		return errors.Join(err, k.store.Release(ctx, k.key, k.runner))
	}
	return nil
}

// replay writes a stored answer, marked as a replay.
func replay(w http.ResponseWriter, payload []byte) {
	var answer stored
	if err := json.Unmarshal(payload, &answer); err != nil || answer.Status == 0 {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSStorageReadFailed, "the stored answer of the Idempotency-Key cannot be read", err), "")
		return
	}
	for k, v := range answer.Headers {
		w.Header().Set(k, v)
	}
	w.Header().Set(ReplayHeader, "1")
	w.WriteHeader(answer.Status)
	_, _ = w.Write(answer.Body)
}

// replayable are the headers of an answer that its replay carries: all but
// those of the request that produced it.
func replayable(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, vs := range h {
		if strings.EqualFold(k, "X-Request-Id") || strings.EqualFold(k, ReplayHeader) || len(vs) == 0 {
			continue
		}
		out[k] = strings.Join(vs, ",")
	}
	return out
}

// capturingWriter keeps the status and the body of an answer while it writes
// them, for the record of the key.
type capturingWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	body        bytes.Buffer
}

// WriteHeader writes and keeps the status; a second one is ignored.
func (c *capturingWriter) WriteHeader(status int) {
	if c.wroteHeader {
		return
	}
	c.status, c.wroteHeader = status, true
	c.ResponseWriter.WriteHeader(status)
}

// Write writes and keeps the body.
func (c *capturingWriter) Write(b []byte) (int, error) {
	if !c.wroteHeader {
		c.WriteHeader(http.StatusOK)
	}
	c.body.Write(b)
	return c.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the connection, to move the write
// deadline of a long invocation.
func (c *capturingWriter) Unwrap() http.ResponseWriter { return c.ResponseWriter }
