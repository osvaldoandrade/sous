package control

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/activations"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// activationReads is the use case that reads activations.
func (s *server) activationReads() *activations.Service {
	return activations.New(activationStore{s.store}, s.readOptions()...)
}

// activationStore gives the use case the pages of logs that the store keeps.
type activationStore struct {
	persistence.Provider
}

// ListLogs reads a page of the log of an activation.
func (s activationStore) ListLogs(ctx context.Context, tenant, activationID string, offset, limit int64) (activations.LogPage, error) {
	page, err := s.Provider.ListLogs(ctx, tenant, activationID, offset, limit)
	return activations.LogPage{Lines: page.Lines, Next: page.Next, Truncated: page.Truncated}, err
}

// getActivation serves GET /v1/tenants/{tenant}/activations/{id}. With
// ?wait= it holds the answer until the activation finished or the wait is
// over, and answers the record either way: its status tells which.
func (s *server) getActivation(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:activation:read")
	if !ok {
		return
	}
	wait, err := waitOf(r.URL.Query().Get("wait"))
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.allowWait(w, r, wait)
	rec, err := s.activationReads().Await(r.Context(), tenant, chi.URLParam(r, "activation_id"), wait)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if rec.ResultTruncated {
		// Surface the truncation flag in the response header so CLIs and
		// dashboards can flag oversized results without having to inspect
		// the body. See wiki/Developers-REST-API.md "Activations" and
		// wiki/Operators-Capacity-and-Limits.md.
		w.Header().Set("X-CS-Truncated", "result")
	}
	httpx.WriteJSON(w, http.StatusOK, activationOf(rec))
}

func (s *server) getActivationLogs(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:activation:read")
	if !ok {
		return
	}
	query := r.URL.Query()
	// A limit that is not a number asks for the default page.
	limit, _ := strconv.ParseInt(query.Get("limit"), 10, 64)
	page, err := s.activationReads().Logs(r.Context(), tenant, chi.URLParam(r, "activation_id"), parseCursor(query.Get("cursor")), limit)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if page.Truncated {
		w.Header().Set("X-CS-Truncated", "logs")
	}
	// The client may ask for the page as a stream, so that a CLI can tail
	// without buffering. See wiki/Developers-REST-API.md "Activations".
	switch negotiateLogStream(r) {
	case "ndjson":
		writeLogsNDJSON(w, page.Lines, page.Next, page.Truncated)
	case "sse":
		writeLogsSSE(w, page.Lines, page.Next, page.Truncated)
	default:
		httpx.WriteJSON(w, http.StatusOK, activationLogsOf(page))
	}
}

// parseCursor and encodeCursor convert a log offset. A missing or malformed
// cursor starts at the beginning.
func parseCursor(v string) int64 {
	offset, err := strconv.ParseInt(v, 10, 64)
	if err != nil || offset < 0 {
		return 0
	}
	return offset
}

func encodeCursor(offset int64) string { return strconv.FormatInt(max(0, offset), 10) }

// negotiateLogStream returns the streaming mode requested by the client:
// "ndjson" for application/x-ndjson, "sse" for text/event-stream, "" for the
// default JSON envelope. The ?format= query parameter wins over the Accept
// header so CLIs can opt in without juggling headers.
func negotiateLogStream(r *http.Request) string {
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format"))) {
	case "ndjson":
		return "ndjson"
	case "sse":
		return "sse"
	}
	accept := strings.ToLower(r.Header.Get("Accept"))
	if strings.Contains(accept, "application/x-ndjson") {
		return "ndjson"
	}
	if strings.Contains(accept, "text/event-stream") {
		return "sse"
	}
	return ""
}

// writeLogsNDJSON emits one JSON object per line: each chunk first, then a
// trailing object that carries the next cursor and truncation flag so the
// client can stop or paginate cleanly. The response is flushed eagerly so
// `cs activation logs --follow` can stream without buffering.
func writeLogsNDJSON(w http.ResponseWriter, chunks []string, next int64, truncated bool) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	for _, c := range chunks {
		_, _ = w.Write([]byte(c))
		_, _ = w.Write([]byte("\n"))
		if flusher != nil {
			flusher.Flush()
		}
	}
	trailer, _ := json.Marshal(api.LogTrailer{EOF: true, NextCursor: encodeCursor(next), Truncated: truncated})
	_, _ = w.Write(trailer)
	_, _ = w.Write([]byte("\n"))
	if flusher != nil {
		flusher.Flush()
	}
}

// writeLogsSSE emits chunks as Server-Sent Events. Each chunk becomes a "log"
// event; a final "eof" event carries the next cursor and truncation flag.
func writeLogsSSE(w http.ResponseWriter, chunks []string, next int64, truncated bool) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	for _, c := range chunks {
		_, _ = w.Write([]byte("event: log\ndata: "))
		_, _ = w.Write([]byte(c))
		_, _ = w.Write([]byte("\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
	}
	trailer, _ := json.Marshal(api.LogTrailer{NextCursor: encodeCursor(next), Truncated: truncated})
	_, _ = w.Write([]byte("event: eof\ndata: "))
	_, _ = w.Write(trailer)
	_, _ = w.Write([]byte("\n\n"))
	if flusher != nil {
		flusher.Flush()
	}
}
