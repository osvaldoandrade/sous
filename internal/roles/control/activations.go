package control

import (
	"context"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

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
	return activations.LogPage{Lines: page.Lines, Next: page.Next, Truncated: page.Truncated, End: page.End}, err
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
	if err != nil && r.Context().Err() != nil {
		return // the client went away while it waited: nobody to answer
	}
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

// getActivationLogs serves GET .../activations/{id}/logs: a page of the log,
// as JSON, as NDJSON or as Server-Sent Events. With ?wait= the request is
// held until the page holds a line or ends the log, or the wait is over, so
// that a reader that follows a log does not ask again and again while the
// function runs.
func (s *server) getActivationLogs(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:activation:read")
	if !ok {
		return
	}
	query := r.URL.Query()
	wait, err := waitOf(query.Get("wait"))
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.allowWait(w, r, wait)
	// A limit that is not a number asks for the default page.
	limit, _ := strconv.ParseInt(query.Get("limit"), 10, 64)
	page, err := s.activationReads().AwaitLogs(r.Context(), tenant, chi.URLParam(r, "activation_id"), parseCursor(query.Get("cursor")), limit, wait)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if page.Truncated {
		w.Header().Set("X-CS-Truncated", "logs")
	}
	// The client may ask for the page as a stream of entries, whose trailer
	// says whether the log is complete. See wiki/Developers-REST-API.md
	// "Activation logs".
	switch negotiateLogStream(r) {
	case "ndjson":
		writeLogsNDJSON(w, page)
	case "sse":
		writeLogsSSE(w, page)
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
