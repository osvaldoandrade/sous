// Idempotency middleware for cs-http-gateway.
//
// This middleware enforces the contract described in wiki/Event-Sources-HTTP.md:
//
//   - A request that carries an `Idempotency-Key` header is identified by the
//     caller, the function reference and the key. Its answer is stored with a
//     fingerprint of the request.
//   - The same request again gets the stored answer, marked with the header
//     `X-CS-Idempotency-Replay: 1`.
//   - Another request with the same key gets `409 CS_IDEMPOTENCY_CONFLICT`
//     per wiki/Reference-Error-Codes.md, and the function does not run.
//   - Both requests share one activation ID, so the function runs once even
//     if the first answer was lost with the gateway that produced it.
//
// It must run after the caller was authorized for the function: a stored
// answer is as confidential as the function itself.
//
// The gateway keeps the records in the database, so a retry that reaches
// another replica, or the same one after a restart, is replayed as well.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/authz"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/observability"
)

// idempotencyHeader is the request header that opts a call into dedup.
const idempotencyHeader = "Idempotency-Key"

// idempotencyReplayHeader is the response header set on cache hits so clients
// can distinguish a fresh execution from a replayed cached result.
const idempotencyReplayHeader = "X-CS-Idempotency-Replay"

// defaultIdempotencyTTL is used when no per-function timeout is available.
// Production deployments should override this via configuration; the value
// here mirrors the wiki/Event-Sources-HTTP.md default of (function_timeout +
// 3600s) for a 1h function timeout floor.
const defaultIdempotencyTTL = time.Hour

// idempotencyCommitTimeout bounds the write that follows an answer.
const idempotencyCommitTimeout = 5 * time.Second

// idempotencyKeyPattern enforces the wire format documented in
// wiki/Event-Sources-HTTP.md ("Idempotency"): `[A-Za-z0-9_-]{8,128}`.
var idempotencyKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,128}$`)

// cachedResponse is the persisted payload for replayed idempotent calls.
// It is JSON-encoded into the idempotency.Store record so the contract stays
// implementation-agnostic.
type cachedResponse struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    []byte            `json:"body,omitempty"`
}

// notRunKey carries, from the middleware to the handler, where the handler
// reports that the function did not run.
type notRunKey struct{}

// markNotRun tells the idempotency middleware, if the request passed one,
// that the answer being written is not the function's.
func markNotRun(ctx context.Context) {
	if notRun, ok := ctx.Value(notRunKey{}).(*bool); ok {
		*notRun = true
	}
}

// keyed reports whether the request carries an Idempotency-Key that the
// middleware accepted.
func keyed(ctx context.Context) bool {
	_, ok := ctx.Value(notRunKey{}).(*bool)
	return ok
}

// idempotencyMiddleware returns a chi middleware that enforces the
// Idempotency-Key contract using the supplied store. ttl is the wall-clock
// TTL for new reservations; pass <=0 to use defaultIdempotencyTTL.
func idempotencyMiddleware(store idempotency.Store, ttl time.Duration) func(http.Handler) http.Handler {
	if ttl <= 0 {
		ttl = defaultIdempotencyTTL
	}
	logger := observability.NewLogger("cs-http-gateway")
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := strings.TrimSpace(r.Header.Get(idempotencyHeader))
			if key == "" || store == nil {
				next.ServeHTTP(w, r)
				return
			}
			if !idempotencyKeyPattern.MatchString(key) {
				cserrors.WriteHTTP(w,
					cserrors.New(cserrors.CSValidationFailed,
						"Idempotency-Key must match [A-Za-z0-9_-]{8,128}"),
					observability.RequestIDFromContext(r.Context()))
				return
			}

			// Buffer the body so downstream handlers can still read it after
			// the middleware computes the fingerprint.
			body, err := io.ReadAll(r.Body)
			if err != nil {
				cserrors.WriteHTTP(w,
					cserrors.New(cserrors.CSValidationFailed, "failed to read request body"),
					observability.RequestIDFromContext(r.Context()))
				return
			}
			_ = r.Body.Close()
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))

			storeKey := buildStoreKey(r, key)
			fp := fingerprint(r, body)
			activationID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(storeKey+"\n"+fp)).String()

			reserved, err := store.Reserve(r.Context(), storeKey, activationID, fp, ttl)
			if err != nil {
				if errors.Is(err, idempotency.ErrConflict) {
					cserrors.WriteHTTP(w,
						cserrors.New(cserrors.CSIdempotencyConflict,
							"Idempotency-Key reused with a different request body"),
						observability.RequestIDFromContext(r.Context()))
					return
				}
				cserrors.WriteHTTP(w, err, observability.RequestIDFromContext(r.Context()))
				return
			}

			if !reserved.Created && reserved.Record.Terminal {
				replayCachedResponse(w, reserved.Record.Result)
				return
			}

			// Wrap the response writer so we can capture the bytes the
			// downstream handler writes and persist them on success.
			cw := &capturingWriter{ResponseWriter: w, status: http.StatusOK}
			notRun := new(bool)
			ctx := context.WithValue(r.Context(), activationIDKey{}, activationID)
			next.ServeHTTP(cw, r.WithContext(context.WithValue(ctx, notRunKey{}, notRun)))

			// Only what the function answered is stored. A request that was
			// refused before the function ran, for lack of room for example,
			// is to be repeated and must then run. A server error may only
			// mean that the gateway could not get the outcome: the retry asks
			// for the same activation and gets what became of it.
			if *notRun || cw.status >= 500 {
				return
			}

			cached := cachedResponse{
				Status:  cw.status,
				Headers: filteredHeaders(cw.Header()),
				Body:    cw.body.Bytes(),
			}
			payload, err := json.Marshal(cached)
			if err != nil {
				return
			}
			// The caller may have hung up right after the answer, which must not
			// keep it from being replayed.
			commit, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), idempotencyCommitTimeout)
			defer cancel()
			if err := store.Commit(commit, storeKey, fp, payload, ""); err != nil {
				logger.Warn(commit, "the answer to a request with an Idempotency-Key was not stored: "+err.Error())
			}
		})
	}
}

type activationIDKey struct{}

// activationIDFrom returns the activation ID of the request: the one its
// Idempotency-Key determines, or a new one.
func activationIDFrom(ctx context.Context) string {
	if id, ok := ctx.Value(activationIDKey{}).(string); ok {
		return id
	}
	return uuid.NewString()
}

// buildStoreKey names the record of a key. Callers choose their keys
// independently, so the caller and the complete function reference are part of
// the name. JSON keeps the parts apart whatever they contain.
func buildStoreKey(r *http.Request, key string) string {
	principal, _ := authz.PrincipalFromContext(r.Context())
	name, _ := json.Marshal([]string{
		chi.URLParam(r, "tenant"), principal.Sub, chi.URLParam(r, "namespace"), chi.URLParam(r, "function"), chi.URLParam(r, "ref"), key,
	})
	return string(name)
}

// fingerprint tells different requests with the same key apart. It covers what
// the function sees of a request except its headers, which clients and proxies
// change between attempts.
func fingerprint(r *http.Request, body []byte) string {
	head, _ := json.Marshal([]string{r.Method, r.URL.EscapedPath(), r.URL.RawQuery})
	return idempotency.Fingerprint(append(append(head, '\n'), body...))
}

// replayCachedResponse writes a previously captured response back to the
// client and tags it with the replay header so observers can distinguish
// fresh vs. replayed activations.
func replayCachedResponse(w http.ResponseWriter, payload []byte) {
	var cached cachedResponse
	if err := json.Unmarshal(payload, &cached); err != nil {
		// Fall through to a generic 500 rather than crash the gateway.
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSRuntimeException, "cached response corrupt"), "")
		return
	}
	for k, v := range cached.Headers {
		w.Header().Set(k, v)
	}
	w.Header().Set(idempotencyReplayHeader, "1")
	status := cached.Status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	if len(cached.Body) > 0 {
		_, _ = w.Write(cached.Body)
	}
}

// filteredHeaders copies the captured response headers minus any that would
// be meaningless or harmful to replay (e.g. per-request correlation IDs).
func filteredHeaders(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, vs := range h {
		if strings.EqualFold(k, "X-Request-Id") || strings.EqualFold(k, idempotencyReplayHeader) {
			continue
		}
		if len(vs) > 0 {
			out[k] = strings.Join(vs, ",")
		}
	}
	return out
}

// capturingWriter buffers status + body so the middleware can persist the
// terminal response for later replay. It still flushes everything to the
// real ResponseWriter so the original caller observes a normal response.
type capturingWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	body        bytes.Buffer
}

func (c *capturingWriter) WriteHeader(status int) {
	if c.wroteHeader {
		return
	}
	c.status = status
	c.wroteHeader = true
	c.ResponseWriter.WriteHeader(status)
}

func (c *capturingWriter) Write(b []byte) (int, error) {
	if !c.wroteHeader {
		c.WriteHeader(http.StatusOK)
	}
	c.body.Write(b)
	return c.ResponseWriter.Write(b)
}
