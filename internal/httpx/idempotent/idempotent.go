// Package idempotent makes the requests of an HTTP API that carry an
// Idempotency-Key take effect once, over the records of internal/idempotency:
//
//   - The same request again with the key gets the stored answer, marked with
//     the header X-CS-Idempotency-Replay: 1, and the handler does not run.
//   - Another request with the key is 409 CS_IDEMPOTENCY_CONFLICT.
//   - The same request while the first one runs, at this replica or another,
//     is 409 CS_IDEMPOTENCY_CONFLICT with Retry-After: the first run holds the
//     key until it answers, or until its hold ends when its process stopped.
//
// Only a successful answer (2xx) is stored. Any other lets the key go, so
// that the request repeated with it runs again: an error says that nothing
// took effect, or that the request may be repeated. The key of a request is
// named after its caller and its resource (Options.Scope), its method and its
// path, so that callers choose their keys independently.
//
// The middleware must run after the caller was authenticated: a stored
// answer goes only to the caller that made the request.
package idempotent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/idempotency"
)

// Header is the request header that carries the key.
const Header = "Idempotency-Key"

// ReplayHeader marks an answer that is the stored answer of an earlier
// request with the same key.
const ReplayHeader = "X-CS-Idempotency-Replay"

// retryAfter is when a request that found its key held is told to come back,
// in seconds.
const retryAfter = "1"

// settleTimeout bounds the write that stores an answer or lets a key go.
const settleTimeout = 5 * time.Second

// defaultHold is how long a request holds its key when Options.Hold is not
// set.
const defaultHold = time.Minute

// keyPattern is the form of a key: 8 to 128 letters, digits, - and _.
var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,128}$`)

// Logger reports an answer that could not be stored. *observability.Logger
// is one.
type Logger interface {
	Warn(ctx context.Context, message string)
}

// Options are the store and the rules of the middleware.
type Options struct {
	// Store keeps the records of the keys. The middleware lets every request
	// through when it is nil.
	Store idempotency.Store
	// TTL is how long the answer of a request is kept.
	TTL time.Duration
	// Hold is how long a request may hold its key while it runs, at most: a
	// minute when nil.
	Hold func(r *http.Request) time.Duration
	// Scope names the caller and the resource of a request, such as its
	// tenant and the subject of its token.
	Scope func(r *http.Request) []string
	// Exempt, when set, picks the requests whose key is not honoured, such
	// as one whose answer holds a secret that must not be stored.
	Exempt func(r *http.Request) bool
	// MaxBodyBytes is the largest body a request with a key may have:
	// httpx.MaxJSONBytes when 0.
	MaxBodyBytes int64
	// RequestID gives the ID a request is answered with.
	RequestID func(r *http.Request) string
	// Logger reports the answers that could not be stored. Nil reports
	// nothing.
	Logger Logger
}

// keyedIDKey carries the ID the key of a request determines.
type keyedIDKey struct{}

// KeyedID returns the ID that the Idempotency-Key of the request determines,
// the same for every attempt of the same request, or "" for a request without
// a key. A handler that starts work under an ID, such as an activation, uses
// it so that the work is the same whichever attempt starts it.
func KeyedID(ctx context.Context) string {
	id, _ := ctx.Value(keyedIDKey{}).(string)
	return id
}

// Middleware returns the middleware that honours the Idempotency-Key of the
// POST, PUT and PATCH requests it serves.
func Middleware(opts Options) func(http.Handler) http.Handler {
	if opts.MaxBodyBytes <= 0 {
		opts.MaxBodyBytes = httpx.MaxJSONBytes
	}
	if opts.Hold == nil {
		opts.Hold = func(*http.Request) time.Duration { return defaultHold }
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := strings.TrimSpace(r.Header.Get(Header))
			if key == "" || opts.Store == nil || !changes(r.Method) || opts.Exempt != nil && opts.Exempt(r) {
				next.ServeHTTP(w, r)
				return
			}
			opts.serve(w, r, next, key)
		})
	}
}

// changes reports whether a request of the method changes something, and so
// may carry a key.
func changes(method string) bool {
	return method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch
}

// serve runs the request with key once.
func (o Options) serve(w http.ResponseWriter, r *http.Request, next http.Handler, key string) {
	if !keyPattern.MatchString(key) {
		o.fail(w, r, cserrors.Invalid(Header, "must be 8 to 128 letters, digits, - and _"))
		return
	}
	body, err := readBody(w, r, o.MaxBodyBytes)
	if err != nil {
		o.fail(w, r, err)
		return
	}
	run := keyedRun{store: o.Store, key: o.recordKey(r, key), fingerprint: fingerprint(r, body)}
	id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(run.key+"\n"+run.fingerprint)).String()
	started, err := o.Store.Start(r.Context(), run.key, id, run.fingerprint, o.TTL, o.Hold(r))
	switch {
	case errors.Is(err, idempotency.ErrConflict):
		o.fail(w, r, cserrors.New(cserrors.CSIdempotencyConflict, "the Idempotency-Key was used with another request"))
		return
	case err != nil:
		o.fail(w, r, err)
		return
	case started.Record.Terminal:
		replay(w, started.Record.Result)
		return
	case !started.Run:
		w.Header().Set("Retry-After", retryAfter)
		o.fail(w, r, cserrors.New(cserrors.CSIdempotencyConflict, "a request with this Idempotency-Key is in progress; repeat it later for its answer"))
		return
	}
	run.runner = started.Record.Runner
	capture := &capturingWriter{ResponseWriter: w, status: http.StatusOK}
	next.ServeHTTP(capture, r.WithContext(context.WithValue(r.Context(), keyedIDKey{}, id)))
	// The caller may have hung up right after its answer, which must still be
	// stored for the next attempt.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), settleTimeout)
	defer cancel()
	if err := run.settle(ctx, capture); err != nil && o.Logger != nil {
		o.Logger.Warn(ctx, "the answer of a request with an Idempotency-Key was not stored: "+err.Error())
	}
}

// fail answers the request with err.
func (o Options) fail(w http.ResponseWriter, r *http.Request, err error) {
	requestID := ""
	if o.RequestID != nil {
		requestID = o.RequestID(r)
	}
	httpx.WriteHTTP(w, err, requestID)
}

// recordKey names the record of a key. JSON keeps the parts apart whatever
// they hold.
func (o Options) recordKey(r *http.Request, key string) string {
	var parts []string
	if o.Scope != nil {
		parts = o.Scope(r)
	}
	name, _ := json.Marshal(append(parts, r.Method, r.URL.EscapedPath(), key))
	return string(name)
}

// readBody reads the body of r, at most limit bytes, and puts it back for the
// handler.
func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	var buf bytes.Buffer
	_, err := buf.ReadFrom(http.MaxBytesReader(w, r.Body, limit))
	_ = r.Body.Close()
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return nil, cserrors.Wrap(cserrors.CSBodyTooLarge, "the request body is too large", err)
	case err != nil:
		return nil, cserrors.Wrap(cserrors.CSValidationFailed, "the request body could not be read", err)
	}
	r.Body = readCloser{bytes.NewReader(buf.Bytes())}
	r.ContentLength = int64(buf.Len())
	return buf.Bytes(), nil
}

// readCloser is a body read from memory.
type readCloser struct{ *bytes.Reader }

// Close does nothing.
func (readCloser) Close() error { return nil }

// fingerprint tells requests with the same key apart: their query and their
// body. Their method and path name the record already.
func fingerprint(r *http.Request, body []byte) string {
	return idempotency.Fingerprint(append([]byte(r.URL.RawQuery+"\n"), body...))
}
