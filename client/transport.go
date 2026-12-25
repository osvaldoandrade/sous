package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

const (
	// maxAnswerBytes bounds the body of an answer the client reads.
	maxAnswerBytes = 32 << 20
	// maxDrainBytes bounds what is read of a body that is not used, so that
	// its connection can be used again.
	maxDrainBytes = 64 << 10

	contentTypeJSON   = "application/json"
	contentTypeNDJSON = "application/x-ndjson"
	contentTypeGzip   = "application/gzip"
	contentTypeSBOM   = "application/vnd.cyclonedx+json"
)

// transport sends the calls of a client and of its copies: it holds what they
// share.
type transport struct {
	baseURL    string
	gatewayURL string
	http       *http.Client
	tokens     TokenSource
	retry      RetryPolicy
	userAgent  string

	// now, sleep and jitter are the clock, the wait and the randomness of the
	// retries, which tests replace.
	now    func() time.Time
	sleep  func(ctx context.Context, d time.Duration) error
	jitter func(n int64) int64
}

// call is one call of the API, sent once or more.
type call struct {
	method string
	// gateway sends the call to the gateway instead of the control plane.
	gateway bool
	// path is escaped.
	path        string
	query       url.Values
	body        []byte
	contentType string
	accept      string
	header      http.Header
	// once sends the call once whatever it carries, for a call that the
	// server does not make idempotent.
	once bool
	// web reads only the gateway's own errors as errors: an answer marked as
	// the function's, or that is not an error envelope, is the function's.
	web bool
	// public sends no token, for the routes that need none.
	public bool
}

// answer is the answer of a call.
type answer struct {
	status int
	header http.Header
	body   []byte
}

func (c *call) String() string { return c.method + " " + c.path }

// do sends c until it has an answer the retry policy keeps, and returns it.
// An answer that is an error becomes an *APIError.
func (t *transport) do(ctx context.Context, c *call, opts []CallOption) (*answer, error) {
	o := applyOptions(opts)
	if o.err != nil {
		return nil, fmt.Errorf("sous: %s: %w", c, o.err)
	}
	if c.once {
		o.idempotencyKey = ""
	}
	header := t.header(c, o)
	query := c.query
	if len(o.query) > 0 {
		query = url.Values{}
		for k, v := range c.query {
			query[k] = v
		}
		for k, v := range o.query {
			query[k] = v
		}
	}
	target := t.baseURL
	if c.gateway {
		target = t.gatewayURL
	}
	target += c.path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}

	retry := !c.once && repeatable(c.method, o.idempotencyKey, c.web)
	attempts := t.retry.attempts()
	tokens := t.tokens
	if c.public {
		tokens = nil
	}
	// renewed says that the token was renewed after a 401, which happens
	// once; fresh, that the next attempt sends the renewed token.
	renewed, fresh := false, false
	var token string
	for attempt := 1; ; attempt++ {
		if tokens != nil && !fresh {
			var err error
			if token, err = tokens.Token(ctx); err != nil {
				return nil, fmt.Errorf("sous: %s: get a token: %w", c, err)
			}
		}
		fresh = false
		a, err := t.send(ctx, c, target, header, token)
		if err != nil {
			// An attempt without a complete answer is repeated: one that got
			// no answer, or one whose body broke off. An answer longer than
			// the client reads is not: the same request would get it again.
			if ctx.Err() == nil && retry && attempt < attempts && !errors.Is(err, ErrAnswerTooLarge) {
				if werr := t.wait(ctx, t.retry.backoff(attempt, t.jitter)); werr == nil {
					continue
				}
			}
			return nil, fmt.Errorf("sous: %s: %w", c, err)
		}
		apiErr := t.failure(c, a)
		if apiErr == nil {
			return a, nil
		}
		if apiErr.Status == http.StatusUnauthorized && !renewed {
			if refresher, ok := tokens.(TokenRefresher); ok {
				renewed = true
				renewedToken, rerr := refresher.Refresh(ctx, token)
				if rerr != nil {
					// The 401 is why the token was renewed; the call ends with
					// why it could not be.
					return nil, fmt.Errorf("sous: %s: renew the token: %w", c, rerr)
				}
				token, fresh = renewedToken, true
				// The renewal and its retry come on top of the attempts.
				attempt--
				continue
			}
		}
		if retry && attempt < attempts && transient(apiErr.Status) {
			delay := apiErr.RetryAfter
			if delay == 0 {
				delay = t.retry.backoff(attempt, t.jitter)
			}
			if delay <= t.retry.maxDelay() && fitsDeadline(ctx, t.now(), delay) {
				if t.wait(ctx, delay) == nil {
					continue
				}
			}
		}
		return nil, apiErr
	}
}

// wait sleeps before another attempt.
func (t *transport) wait(ctx context.Context, d time.Duration) error {
	if !fitsDeadline(ctx, t.now(), d) {
		return context.DeadlineExceeded
	}
	return t.sleep(ctx, d)
}

// header returns the headers of every attempt of c.
func (t *transport) header(c *call, o callOptions) http.Header {
	h := http.Header{}
	for k, v := range c.header {
		h[k] = append([]string(nil), v...)
	}
	for k, v := range o.header {
		h[k] = append(h[k], v...)
	}
	h.Set("User-Agent", t.userAgent)
	if c.accept != "" {
		h.Set("Accept", c.accept)
	}
	if c.contentType != "" {
		h.Set("Content-Type", c.contentType)
	}
	if o.idempotencyKey != "" {
		h.Set("Idempotency-Key", o.idempotencyKey)
	}
	return h
}

// send makes one attempt of c and reads its answer, bounded.
func (t *transport) send(ctx context.Context, c *call, target string, header http.Header, token string) (*answer, error) {
	var body io.Reader
	if c.body != nil {
		body = bytes.NewReader(c.body)
	}
	req, err := http.NewRequestWithContext(ctx, c.method, target, body)
	if err != nil {
		return nil, err
	}
	req.Header = header.Clone()
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := t.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBytes))
		_ = resp.Body.Close()
	}()
	raw, err := readBounded(resp.Body, maxAnswerBytes)
	if err != nil {
		return nil, err
	}
	return &answer{status: resp.StatusCode, header: resp.Header, body: raw}, nil
}

// failure returns the error an answer of c is, or nil for an answer that is
// not one.
func (t *transport) failure(c *call, a *answer) *APIError {
	if c.web {
		if !gatewaysOwn(a) {
			return nil
		}
	} else if a.status >= 200 && a.status < 300 {
		return nil
	}
	return decodeError(a.status, a.header, a.body, t.now())
}

// gatewaysOwn reports whether an answer through the gateway is the gateway's
// own error, and not what a function answered. The gateway marks the answers
// of functions (api.HeaderAnswerFrom). An answer without the mark, as every
// answer of a gateway older than it, is the gateway's only with a status of
// 400 or more, a JSON content type and the error envelope: a function may
// answer anything else, and its answer is never an error, a reason to renew
// a token or a reason to send the request again.
func gatewaysOwn(a *answer) bool {
	return a.status >= http.StatusBadRequest &&
		a.header.Get(api.HeaderAnswerFrom) != api.AnswerFromFunction &&
		isJSON(a.header.Get("Content-Type")) &&
		isEnvelope(a.body)
}

// isJSON reports whether a Content-Type names JSON: application/json, or a
// type that ends in +json, whatever its case and its parameters.
func isJSON(contentType string) bool {
	mediaType, _, _ := strings.Cut(contentType, ";")
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	return mediaType == contentTypeJSON || strings.HasSuffix(mediaType, "+json")
}

// readBounded reads r to its end, and fails when it holds more than limit
// bytes.
func readBounded(r io.Reader, limit int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%w: more than %d bytes", ErrAnswerTooLarge, limit)
	}
	return raw, nil
}

// doJSON sends c with in, if not nil, as its JSON body, and decodes the JSON
// of the answer into out, if not nil.
func (t *transport) doJSON(ctx context.Context, c *call, in, out any, opts []CallOption) error {
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("sous: %s: encode the request: %w", c, err)
		}
		c.body, c.contentType = raw, contentTypeJSON
	}
	c.accept = contentTypeJSON
	a, err := t.do(ctx, c, opts)
	if err != nil {
		return err
	}
	if out == nil || a.status == http.StatusNoContent {
		return nil
	}
	if err := json.Unmarshal(a.body, out); err != nil {
		return fmt.Errorf("sous: %s: decode the answer (status %d): %w", c, a.status, err)
	}
	return nil
}

// get reads the JSON answer of a GET of path into out.
func (t *transport) get(ctx context.Context, path string, query url.Values, out any, opts []CallOption) error {
	return t.doJSON(ctx, &call{method: http.MethodGet, path: path, query: query}, nil, out, opts)
}

// itoa64 formats a number of a path or a query.
func itoa64(n int64) string { return strconv.FormatInt(n, 10) }
