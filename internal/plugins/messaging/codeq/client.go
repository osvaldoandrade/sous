package codeq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

const (
	apiPrefix = "/v1/codeq"
	// requestTimeout bounds a call beyond the time it asked codeQ to wait.
	requestTimeout = 15 * time.Second
	// defaultClaimWait is how long codeQ holds a claim when a topic has no
	// task. A consumer that stops waits for the claim it made (claimTask), so
	// this is also how long that may take: a longer wait would save requests
	// and slow every change of a subscription and every stop of an invoker.
	defaultClaimWait = 2 * time.Second
	// claimMargin is how much later than its wait the answer to a claim is
	// still waited for by a consumer that stops.
	claimMargin      = 3 * time.Second
	maxResponseBytes = 32 << 20

	statusCompleted = "COMPLETED"
	statusFailed    = "FAILED"
)

// statusError is a codeQ answer other than the expected one.
type statusError struct {
	op     string
	status int
	code   string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("codeQ refused to %s: %d %s", e.op, e.status, e.code)
}

// hasStatus reports whether codeQ answered err with status.
func hasStatus(err error, status int) bool {
	var se *statusError
	return errors.As(err, &se) && se.status == status
}

// settled reports that codeQ refused a change because the task is no longer
// this worker's to change: it already has a result, or its lease ran out and
// it was queued again. Either way there is nothing left to do for it here.
func settled(err error) bool {
	var se *statusError
	if !errors.As(err, &se) {
		return false
	}
	switch se.status {
	case http.StatusConflict, http.StatusNotFound:
		return true
	case http.StatusForbidden:
		return se.code == "not-owner"
	}
	return false
}

// retryable reports whether repeating the same call can succeed: codeQ could
// not be reached, or it answered that it is overloaded or not ready.
func retryable(err error) bool {
	var se *statusError
	if errors.As(err, &se) {
		return se.status >= 500 || se.status == http.StatusTooManyRequests
	}
	var ue *url.Error
	return errors.As(err, &ue)
}

// task is a task of codeQ as a worker claims it.
type task struct {
	ID       string `json:"id"`
	Command  string `json:"command"`
	Payload  string `json:"payload"`
	Attempts int    `json:"attempts"`
}

// client speaks codeQ's HTTP API. Every call names the owner whose queues it
// reaches; codeQ derives the tenant from that owner's token.
type client struct {
	baseURL string
	http    *http.Client
	tokens  *tokenSource
}

// newClient returns a client of the codeQ at baseURL. It exchanges the
// installation's credential, and those of tenants that tenantSecrets holds,
// for tokens at tokenURL.
func newClient(baseURL, tokenURL, credential string, tenantSecrets secrets.Provider) *client {
	// A worker holds one long-poll per thread.
	httpClient := tikti.NewHTTPClient(256)
	return &client{
		baseURL: baseURL,
		http:    httpClient,
		tokens: &tokenSource{
			tokenURL: tokenURL,
			platform: credential,
			secrets:  tenantSecrets,
			client:   httpClient,
			now:      time.Now,
			keys:     map[owner]*tikti.APIKey{},
		},
	}
}

// apiRequest is one call of codeQ's API.
type apiRequest struct {
	// op says what the call does, in errors.
	op     string
	method string
	path   string
	// body is encoded as JSON when it is set.
	body any
	// wait is how long the call asks codeQ to hold it for an answer.
	wait time.Duration
	// want is the status of success.
	want int
	// out receives the answer when it is set.
	out any
}

// call performs one request. A refused token is replaced once: Tikti may have
// rotated its signing key or revoked the credential since it was cached.
func (c *client) call(ctx context.Context, o owner, req apiRequest) error {
	var raw []byte
	if req.body != nil {
		var err error
		if raw, err = json.Marshal(req.body); err != nil {
			return fmt.Errorf("encode the request to %s: %w", req.op, err)
		}
	}
	for attempt := 0; ; attempt++ {
		token, err := c.tokens.Token(ctx, o)
		if err != nil {
			return err
		}
		err = c.send(ctx, token, req, raw)
		if attempt == 0 && hasStatus(err, http.StatusUnauthorized) && c.tokens.Replace(o, token) {
			continue
		}
		return err
	}
}

// send makes one HTTP request with token and body, the encoded req.body.
func (c *client) send(ctx context.Context, token string, req apiRequest, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout+req.wait)
	defer cancel()
	target := c.baseURL + apiPrefix + req.path
	httpReq, err := http.NewRequestWithContext(ctx, req.method, target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return &url.Error{Op: req.method, URL: target, Err: err}
	}
	if resp.StatusCode != req.want {
		var problem struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(raw, &problem)
		return &statusError{op: req.op, status: resp.StatusCode, code: problem.Error}
	}
	if req.out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, req.out); err != nil {
		return fmt.Errorf("decode codeQ's answer to %s: %w", req.op, err)
	}
	return nil
}

// seconds is d in whole seconds, as codeQ takes durations.
func seconds(d time.Duration) int { return int(d / time.Second) }

// normalizeBaseURL trims the base URL of codeQ and gives one without a
// scheme http://.
func normalizeBaseURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" || strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		return trimmed
	}
	return "http://" + trimmed
}
