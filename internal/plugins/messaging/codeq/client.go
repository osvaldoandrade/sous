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
)

const (
	apiPrefix = "/v1/codeq"
	// requestTimeout bounds a call beyond the time it asked codeQ to wait.
	requestTimeout = 15 * time.Second
	// maxWait is the longest a single long-poll is held. codeQ caps a claim
	// at 30 s; staying below it keeps proxies with 30 s idle limits happy.
	maxWait          = 20 * time.Second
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

// create enqueues a task under an ID chosen by the caller. Creating the same
// ID again returns the existing task, so the call is safe to repeat. With
// maxAttempts 0 the installation of codeQ decides.
func (c *client) create(ctx context.Context, o owner, id, command string, payload any, maxAttempts int) error {
	body := map[string]any{"taskId": id, "command": command, "payload": payload}
	if maxAttempts > 0 {
		body["maxAttempts"] = maxAttempts
	}
	return c.call(ctx, o, "create a task", http.MethodPost, "/tasks", body, 0, http.StatusAccepted, nil)
}

// claim leases the next task of a command, waiting up to wait for one.
func (c *client) claim(ctx context.Context, o owner, command string, lease, wait time.Duration) (task, bool, error) {
	body := map[string]any{"commands": []string{command}, "leaseSeconds": seconds(lease), "waitSeconds": seconds(wait)}
	var out task
	err := c.call(ctx, o, "claim a task", http.MethodPost, "/tasks/claim", body, wait, http.StatusOK, &out)
	if hasStatus(err, http.StatusNoContent) {
		return task{}, false, nil
	}
	if err != nil {
		return task{}, false, err
	}
	return out, true, nil
}

func (c *client) heartbeat(ctx context.Context, o owner, id string, lease time.Duration) error {
	return c.call(ctx, o, "extend a lease", http.MethodPost, taskPath(id, "/heartbeat"), map[string]any{"extendSeconds": seconds(lease)}, 0, http.StatusOK, nil)
}

func (c *client) submit(ctx context.Context, o owner, id, status string, result any, message string) error {
	body := map[string]any{"status": status, "result": result}
	if message != "" {
		body["error"] = message
	}
	return c.call(ctx, o, "submit a result", http.MethodPost, taskPath(id, "/result"), body, 0, http.StatusOK, nil)
}

func (c *client) nack(ctx context.Context, o owner, id string, delay time.Duration, reason string) error {
	body := map[string]any{"delaySeconds": seconds(delay), "reason": reason}
	return c.call(ctx, o, "return a task", http.MethodPost, taskPath(id, "/nack"), body, 0, http.StatusOK, nil)
}

// scheduleSpec is a codeQ schedule as its admin API takes and lists it.
type scheduleSpec struct {
	Cron        string          `json:"cron"`
	Timezone    string          `json:"timezone,omitempty"`
	Command     string          `json:"command"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	MaxAttempts int             `json:"maxAttempts,omitempty"`
	Paused      bool            `json:"paused,omitempty"`
}

type scheduleEntry struct {
	Name string       `json:"name"`
	Spec scheduleSpec `json:"spec"`
}

func (c *client) putSchedule(ctx context.Context, o owner, name string, spec scheduleSpec) error {
	err := c.call(ctx, o, "set a schedule", http.MethodPut, schedulePath(name), spec, 0, http.StatusOK, nil)
	if hasStatus(err, http.StatusCreated) {
		return nil
	}
	return err
}

func (c *client) deleteSchedule(ctx context.Context, o owner, name string) error {
	err := c.call(ctx, o, "delete a schedule", http.MethodDelete, schedulePath(name), nil, 0, http.StatusNoContent, nil)
	if hasStatus(err, http.StatusNotFound) {
		return nil
	}
	return err
}

func (c *client) listSchedules(ctx context.Context, o owner) ([]scheduleEntry, error) {
	var out struct {
		Schedules []scheduleEntry `json:"schedules"`
	}
	err := c.call(ctx, o, "list the schedules", http.MethodGet, "/admin/schedules", nil, 0, http.StatusOK, &out)
	return out.Schedules, err
}

func schedulePath(name string) string { return "/admin/schedules/" + url.PathEscape(name) }

// call performs one request. A refused token is replaced once: Tikti may have
// rotated its signing key or revoked the credential since it was cached.
func (c *client) call(ctx context.Context, o owner, op, method, path string, body any, wait time.Duration, want int, out any) error {
	var raw []byte
	if body != nil {
		var err error
		if raw, err = json.Marshal(body); err != nil {
			return fmt.Errorf("encode the request to %s: %w", op, err)
		}
	}
	for attempt := 0; ; attempt++ {
		token, err := c.tokens.Token(ctx, o)
		if err != nil {
			return err
		}
		err = c.send(ctx, token, op, method, path, raw, wait, want, out)
		if attempt == 0 && hasStatus(err, http.StatusUnauthorized) && c.tokens.Replace(o, token) {
			continue
		}
		return err
	}
}

func (c *client) send(ctx context.Context, token, op, method, path string, body []byte, wait time.Duration, want int, out any) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout+wait)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+apiPrefix+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return &url.Error{Op: method, URL: c.baseURL + apiPrefix + path, Err: err}
	}
	if resp.StatusCode != want {
		var problem struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(raw, &problem)
		return &statusError{op: op, status: resp.StatusCode, code: problem.Error}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("decode codeQ's answer to %s: %w", op, err)
	}
	return nil
}

func taskPath(id, suffix string) string { return "/tasks/" + url.PathEscape(id) + suffix }

func seconds(d time.Duration) int { return int(d / time.Second) }

func normalizeBaseURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" || strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		return trimmed
	}
	return "http://" + trimmed
}
