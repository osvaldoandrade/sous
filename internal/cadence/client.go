package cadence

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Client is what the poller asks of the workflow service: tasks to run, and
// the answers it gives for them.
type Client interface {
	// PollActivityTask long-polls the tasklist for the next activity. A nil
	// task with a nil error means the long poll ended without work.
	PollActivityTask(ctx context.Context, domain, tasklist, workerID string) (*ActivityTask, error)
	// RespondActivityCompleted answers an activity with its result payload.
	RespondActivityCompleted(ctx context.Context, taskToken string, payload []byte) error
	// RespondActivityFailed answers an activity with a failure reason and
	// its details.
	RespondActivityFailed(ctx context.Context, taskToken, reason string, details []byte) error
	// RecordActivityHeartbeat tells the service that an activity is still
	// running, with details of its progress.
	RecordActivityHeartbeat(ctx context.Context, taskToken string, details []byte) error
	// PollDecisionTask long-polls Cadence for the next DecisionTask
	// on the given tasklist. A nil task (with nil error) means the
	// long-poll completed empty and the caller should re-poll.
	// E8.01 MVP: only one task is returned per call; pagination of
	// the embedded history.NextPageToken is deferred.
	PollDecisionTask(ctx context.Context, domain, tasklist, workerID string) (*DecisionTask, error)
	// RespondDecisionTaskCompleted ships the workflow executor's
	// decisions back to Cadence. taskToken is the opaque token from
	// the DecisionTask; decisions is the ordered list the executor
	// emitted during this activation.
	RespondDecisionTaskCompleted(ctx context.Context, taskToken []byte, decisions []Decision) error
}

// HTTPClient is the Client of a workflow service reached over HTTP with JSON
// bodies.
type HTTPClient struct {
	baseURL string
	http    *http.Client
}

var _ Client = (*HTTPClient)(nil)

// requestTimeout bounds one call to the workflow service, a long poll
// included.
const requestTimeout = 20 * time.Second

// NewHTTPClient returns the client of the workflow service at addr, a URL or
// a host:port reached over plain HTTP.
func NewHTTPClient(addr string) *HTTPClient {
	baseURL := addr
	if !strings.HasPrefix(baseURL, "http") {
		baseURL = "http://" + baseURL
	}
	return &HTTPClient{baseURL: strings.TrimRight(baseURL, "/"), http: &http.Client{Timeout: requestTimeout}}
}

// PollActivityTask long-polls the tasklist for the next activity.
func (c *HTTPClient) PollActivityTask(ctx context.Context, domain, tasklist, workerID string) (*ActivityTask, error) {
	payload := map[string]any{"domain": domain, "tasklist": tasklist, "worker_id": workerID}
	var resp struct {
		Task *ActivityTask `json:"task"`
	}
	if err := c.postJSON(ctx, "/v1/poll-activity-task", payload, &resp); err != nil {
		return nil, err
	}
	return resp.Task, nil
}

// RespondActivityCompleted answers an activity with its result payload.
func (c *HTTPClient) RespondActivityCompleted(ctx context.Context, taskToken string, payload []byte) error {
	return c.postJSON(ctx, "/v1/respond-activity-completed", map[string]any{
		"task_token":     taskToken,
		"payload_base64": string(payload),
	}, nil)
}

// RespondActivityFailed answers an activity with a failure reason and its
// details.
func (c *HTTPClient) RespondActivityFailed(ctx context.Context, taskToken, reason string, details []byte) error {
	return c.postJSON(ctx, "/v1/respond-activity-failed", map[string]any{
		"task_token":     taskToken,
		"reason":         reason,
		"details_base64": string(details),
	}, nil)
}

// RecordActivityHeartbeat tells the service that an activity is still
// running.
func (c *HTTPClient) RecordActivityHeartbeat(ctx context.Context, taskToken string, details []byte) error {
	return c.postJSON(ctx, "/v1/record-activity-heartbeat", map[string]any{
		"task_token":     taskToken,
		"details_base64": string(details),
	}, nil)
}

// PollDecisionTask long-polls the workflow service for the next
// DecisionTask. The HTTP contract mirrors PollActivityTask: the
// service returns {"task": null} when the long-poll deadline expires
// without a delivery, which decodes to (nil, nil) so the caller can
// re-poll without distinguishing "timeout" from "no work".
func (c *HTTPClient) PollDecisionTask(ctx context.Context, domain, tasklist, workerID string) (*DecisionTask, error) {
	payload := map[string]any{"domain": domain, "tasklist": tasklist, "worker_id": workerID}
	var resp struct {
		Task *DecisionTask `json:"task"`
	}
	if err := c.postJSON(ctx, "/v1/poll-decision-task", payload, &resp); err != nil {
		return nil, err
	}
	return resp.Task, nil
}

// RespondDecisionTaskCompleted ships the executor-produced decisions
// back to Cadence. taskToken is sent verbatim (base64-encoded by the
// JSON encoder, since it's a byte slice); decisions is the ordered
// list the workflow emitted during this activation. The HTTP service
// returns 2xx with an empty body on success; any non-2xx surfaces as
// a wrapped error so the caller's retry/backoff path engages.
func (c *HTTPClient) RespondDecisionTaskCompleted(ctx context.Context, taskToken []byte, decisions []Decision) error {
	return c.postJSON(ctx, "/v1/respond-decision-task-completed", map[string]any{
		"task_token": taskToken,
		"decisions":  decisions,
	}, nil)
}

// postJSON posts payload as JSON to path and decodes the answer into out,
// when out is not nil. An answer other than 2xx is an error.
func (c *HTTPClient) postJSON(ctx context.Context, path string, payload, out any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode the request to cadence endpoint %s: %w", path, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("cadence endpoint %s returned %d", path, resp.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}
