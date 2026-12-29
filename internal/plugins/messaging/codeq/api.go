package codeq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// create enqueues a task under an ID chosen by the caller. Creating the same
// ID again returns the existing task, so the call is safe to repeat. With
// maxAttempts 0 the installation of codeQ decides.
func (c *client) create(ctx context.Context, o owner, id, command string, payload any, maxAttempts int) error {
	body := map[string]any{"taskId": id, "command": command, "payload": payload}
	if maxAttempts > 0 {
		body["maxAttempts"] = maxAttempts
	}
	return c.call(ctx, o, apiRequest{op: "create a task", method: http.MethodPost, path: "/tasks", body: body, want: http.StatusAccepted})
}

// claim leases the next task of a command, waiting up to wait for one.
func (c *client) claim(ctx context.Context, o owner, command string, lease, wait time.Duration) (task, bool, error) {
	body := map[string]any{"commands": []string{command}, "leaseSeconds": seconds(lease), "waitSeconds": seconds(wait)}
	var out task
	err := c.call(ctx, o, apiRequest{op: "claim a task", method: http.MethodPost, path: "/tasks/claim", body: body, wait: wait, want: http.StatusOK, out: &out})
	if hasStatus(err, http.StatusNoContent) {
		return task{}, false, nil
	}
	if err != nil {
		return task{}, false, err
	}
	return out, true, nil
}

// heartbeat extends the lease of a task in hand by lease.
func (c *client) heartbeat(ctx context.Context, o owner, id string, lease time.Duration) error {
	body := map[string]any{"extendSeconds": seconds(lease)}
	return c.call(ctx, o, apiRequest{op: "extend a lease", method: http.MethodPost, path: taskPath(id, "/heartbeat"), body: body, want: http.StatusOK})
}

// submit answers a task in hand with its final status and result. message
// says why it failed.
func (c *client) submit(ctx context.Context, o owner, id, status string, result any, message string) error {
	body := map[string]any{"status": status, "result": result}
	if message != "" {
		body["error"] = message
	}
	return c.call(ctx, o, apiRequest{op: "submit a result", method: http.MethodPost, path: taskPath(id, "/result"), body: body, want: http.StatusOK})
}

// nack returns a task in hand to the queue, to be delivered again after delay.
// The delivery counts: after its last one codeQ dead-letters the task.
func (c *client) nack(ctx context.Context, o owner, id string, delay time.Duration, reason string) error {
	body := map[string]any{"delaySeconds": seconds(delay), "reason": reason}
	return c.call(ctx, o, apiRequest{op: "return a task", method: http.MethodPost, path: taskPath(id, "/nack"), body: body, want: http.StatusOK})
}

// deferTask gives a task in hand back to the queue for delay, without using
// up a delivery: nothing ran. counted reports that codeQ counted the delivery
// all the same, because the task came back as often as its maxDeferrals
// allows; the task may then be among the dead letters.
func (c *client) deferTask(ctx context.Context, o owner, id string, delay time.Duration, reason string) (counted bool, err error) {
	body := map[string]any{"delaySeconds": seconds(delay), "reason": reason}
	var out struct {
		Status string `json:"status"`
	}
	err = c.call(ctx, o, apiRequest{op: "give a task back", method: http.MethodPost, path: taskPath(id, "/defer"), body: body, want: http.StatusOK, out: &out})
	var refused *statusError
	if errors.As(err, &refused) && refused.status == http.StatusNotFound && refused.code != codeTaskNotFound {
		// A codeQ that has the route names the task it does not find.
		return false, fmt.Errorf("%w: %w", errNoDefer, err)
	}
	if err != nil {
		return false, err
	}
	return out.Status != statusDeferred, nil
}

// taskPath is the path of an action on a task.
func taskPath(id, suffix string) string { return "/tasks/" + url.PathEscape(id) + suffix }

// scheduleSpec is a codeQ schedule as its admin API takes and lists it.
type scheduleSpec struct {
	Cron        string          `json:"cron"`
	Timezone    string          `json:"timezone,omitempty"`
	Command     string          `json:"command"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	MaxAttempts int             `json:"maxAttempts,omitempty"`
	Paused      bool            `json:"paused,omitempty"`
}

// scheduleEntry is a schedule in codeQ's list of them.
type scheduleEntry struct {
	Name string       `json:"name"`
	Spec scheduleSpec `json:"spec"`
}

// putSchedule creates the schedule name or replaces it with spec.
func (c *client) putSchedule(ctx context.Context, o owner, name string, spec scheduleSpec) error {
	err := c.call(ctx, o, apiRequest{op: "set a schedule", method: http.MethodPut, path: schedulePath(name), body: spec, want: http.StatusOK})
	if hasStatus(err, http.StatusCreated) {
		return nil
	}
	return err
}

// deleteSchedule removes the schedule name. One that is not there is no
// error.
func (c *client) deleteSchedule(ctx context.Context, o owner, name string) error {
	err := c.call(ctx, o, apiRequest{op: "delete a schedule", method: http.MethodDelete, path: schedulePath(name), want: http.StatusNoContent})
	if hasStatus(err, http.StatusNotFound) {
		return nil
	}
	return err
}

// listSchedules returns the schedules of the owner.
func (c *client) listSchedules(ctx context.Context, o owner) ([]scheduleEntry, error) {
	var out struct {
		Schedules []scheduleEntry `json:"schedules"`
	}
	err := c.call(ctx, o, apiRequest{op: "list the schedules", method: http.MethodGet, path: "/admin/schedules", want: http.StatusOK, out: &out})
	return out.Schedules, err
}

// schedulePath is the path of a schedule in codeQ's admin API.
func schedulePath(name string) string { return "/admin/schedules/" + url.PathEscape(name) }
