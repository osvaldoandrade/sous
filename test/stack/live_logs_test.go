//go:build stack

package stack

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
)

// liveLogger logs a line, keeps busy for four seconds, logs another and
// answers: long enough that a reader that follows its log reads the first
// line while it runs.
const liveLogger = `export default function(event, ctx) {
  cs.log.info("first " + event.n);
  const end = Date.now() + 4000;
  while (Date.now() < end) {}
  cs.log.info("second " + event.n);
  return { statusCode: 200, body: "done" };
}`

// createLive creates a function whose manifest says its log is live, and
// publishes it under the alias prod without naming logs, so that the version
// takes the manifest's.
func (in *installation) createLive(name, source string) {
	in.t.Helper()
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	manifest := `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":15000,"memoryMb":64,"maxConcurrency":4},"logs":"live",
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del"]},"codeq":{"publishTopics":["e2e.*"]},"http":{"allowHosts":[],"timeoutMs":1000}}}`
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"function.js": encode(source), "manifest.json": encode(manifest)},
	}, &draft)
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": "prod",
		"config": map[string]any{"authz": map[string]any{
			"invoke_http_roles": []string{"cs:function:invoke:http", "cs:function:invoke:api"},
		}},
	}, nil)
}

// invokeLater queues a run of the function with the event {"n": n} and
// returns its activation.
func (in *installation) invokeLater(name string, n int) string {
	in.t.Helper()
	var queued struct {
		ID string `json:"activation_id"`
	}
	in.api(http.StatusAccepted, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{
		"mode": "async", "ref": map[string]any{"alias": "prod"}, "event": map[string]any{"n": n},
	}, &queued)
	if queued.ID == "" {
		in.t.Fatal("the queued run has no activation")
	}
	return queued.ID
}

// statusOf reads the status of an activation, "" while it is not on record.
func (in *installation) statusOf(id string) string {
	in.t.Helper()
	status, _, body := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+id, nil, nil)
	if status == http.StatusNotFound {
		return ""
	}
	var rec struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &rec); status != http.StatusOK || err != nil {
		in.t.Fatalf("activation %s: %d %s", id, status, body)
	}
	return rec.Status
}

// logPage reads the page of the log of an activation from cursor on as
// NDJSON, held for up to wait while it has no line.
func (in *installation) logPage(id string, cursor int64, wait string) (entries []api.LogEntry, trailer api.LogTrailer) {
	in.t.Helper()
	url := fmt.Sprintf("%s/v1/tenants/%s/activations/%s/logs?format=ndjson&wait=%s&cursor=%d", in.control, in.tenant, id, wait, cursor)
	status, _, body := in.request(http.MethodGet, url, nil, nil)
	if status != http.StatusOK {
		in.t.Fatalf("the log of %s: %d %s", id, status, body)
	}
	scanner := bufio.NewScanner(bytes.NewReader(body))
	for scanner.Scan() {
		var item struct {
			Offset *int64 `json:"offset"`
			Line   string `json:"line"`
			EOF    *bool  `json:"eof"`
			Next   string `json:"next_cursor"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &item); err != nil {
			in.t.Fatalf("the log of %s: %v in %s", id, err, body)
		}
		if item.EOF != nil {
			return entries, api.LogTrailer{EOF: *item.EOF, NextCursor: item.Next}
		}
		entries = append(entries, api.LogEntry{Offset: *item.Offset, Line: item.Line})
	}
	in.t.Fatalf("the log of %s has no trailer: %s", id, body)
	return nil, api.LogTrailer{}
}

// A function whose log is live, on the real Tikti, CefasDB and codeQ: a
// reader that follows its log reads the first line while the activation
// still runs, and then every line once, in order, to the end of the log,
// which is the log stored with the activation. The Go SDK follows it the
// same way.
func TestALiveLogIsReadWhileItsFunctionRuns(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("live_%d", time.Now().UnixNano())
	in.createLive(name, liveLogger)
	var version struct {
		Config struct {
			Logs string `json:"logs"`
		} `json:"config"`
	}
	in.api(http.StatusOK, http.MethodGet, in.functionPath(name)+"/versions/1", nil, &version)
	if version.Config.Logs != "live" {
		t.Fatalf("the version has the logs %q, not the manifest's", version.Config.Logs)
	}

	// Followed over HTTP with held reads.
	id := in.invokeLater(name, 1)
	var lines []api.LogEntry
	var cursor int64
	deadline := time.Now().Add(30 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatalf("the log of %s did not end within 30 s: %+v", id, lines)
		}
		entries, trailer := in.logPage(id, cursor, "10s")
		if len(lines) == 0 && len(entries) > 0 {
			if status := in.statusOf(id); status != api.ActivationRunning {
				t.Fatalf("the first line was read when the activation was %q, not running", status)
			}
		}
		lines = append(lines, entries...)
		if trailer.EOF {
			break
		}
		if next, err := strconv.ParseInt(trailer.NextCursor, 10, 64); err == nil {
			cursor = next
		}
	}
	want := []api.LogEntry{{Offset: 0, Line: "[info] first 1"}, {Offset: 1, Line: "[info] second 1"}}
	if !slices.Equal(lines, want) {
		t.Fatalf("the log read live is %+v, want %+v", lines, want)
	}
	var stored struct {
		Chunks []string `json:"chunks"`
	}
	in.api(http.StatusOK, http.MethodGet, "/activations/"+id+"/logs", nil, &stored)
	if !slices.Equal(stored.Chunks, []string{"[info] first 1", "[info] second 1"}) {
		t.Fatalf("the stored log is %q", stored.Chunks)
	}

	// Followed by the Go SDK.
	sdk, err := client.New(client.Options{BaseURL: in.control, Tenant: in.tenant, TokenSource: client.StaticToken(in.token)})
	if err != nil {
		t.Fatal(err)
	}
	id = in.invokeLater(name, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var followed []string
	for entry, err := range sdk.Logs.Follow(ctx, id, client.ListOptions{}) {
		if err != nil {
			t.Fatalf("follow %s: %v after %q", id, err, followed)
		}
		if len(followed) == 0 {
			if status := in.statusOf(id); status != api.ActivationRunning {
				t.Fatalf("the SDK yielded the first line when the activation was %q, not running", status)
			}
		}
		followed = append(followed, strconv.FormatInt(entry.Offset, 10)+" "+entry.Line)
	}
	if !slices.Equal(followed, []string{"0 [info] first 2", "1 [info] second 2"}) {
		t.Fatalf("the SDK followed %q", followed)
	}

	// The invoker wrote the parts and failed none.
	_, _, metrics := in.request(http.MethodGet, in.invoker+"/metrics", nil, nil)
	if n := metricValue(t, metrics, "cs_invoker_live_log_writes_total"); n < 2 {
		t.Fatalf("the invoker wrote %v parts of live logs, want at least 2", n)
	}
	if n := metricValue(t, metrics, "cs_invoker_live_log_write_failures_total"); n != 0 {
		t.Fatalf("%v writes of live logs failed", n)
	}
}

// quietLiveLogger says in the function data which activation it is, waits
// until its gate is open, and only then logs. With open in the event it opens
// the gate, and with ask it answers with the activation.
const quietLiveLogger = `export default function(event, ctx) {
  const key = "e2e:quiet:" + event.gate;
  if (event.ask) return { statusCode: 200, body: String(cs.kv.get(key) || "") };
  if (event.open) { cs.kv.set(key + ":open", "1", { ttlSeconds: 600 }); return { statusCode: 200, body: "opened" }; }
  cs.kv.set(key, "id:" + ctx.activation_id, { ttlSeconds: 600 });
  while (cs.kv.get(key + ":open") === null) { const next = Date.now() + 100; while (Date.now() < next) {} }
  cs.log.info("after the gate");
  return { statusCode: 200, body: "done" };
}`

// A call whose caller waits has its log followed before its function logged
// anything: the activation reads as running, and the follow goes on to the
// end of the log.
func TestTheLiveLogOfACallIsFollowedBeforeItsFirstLine(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("quiet_%d", time.Now().UnixNano())
	in.createLive(name, quietLiveLogger)
	sdk, err := client.New(client.Options{BaseURL: in.control, Tenant: in.tenant, TokenSource: client.StaticToken(in.token)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	call := func(event map[string]any) (string, error) {
		event["gate"] = name
		out, err := sdk.Invocations.Sync(ctx, name, api.InvokeRef{Alias: "prod"}, event)
		if err != nil || out.Result == nil {
			return "", fmt.Errorf("%+v, %w", out, err)
		}
		return out.Result.Body, nil
	}
	ended := make(chan error, 1)
	go func() {
		body, err := call(map[string]any{})
		if err == nil && body != "done" {
			err = fmt.Errorf("answered %q", body)
		}
		ended <- err
	}()
	id := ""
	for id == "" {
		body, err := call(map[string]any{"ask": true})
		if err != nil {
			t.Fatalf("ask for the activation: %v", err)
		}
		id, _ = strings.CutPrefix(body, "id:")
		if id == "" {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if status := in.statusOf(id); status != api.ActivationRunning {
		t.Fatalf("the activation that runs is %q", status)
	}
	if entries, trailer := in.logPage(id, 0, "1s"); len(entries) != 0 || trailer.EOF {
		t.Fatalf("its log before a line: %+v, %+v", entries, trailer)
	}
	opened := make(chan error, 1)
	go func() {
		// The follow is under way, and has read an empty log.
		time.Sleep(time.Second)
		_, err := call(map[string]any{"open": true})
		opened <- err
	}()
	var followed []string
	for entry, err := range sdk.Logs.Follow(ctx, id, client.ListOptions{}) {
		if err != nil {
			t.Fatalf("follow %s: %v after %q", id, err, followed)
		}
		followed = append(followed, entry.Line)
	}
	if err := errors.Join(<-opened, <-ended); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(followed, []string{"[info] after the gate"}) {
		t.Fatalf("followed %q", followed)
	}
}
