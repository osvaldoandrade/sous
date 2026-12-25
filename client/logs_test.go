package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

func TestParseLogStream(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		want    logPage
		wantErr bool
	}{
		{
			name: "entries and the trailer",
			body: "{\"offset\":0,\"line\":\"[info] a\"}\n{\"offset\":1,\"line\":\"b\\nc\"}\n{\"eof\":true,\"next_cursor\":\"2\",\"truncated\":true}\n",
			want: logPage{entries: []api.LogEntry{{Offset: 0, Line: "[info] a"}, {Offset: 1, Line: "b\nc"}}, trailer: api.LogTrailer{EOF: true, NextCursor: "2", Truncated: true}},
		},
		{
			name: "an empty page",
			body: "{\"eof\":false,\"next_cursor\":\"0\",\"truncated\":false}\n",
			want: logPage{entries: []api.LogEntry{}, trailer: api.LogTrailer{NextCursor: "0"}},
		},
		{
			name: "a line of a later kind, and no final line break",
			body: "{\"offset\":0,\"line\":\"a\"}\n{\"kind\":\"later\"}\n\n{\"eof\":true,\"next_cursor\":\"1\",\"truncated\":false}",
			want: logPage{entries: []api.LogEntry{{Offset: 0, Line: "a"}}, trailer: api.LogTrailer{EOF: true, NextCursor: "1"}},
		},
		{name: "no trailer", body: "{\"offset\":0,\"line\":\"a\"}\n", wantErr: true},
		{name: "nothing", body: "", wantErr: true},
		{name: "a line after the trailer", body: "{\"eof\":true,\"next_cursor\":\"0\"}\n{\"offset\":0,\"line\":\"a\"}\n", wantErr: true},
		{name: "a line that is not JSON", body: "[info] a\n{\"eof\":true}\n", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseLogStream([]byte(tc.body))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("no error, %+v", got)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("%+v, %v, want %+v", got, err, tc.want)
			}
		})
	}
}

// logServer serves the log of activation act-1 and its record. pages are the
// answers of the reads of the log, the last one again after the others, and
// statuses those of the reads of the activation.
type logServer struct {
	mu         sync.Mutex
	pages      []string
	statuses   []string
	logReads   []string
	logWaits   []string
	waitsAsked []string
}

func entry(offset int, line string) string {
	return fmt.Sprintf(`{"offset":%d,"line":%q}`, offset, line)
}

func trailer(eof bool, next int) string {
	return fmt.Sprintf(`{"eof":%t,"next_cursor":"%d","truncated":false}`, eof, next)
}

func stream(lines ...string) string { return strings.Join(lines, "\n") + "\n" }

func (s *logServer) answer(w http.ResponseWriter, r request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch r.Path {
	case "/v1/tenants/acme/activations/act-1/logs":
		if r.Query.Get("format") != "ndjson" || r.Header.Get("Accept") != contentTypeNDJSON {
			writeError(w, 400, "CS_VALIDATION_FAILED", "not ndjson")
			return
		}
		page := s.pages[min(len(s.logReads), len(s.pages)-1)]
		s.logReads = append(s.logReads, r.Query.Get("cursor"))
		s.logWaits = append(s.logWaits, r.Query.Get("wait"))
		if page == "fail" {
			writeError(w, 503, "CS_STORAGE_UNAVAILABLE", "down")
			return
		}
		w.Header().Set("Content-Type", contentTypeNDJSON)
		_, _ = w.Write([]byte(page))
	case "/v1/tenants/acme/activations/act-1":
		status := s.statuses[min(len(s.waitsAsked), len(s.statuses)-1)]
		s.waitsAsked = append(s.waitsAsked, r.Query.Get("wait"))
		if status == "missing" {
			writeError(w, 404, "CS_NOT_FOUND", "activation")
			return
		}
		writeJSON(w, http.StatusOK, api.Activation{ActivationID: "act-1", Status: status})
	default:
		writeError(w, 404, "CS_NOT_FOUND", r.Path)
	}
}

func collect(t *testing.T, seq func(func(api.LogEntry, error) bool)) ([]string, error) {
	t.Helper()
	var lines []string
	var last error
	for e, err := range seq {
		if err != nil {
			last = err
			continue
		}
		lines = append(lines, fmt.Sprintf("%d:%s", e.Offset, e.Line))
	}
	return lines, last
}

func TestFollowWaitsForTheActivationAndReadsItsLogToTheEnd(t *testing.T) {
	s := &logServer{
		pages: []string{
			stream(trailer(false, 0)),
			stream(trailer(false, 0)),
			stream(entry(0, "[info] a"), entry(1, "[info] b"), trailer(false, 2)),
			stream(entry(2, "[error] c\nd"), trailer(true, 3)),
		},
		statuses: []string{api.ActivationRunning, "error"},
	}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.Follow(context.Background(), "act-1", ListOptions{}))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"0:[info] a", "1:[info] b", "2:[error] c\nd"}; !reflect.DeepEqual(lines, want) {
		t.Errorf("lines %q, want %q", lines, want)
	}
	if want := []string{"", "0", "0", "2"}; !reflect.DeepEqual(s.logReads, want) {
		t.Errorf("cursors %q, want %q", s.logReads, want)
	}
	// The reads of the log are held while the activation runs, and the
	// reads of the activation, after an empty page, are not.
	if want := []string{"60s", "60s", "", ""}; !reflect.DeepEqual(s.logWaits, want) {
		t.Errorf("waits of the log %q, want %q", s.logWaits, want)
	}
	if want := []string{"", ""}; !reflect.DeepEqual(s.waitsAsked, want) {
		t.Errorf("waits of the activation %q, want %q", s.waitsAsked, want)
	}
}

// A live log is read as it is written: each page as the server answers it,
// in order and once, while the activation runs, until the trailer ends it.
func TestFollowReadsALiveLogAsItIsWritten(t *testing.T) {
	s := &logServer{
		pages: []string{
			stream(entry(0, "[info] a"), trailer(false, 1)),
			stream(trailer(false, 1)),
			stream(entry(1, "[info] b"), trailer(false, 2)),
			stream(trailer(true, 2)),
		},
		statuses: []string{api.ActivationRunning},
	}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.Follow(context.Background(), "act-1", ListOptions{}))
	if err != nil || !reflect.DeepEqual(lines, []string{"0:[info] a", "1:[info] b"}) {
		t.Fatalf("lines %q, error %v", lines, err)
	}
	if want := []string{"", "1", "1", "2"}; !reflect.DeepEqual(s.logReads, want) {
		t.Errorf("cursors %q, want %q", s.logReads, want)
	}
	if want := []string{"60s", "60s", "60s", "60s"}; !reflect.DeepEqual(s.logWaits, want) {
		t.Errorf("waits of the log %q, want %q", s.logWaits, want)
	}
	// One read of the activation, after the empty page, which the server
	// answered at once: a pause before the next read of the log.
	if len(s.waitsAsked) != 1 || !equalDurations(h.waits(), []time.Duration{100 * time.Millisecond}) {
		t.Errorf("%d reads of the activation, pauses %v", len(s.waitsAsked), h.waits())
	}
}

// A call whose caller waits is on record once it ended. Its live log can be
// read before: a follower that read lines of it goes on while the activation
// is not found, and one that read none fails as before.
func TestFollowGoesOnWithALiveLogOfAnActivationNotYetOnRecord(t *testing.T) {
	s := &logServer{
		pages: []string{
			stream(entry(0, "a"), trailer(false, 1)),
			stream(trailer(false, 1)),
			stream(entry(1, "b"), trailer(true, 2)),
		},
		statuses: []string{"missing"},
	}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.Follow(context.Background(), "act-1", ListOptions{}))
	if err != nil || !reflect.DeepEqual(lines, []string{"0:a", "1:b"}) {
		t.Fatalf("lines %q, error %v", lines, err)
	}
	none := &logServer{pages: []string{stream(trailer(false, 0))}, statuses: []string{"missing"}}
	h = newHarness(t, none.answer)
	if _, err := collect(t, h.c.Logs.Follow(context.Background(), "act-1", ListOptions{})); ErrorCodeOf(err) != api.CodeNotFound {
		t.Fatalf("a follower of an activation that is nowhere: %v", err)
	}
}

// The log of an ended activation is stored with its end or right after it.
// One that is still not there after a few reads will not come.
func TestFollowEndsAtAnEndedActivationWithoutALog(t *testing.T) {
	s := &logServer{pages: []string{stream(trailer(false, 0))}, statuses: []string{"success"}}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.Follow(context.Background(), "act-1", ListOptions{}))
	if err != nil || len(lines) != 0 {
		t.Fatalf("lines %q, error %v", lines, err)
	}
	if len(s.logReads) != 2+followGraceReads || len(s.waitsAsked) != 1 {
		t.Errorf("%d reads of the log, %d of the activation", len(s.logReads), len(s.waitsAsked))
	}
	if got := h.waits(); !equalDurations(got, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}) {
		t.Errorf("pauses %v", got)
	}
}

// Once the activation ended, its log is read again at once, and after a page
// without a line three more times at most, 100, 200 and 400 ms apart, as in
// the TypeScript and Rust SDKs: the pauses count from the end, whatever they
// grew to while it ran, and lines that come late do not start them again.
func TestFollowReadsAnEndedLogThreeTimesMoreAtMost(t *testing.T) {
	empty, late := stream(trailer(false, 0)), stream(entry(0, "[info] late"), trailer(false, 1))
	s := &logServer{
		pages:    []string{empty, empty, empty, empty, late, stream(trailer(false, 1))},
		statuses: []string{api.ActivationRunning, api.ActivationRunning, "success"},
	}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.Follow(context.Background(), "act-1", ListOptions{}))
	if err != nil || !reflect.DeepEqual(lines, []string{"0:[info] late"}) {
		t.Fatalf("lines %q, error %v", lines, err)
	}
	// Two pauses while it ran, which the server answered at once; then the
	// read at once after the end, and three more after a page without a line.
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}
	if got := h.waits(); !equalDurations(got, want) {
		t.Errorf("pauses %v, want %v", got, want)
	}
	if len(s.logReads) != 8 || len(s.waitsAsked) != 3 {
		t.Errorf("%d reads of the log, %d of the activation; want 8 and 3", len(s.logReads), len(s.waitsAsked))
	}
}

func TestFollowStartsAtItsCursorAndEndsAtEOF(t *testing.T) {
	s := &logServer{pages: []string{stream(entry(5, "x"), trailer(true, 6))}, statuses: []string{"success"}}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.Follow(context.Background(), "act-1", ListOptions{Cursor: "5", Limit: 10}))
	if err != nil || !reflect.DeepEqual(lines, []string{"5:x"}) {
		t.Fatalf("lines %q, error %v", lines, err)
	}
	if len(s.logReads) != 1 || s.logReads[0] != "5" || len(s.waitsAsked) != 0 {
		t.Errorf("log reads %q, activation reads %d", s.logReads, len(s.waitsAsked))
	}
}

func TestFollowGoesOnAfterAPageWithoutACursor(t *testing.T) {
	s := &logServer{pages: []string{
		stream(entry(0, "a"), `{"eof":false,"next_cursor":"","truncated":false}`),
		stream(entry(1, "b"), trailer(true, 2)),
	}, statuses: []string{"success"}}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.Follow(context.Background(), "act-1", ListOptions{}))
	if err != nil || !reflect.DeepEqual(lines, []string{"0:a", "1:b"}) || !reflect.DeepEqual(s.logReads, []string{"", "1"}) {
		t.Fatalf("lines %q, cursors %q, error %v", lines, s.logReads, err)
	}
}

func TestFollowYieldsAnErrorLast(t *testing.T) {
	s := &logServer{pages: []string{stream(entry(0, "a"), trailer(false, 1)), "fail"}, statuses: []string{"success"}}
	h := newHarness(t, s.answer, func(o *Options) { o.Retry = RetryPolicy{MaxAttempts: 1} })
	lines, err := collect(t, h.c.Logs.Follow(context.Background(), "act-1", ListOptions{}))
	if !reflect.DeepEqual(lines, []string{"0:a"}) || ErrorCodeOf(err) != api.CodeStorageUnavailable {
		t.Fatalf("lines %q, error %v", lines, err)
	}
}

func TestFollowEndsWithItsContext(t *testing.T) {
	s := &logServer{pages: []string{stream(trailer(false, 0))}, statuses: []string{"success"}}
	h := newHarness(t, s.answer)
	ctx, cancel := context.WithCancel(context.Background())
	h.c.t.sleep = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}
	_, err := collect(t, h.c.Logs.Follow(ctx, "act-1", ListOptions{}))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v", err)
	}
}

func TestListReadsTheLogToItsEnd(t *testing.T) {
	s := &logServer{pages: []string{
		stream(entry(0, "a"), entry(1, "b"), trailer(false, 2)),
		stream(entry(2, "c"), trailer(true, 3)),
	}}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.List(context.Background(), "act-1", ListOptions{Limit: 2}))
	if err != nil || !reflect.DeepEqual(lines, []string{"0:a", "1:b", "2:c"}) {
		t.Fatalf("lines %q, error %v", lines, err)
	}
	if !reflect.DeepEqual(s.logReads, []string{"", "2"}) {
		t.Errorf("cursors %q", s.logReads)
	}
}

// The log of an activation that runs is empty: List does not wait for it.
func TestListOfARunningActivationIsEmpty(t *testing.T) {
	s := &logServer{pages: []string{stream(trailer(false, 0))}}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.List(context.Background(), "act-1", ListOptions{}))
	if err != nil || len(lines) != 0 || len(s.logReads) != 1 {
		t.Fatalf("lines %q, error %v, %d reads", lines, err, len(s.logReads))
	}
}

func TestListGoesOnAfterAPageWithoutACursor(t *testing.T) {
	s := &logServer{pages: []string{
		stream(entry(0, "a"), `{"eof":false,"next_cursor":"","truncated":false}`),
		stream(entry(1, "b"), trailer(true, 2)),
	}}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.List(context.Background(), "act-1", ListOptions{}))
	if err != nil || !reflect.DeepEqual(lines, []string{"0:a", "1:b"}) || !reflect.DeepEqual(s.logReads, []string{"", "1"}) {
		t.Fatalf("lines %q, cursors %q, error %v", lines, s.logReads, err)
	}
}

// A server that answers the cursor it was given would be read forever.
func TestListStopsAtALogCursorThatDoesNotMove(t *testing.T) {
	s := &logServer{pages: []string{stream(entry(3, "a"), trailer(false, 3))}}
	h := newHarness(t, s.answer)
	lines, err := collect(t, h.c.Logs.List(context.Background(), "act-1", ListOptions{Cursor: "3"}))
	if err != nil || !reflect.DeepEqual(lines, []string{"3:a"}) || len(s.logReads) != 1 {
		t.Fatalf("lines %q, %d reads, error %v", lines, len(s.logReads), err)
	}
}

// ListPage reads the JSON answer of the operation, the truncation of the log
// included.
func TestListPageReturnsTheAnswerOfTheOperation(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want api.ActivationLogs
	}{
		{
			"a page", `{"chunks":["a","b"],"cursor":"2","next_cursor":"2","truncated":false}`,
			api.ActivationLogs{Chunks: []string{"a", "b"}, Cursor: "2", NextCursor: "2"},
		},
		{
			"the last page of a cut log", `{"chunks":["{\"truncated\": true}"],"cursor":"9","next_cursor":"","truncated":true}`,
			api.ActivationLogs{Chunks: []string{`{"truncated": true}`}, Cursor: "9", Truncated: true},
		},
		{
			"the empty page of a running activation", `{"chunks":null,"cursor":"0","next_cursor":"","truncated":false}`,
			api.ActivationLogs{Chunks: []string{}, Cursor: "0"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, func(w http.ResponseWriter, r request) {
				if r.Query.Has("format") || r.Header.Get("Accept") != contentTypeJSON {
					t.Errorf("query %v, Accept %q", r.Query, r.Header.Get("Accept"))
				}
				_, _ = w.Write([]byte(tc.body))
			})
			got, err := h.c.Logs.ListPage(context.Background(), "act-1", ListOptions{})
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("%+v, %v, want %+v", got, err, tc.want)
			}
		})
	}
	h := newHarness(t, nil)
	if got, err := h.c.WithTenant("").Logs.ListPage(context.Background(), "act-1", ListOptions{}); !errors.Is(err, ErrNoTenant) || got.Chunks == nil {
		t.Fatalf("%+v, %v", got, err)
	}
}
