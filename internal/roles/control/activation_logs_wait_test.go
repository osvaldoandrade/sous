package control

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// liveLogStore is a store whose log of a running activation has a line from
// its third read on, and is never whole.
func liveLogStore(reads *atomic.Int64) *testutil.FakePersistence {
	return &testutil.FakePersistence{
		ListLogsFn: func(_ context.Context, _, _ string, cursor, _ int64) (persistence.LogPage, error) {
			if reads.Add(1) < 3 || cursor > 0 {
				return persistence.LogPage{Lines: []string{}, Next: cursor}, nil
			}
			return persistence.LogPage{Lines: []string{"[info] live"}, Next: 1}, nil
		},
	}
}

// A request for the logs with a wait is held until a line is there, in each
// stream, and its trailer does not end the log of an activation that runs;
// one without a wait is answered at once with what there is.
func TestALogReadWithAWaitIsHeldUntilALineIsThere(t *testing.T) {
	for format, want := range map[string]string{
		"ndjson": "{\"offset\":0,\"line\":\"[info] live\"}\n{\"eof\":false,\"next_cursor\":\"1\",\"truncated\":false}\n",
		"sse":    "event: log\ndata: {\"offset\":0,\"line\":\"[info] live\"}\n\nevent: trailer\ndata: {\"eof\":false,\"next_cursor\":\"1\",\"truncated\":false}\n\n",
	} {
		t.Run(format, func(t *testing.T) {
			var reads atomic.Int64
			s := newControlServer(liveLogStore(&reads), &testutil.FakeMessaging{})
			w := httptest.NewRecorder()
			req := controlRequest(http.MethodGet, "/activation/logs?format="+format+"&wait=10s", "", map[string]string{
				"tenant": "t_abc123", "activation_id": "act-x",
			}, principalWith("t_abc123", "cs:activation:read"))
			s.getActivationLogs(w, req)
			if w.Code != http.StatusOK || w.Body.String() != want {
				t.Fatalf("status %d, body %q", w.Code, w.Body.String())
			}
			if reads.Load() != 3 {
				t.Fatalf("the log was read %d times", reads.Load())
			}
		})
	}
	var reads atomic.Int64
	s := newControlServer(liveLogStore(&reads), &testutil.FakeMessaging{})
	w := httptest.NewRecorder()
	s.getActivationLogs(w, controlRequest(http.MethodGet, "/activation/logs?format=ndjson", "", map[string]string{
		"tenant": "t_abc123", "activation_id": "act-x",
	}, principalWith("t_abc123", "cs:activation:read")))
	if w.Code != http.StatusOK || reads.Load() != 1 || !strings.HasPrefix(w.Body.String(), `{"eof":false`) {
		t.Fatalf("a read without a wait: status %d after %d reads, body %q", w.Code, reads.Load(), w.Body.String())
	}
}

// A wait that is no duration is refused, as it is for an activation.
func TestALogReadWithABadWaitIsRefused(t *testing.T) {
	var reads atomic.Int64
	s := newControlServer(liveLogStore(&reads), &testutil.FakeMessaging{})
	w := httptest.NewRecorder()
	s.getActivationLogs(w, controlRequest(http.MethodGet, "/activation/logs?wait=soon", "", map[string]string{
		"tenant": "t_abc123", "activation_id": "act-x",
	}, principalWith("t_abc123", "cs:activation:read")))
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "CS_VALIDATION_FAILED") || reads.Load() != 0 {
		t.Fatalf("status %d after %d reads, body %s", w.Code, reads.Load(), w.Body.String())
	}
}

// The wait ends at its end with an empty page of a log that goes on.
func TestALogReadWithAWaitEndsWithTheWait(t *testing.T) {
	store := &testutil.FakePersistence{ListLogsFn: func(_ context.Context, _, _ string, cursor, _ int64) (persistence.LogPage, error) {
		return persistence.LogPage{Lines: []string{}, Next: cursor}, nil
	}}
	s := newControlServer(store, &testutil.FakeMessaging{})
	w := httptest.NewRecorder()
	began := time.Now()
	s.getActivationLogs(w, controlRequest(http.MethodGet, "/activation/logs?format=ndjson&wait=1s&cursor=4", "", map[string]string{
		"tenant": "t_abc123", "activation_id": "act-x",
	}, principalWith("t_abc123", "cs:activation:read")))
	if took := time.Since(began); took < time.Second || w.Body.String() != "{\"eof\":false,\"next_cursor\":\"4\",\"truncated\":false}\n" {
		t.Fatalf("after %v: %q", took, w.Body.String())
	}
}
