package control

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The listener of the role serves /metrics unless they have one of their own.
func TestTheMetricsLeaveTheRoleForTheirOwnListener(t *testing.T) {
	for addr, want := range map[string]int{"": http.StatusOK, ":9090": http.StatusNotFound} {
		s := newControlServer(&testutil.FakePersistence{}, &testutil.FakeMessaging{})
		s.metrics = observability.NewMetrics()
		s.cfg.Server.Metrics.Addr = addr
		rec := httptest.NewRecorder()
		s.router(nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rec.Code != want {
			t.Errorf("with server.metrics.addr %q, /metrics = %d, want %d", addr, rec.Code, want)
		}
	}
}
