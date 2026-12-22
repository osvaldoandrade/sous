package gateway

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
)

// A function may run for longer than the server's write timeout. Its answer
// is not cut: the time the function may take, until its deadline, does not
// count against the write timeout, with or without an Idempotency-Key.
func TestASlowFunctionIsAnsweredPastTheWriteTimeout(t *testing.T) {
	g := startGateways(t, nil) // the functions have a timeout of 2 s
	g.running = func(domain.InvocationRequest) { time.Sleep(600 * time.Millisecond) }
	s := g.servers[0]
	// The measurements wrap the response writer, as in production.
	s.metrics = observability.NewMetrics()
	srv := httptest.NewUnstartedServer(s.router(bearer{}))
	srv.Config.WriteTimeout = 200 * time.Millisecond
	srv.Start()
	t.Cleanup(srv.Close)

	for n, key := range []string{"", "order-0001"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/v1/web/acme/shop/pay/prod", strings.NewReader("a"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+payer)
		if key != "" {
			req.Header.Set(idempotencyHeader, key)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("key %q: the answer of a 600 ms function behind a 200 ms write timeout was cut: %v", key, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if want := "run " + string(rune('1'+n)); err != nil || resp.StatusCode != http.StatusOK || string(body) != want {
			t.Fatalf("key %q: %d %q (%v), want 200 %q", key, resp.StatusCode, body, err, want)
		}
	}
}

// The gateway listens with the timeouts of its configuration.
func TestTheGatewayListenerTakesTheConfiguredTimeouts(t *testing.T) {
	var s server
	s.cfg.CSHTTPGateway.HTTP = config.HTTPServer{Addr: ":8081", WriteTimeoutMS: 1500}
	srv := s.httpServer(http.NotFoundHandler())
	if srv.Addr != ":8081" || srv.WriteTimeout != 1500*time.Millisecond || srv.ReadTimeout != 15*time.Second || srv.IdleTimeout != time.Minute {
		t.Fatalf("the listener has address %q and timeouts read %v, write %v, idle %v", srv.Addr, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}
}
