package roles

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/observability"
)

// freeAddr returns a loopback address with a port nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// A request in flight when the process is told to stop finishes when the
// grace allows it, and is cut when it does not.
func TestServeLetsRequestsInFlightFinishWithinTheGrace(t *testing.T) {
	const work = 400 * time.Millisecond
	for name, tc := range map[string]struct {
		grace    time.Duration
		finishes bool
	}{
		"grace longer than the request":  {grace: 5 * time.Second, finishes: true},
		"grace shorter than the request": {grace: 50 * time.Millisecond, finishes: false},
	} {
		t.Run(name, func(t *testing.T) {
			addr := freeAddr(t)
			started := make(chan struct{})
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(started)
				time.Sleep(work)
				_, _ = io.WriteString(w, "done")
			})
			ctx, stop := context.WithCancel(context.Background())
			served := make(chan error, 1)
			go func() { served <- Serve(ctx, &http.Server{Addr: addr, Handler: handler}, tc.grace) }()

			answered := make(chan error, 1)
			go func() {
				var resp *http.Response
				var err error
				for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
					if resp, err = http.Get("http://" + addr + "/"); err == nil {
						break
					}
				}
				if err != nil {
					answered <- err
					return
				}
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				if err == nil && string(body) != "done" {
					err = errors.New("answer " + string(body))
				}
				answered <- err
			}()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("the request never reached the server")
			}
			stop()
			err := <-answered
			if tc.finishes && err != nil {
				t.Fatalf("the request was cut within a grace of %v: %v", tc.grace, err)
			}
			if !tc.finishes && err == nil {
				t.Fatalf("the request outlived a grace of %v", tc.grace)
			}
			if err := <-served; err != nil {
				t.Fatalf("Serve: %v", err)
			}
		})
	}
}

// The listener of server.metrics.addr serves the metrics and nothing else,
// until its context ends.
func TestServeMetricsServesOnlyTheMetrics(t *testing.T) {
	addr := freeAddr(t)
	var deps Deps
	deps.Config.Server.Metrics.Addr = addr
	deps.Metrics = observability.NewMetrics()
	deps.Metrics.Refused("tenant")
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	served := make(chan error, 1)
	go func() { served <- ServeMetrics(ctx, deps) }()

	get := func(path string) (int, string) {
		t.Helper()
		var err error
		for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			var resp *http.Response
			if resp, err = http.Get("http://" + addr + path); err != nil {
				continue
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			return resp.StatusCode, string(body)
		}
		t.Fatalf("GET %s: %v", path, err)
		return 0, ""
	}
	if status, body := get("/metrics"); status != http.StatusOK || !strings.Contains(body, "cs_invoker_refused_total") {
		t.Fatalf("/metrics = %d %q", status, body)
	}
	if status, _ := get("/healthz"); status != http.StatusNotFound {
		t.Fatalf("/healthz = %d, want 404", status)
	}
	stop()
	if err := <-served; err != nil {
		t.Fatalf("ServeMetrics ended with %v, want nil when its context ends", err)
	}
}
