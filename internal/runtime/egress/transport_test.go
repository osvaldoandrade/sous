package egress

import (
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingServer serves handler and counts the connections clients open to
// it.
func countingServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var opened atomic.Int64
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, &opened
}

// A function that sends several requests to one host at a time, round after
// round, sends the later rounds over the connections of the first: the client
// keeps as many idle connections to a host as such a round needs.
func TestRequestsToOneHostReuseTheirConnections(t *testing.T) {
	const parallel, rounds = 16, 4
	srv, opened := countingServer(t, func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(20 * time.Millisecond) // the requests of a round overlap
		_, _ = io.WriteString(w, "ok")
	})
	client := NewHTTPClient(func() bool { return false })
	for range rounds {
		var wg sync.WaitGroup
		for range parallel {
			wg.Go(func() {
				resp, err := client.Get(srv.URL)
				if err != nil {
					t.Error(err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			})
		}
		wg.Wait()
		// The connections go back to the client as their answers end.
		time.Sleep(20 * time.Millisecond)
	}
	if got := opened.Load(); got > parallel {
		t.Fatalf("%d rounds of %d requests at once to one host opened %d connections, want at most %d", rounds, parallel, got, parallel)
	}
}

// BenchmarkRoundsOfRequests measures a round of requests sent at once to one
// HTTPS host, as a function that fans out to an API sends them, after the
// first round opened the connections.
func BenchmarkRoundsOfRequests(b *testing.B) {
	const parallel = 16
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	// Handshakes that a client gives up on are no news here.
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	defer srv.Close()
	client := NewHTTPClient(func() bool { return false })
	transport, _ := client.Transport.(*http.Transport)
	trusting, _ := srv.Client().Transport.(*http.Transport)
	transport.TLSClientConfig = trusting.TLSClientConfig
	round := func() {
		var wg sync.WaitGroup
		for range parallel {
			wg.Go(func() {
				resp, err := client.Get(srv.URL)
				if err != nil {
					b.Error(err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			})
		}
		wg.Wait()
	}
	round()
	b.ReportAllocs()
	for b.Loop() {
		round()
	}
}
