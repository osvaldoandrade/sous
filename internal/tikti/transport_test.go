package tikti

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A client of a service of the platform keeps the connections of as many
// requests at once as it allows idle per host, and sends the next requests
// over them: the gateway reaches an invoker that runs apart, and the invoker
// reaches codeQ, without a new connection for every call.
func TestAClientReusesItsConnectionsToAService(t *testing.T) {
	const parallel, rounds = 150, 3
	var opened atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(50 * time.Millisecond) // the requests of a round overlap
		_, _ = io.WriteString(w, "ok")
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	client := NewHTTPClient(256)
	for range rounds {
		var wg sync.WaitGroup
		for range parallel {
			wg.Go(func() {
				resp, err := client.Post(srv.URL, "application/json", nil)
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
		time.Sleep(50 * time.Millisecond)
	}
	if got := opened.Load(); got > parallel {
		t.Fatalf("%d rounds of %d requests at once opened %d connections, want at most %d", rounds, parallel, got, parallel)
	}
}

// BenchmarkRoundsOfRequests measures a round of requests sent at once to a
// service, as the gateway sends invocations to an invoker that runs apart,
// after the first round opened the connections.
func BenchmarkRoundsOfRequests(b *testing.B) {
	const parallel = 150
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()
	client := NewHTTPClient(256)
	round := func() {
		var wg sync.WaitGroup
		for range parallel {
			wg.Go(func() {
				resp, err := client.Post(srv.URL, "application/json", nil)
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
