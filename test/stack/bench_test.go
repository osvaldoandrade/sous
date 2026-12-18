//go:build stack

package stack

import (
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
)

// latencies is a set of measurements, in the order they were taken.
type latencies []time.Duration

func (l latencies) at(p float64) time.Duration {
	sorted := append(latencies(nil), l...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return sorted[min(len(sorted)-1, int(float64(len(sorted))*p))]
}

func (l latencies) String() string {
	ms := func(d time.Duration) string { return strconv.FormatFloat(float64(d.Microseconds())/1000, 'f', 2, 64) }
	return fmt.Sprintf("n=%d p50=%s ms p95=%s ms p99=%s ms", len(l), ms(l.at(0.50)), ms(l.at(0.95)), ms(l.at(0.99)))
}

// measure calls the function through the gateway from `callers` clients at
// once, after a warm-up, and returns how long each call took.
func (in *installation) measure(name string, calls, callers int) latencies {
	in.t.Helper()
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: callers}}
	url := in.gateway + "/v1/web/" + in.tenant + "/default/" + name + "/prod"
	call := func() (time.Duration, error) {
		req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer "+in.token)
		req.Header.Set("Content-Type", "application/json")
		started := time.Now()
		resp, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		buf := make([]byte, 64)
		n, _ := resp.Body.Read(buf)
		if resp.StatusCode != http.StatusOK {
			return 0, fmt.Errorf("%d %s", resp.StatusCode, buf[:n])
		}
		return time.Since(started), nil
	}
	for range 30 {
		if _, err := call(); err != nil {
			in.t.Fatalf("warm-up: %v", err)
		}
	}
	var (
		mu  sync.Mutex
		out latencies
		wg  sync.WaitGroup
	)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range calls / callers {
				took, err := call()
				if err != nil {
					in.t.Error(err)
					return
				}
				mu.Lock()
				out = append(out, took)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return out
}

// The benchmark of the synchronous path: a web call that runs a small
// function, measured from the client, on the real Tikti, CefasDB and codeQ.
// It reports the latency with every function in a process of its own, which
// is how an installation runs unless told otherwise, with functions inside
// the invoker, and with the invoker apart from the gateway; one caller at a
// time and eight at once; and next to them what one durable write costs,
// because every call waits for one.
//
//	make bench-sync
//
// SOUS_BENCH_MAX_P95_MS, when set, fails the run if the p95 of one caller at
// a time, in the first of those layouts, is above it.
func TestBenchSyncInvocation(t *testing.T) {
	if os.Getenv("SOUS_STACK_BENCH") == "" {
		t.Skip("a measurement, not a check; run it with `make bench-sync`")
	}
	const calls = 400
	source := `export default async function(event, ctx){ return { statusCode: 200, body: "ok" }; }`

	var gate latencies
	// The gateway's rate limit per tenant would refuse eight callers going
	// as fast as they can. What is measured here is the path, not the limit.
	unthrottled := func(in *installation, config string) string {
		if !strings.Contains(config, "tenant_rps: 200\n") {
			in.t.Fatal("the configuration has no tenant_rps: 200")
		}
		return strings.Replace(config, "tenant_rps: 200\n", "tenant_rps: 1000000\n", 1)
	}
	for _, layout := range []struct {
		name   string
		setups []setup
	}{
		{"function in a process", []setup{unthrottled}},
		{"function in the invoker", []setup{unthrottled, inPlace}},
		{"invoker apart", []setup{unthrottled, apart}},
	} {
		in := install(t, layout.setups...)
		name := fmt.Sprintf("bench_%d", time.Now().UnixNano())
		in.create(name, source)
		one := in.measure(name, calls, 1)
		eight := in.measure(name, calls, 8)
		t.Logf("bench: %-23s  1 caller:  %s", layout.name, one)
		t.Logf("bench: %-23s  8 callers: %s", layout.name, eight)
		if gate == nil {
			gate = one
		}
		in.kill()
	}

	// What the storage takes to make one activation durable.
	cfg, err := config.Load(stackEnv(t, "SOUS_STACK_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := cefasdb.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var writes latencies
	for i := range 230 {
		rec := api.ActivationRecord{ActivationID: fmt.Sprintf("bench-%d-%d", time.Now().UnixNano(), i), Tenant: stackEnv(t, "SOUS_STACK_TENANT"), Status: "success"}
		started := time.Now()
		if err := store.RecordActivation(t.Context(), rec, []string{"a line"}, time.Minute); err != nil {
			t.Fatal(err)
		}
		if i >= 30 {
			writes = append(writes, time.Since(started))
		}
	}
	t.Logf("bench: one durable write of an activation: %s", writes)

	if limit, err := strconv.ParseFloat(os.Getenv("SOUS_BENCH_MAX_P95_MS"), 64); err == nil {
		if p95 := float64(gate.at(0.95).Microseconds()) / 1000; p95 > limit {
			t.Fatalf("p95 of one caller is %.2f ms, above the limit of %.2f ms", p95, limit)
		}
	}
}
