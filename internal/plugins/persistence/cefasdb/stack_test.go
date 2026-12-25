//go:build stack

package cefasdb

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb/cefaspb"
)

// These tests run against the CefasDB of `make stack-up`, which accepts only
// tokens of the stack's Tikti, and against processes of the same binary that
// they can kill.

func stackEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is not set; run the test with `make test-stack`", name)
	}
	return value
}

func stackConfig(t *testing.T) config.Config {
	t.Helper()
	var cfg config.Config
	settings := &cfg.Plugins.Persistence.CefasDB
	settings.Addr = stackEnv(t, "SOUS_STACK_CEFASDB_ADDR")
	settings.TokenURL = stackEnv(t, "SOUS_STACK_TIKTI_URL") + "/v1/oauth2/token"
	settings.Credential = stackEnv(t, "SOUS_STACK_CEFASDB_CREDENTIAL")
	settings.TablePrefix = "sous"
	settings.TimeoutMS = 3000
	return cfg
}

func TestStackStore(t *testing.T) {
	cfg := stackConfig(t)
	runSuite(t, func(t *testing.T) *Store { return openStore(t, cfg) })
}

func TestStackLargestOutput(t *testing.T) { testLargestOutput(t, stackConfig(t)) }

// Only the installation's own key opens the database, and only its tables.
func TestStackAccess(t *testing.T) {
	ctx := context.Background()
	cfg := stackConfig(t)
	s := openStore(t, cfg)
	check(t, s.Ping(ctx))

	if _, err := s.db.rpc.GetItem(ctx, &cefaspb.GetItemRequest{Table: "sous_kv", Key: keyItem(kvKey("acme", "k"))}); status.Code(err) != codes.Unauthenticated {
		t.Errorf("without a token: err = %v", err)
	}
	// The key of a tenant's queues is a valid Tikti key for another service.
	foreign := cfg
	foreign.Plugins.Persistence.CefasDB.Credential = stackEnv(t, "SOUS_STACK_TENANT_CREDENTIAL")
	if err := openStore(t, foreign).Ping(ctx); codeOf(err) != cserrors.CSStorageUnavailable || !strings.Contains(err.Error(), "refused the credential") {
		t.Errorf("with the credential of a tenant: err = %v", err)
	}
	unknown := cfg
	unknown.Plugins.Persistence.CefasDB.Credential = "tk_ak_unknown"
	if err := openStore(t, unknown).Ping(ctx); codeOf(err) != cserrors.CSStorageUnavailable || !strings.Contains(err.Error(), "Tikti refused") {
		t.Errorf("with an unknown credential: err = %v", err)
	}
	// Creating tables is not limited by name in CefasDB, using them is.
	other := cfg
	other.Plugins.Persistence.CefasDB.TablePrefix = "other"
	if err := openStore(t, other).Ping(ctx); codeOf(err) != cserrors.CSStorageUnavailable {
		t.Errorf("tables of another installation: err = %v", err)
	}
}

// Increments of one counter at once, from several stores as several
// processes of the installation would hold, all count: CefasDB keeps the
// conditional put kv.incr is made of under contention.
func TestStackConcurrentIncrements(t *testing.T) {
	cfg := stackConfig(t)
	stores := make([]*Store, 4)
	for i := range stores {
		stores[i] = openStore(t, cfg)
	}
	incrementsAtOnce(t, stores, 16, 50)
}

// CefasDB removes expired rows and leaves the others.
func TestStackExpiredRowsAreRemoved(t *testing.T) {
	ctx, tenant := context.Background(), newTenant()
	s := openStore(t, stackConfig(t))
	check(t, s.KVSet(ctx, tenant, "short", "v", time.Second))
	check(t, s.KVSet(ctx, tenant, "renewed", "v", time.Second))
	check(t, s.KVSet(ctx, tenant, "renewed", "v", time.Hour))
	check(t, s.KVSet(ctx, tenant, "forever", "v", 0))
	check(t, s.SaveActivationLogs(ctx, finished(tenant, "a1"), []string{"line"}, time.Second))
	check(t, s.RecordActivation(ctx, finished(tenant, "a2"), []string{"line"}, time.Second))
	expiring := []rowKey{
		kvKey(tenant, "short"), activationPartition(tenant, "a1").row(logRow),
		activationPartition(tenant, "a2").row(recordRow), activationPartition(tenant, "a2").row(logRow),
	}
	deadline := time.Now().Add(30 * time.Second)
	for _, key := range expiring {
		for {
			_, found, err := s.db.getRaw(ctx, key, strong)
			check(t, err)
			if !found {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("CefasDB still holds the expired row %s", key.sort)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	for _, key := range []string{"renewed", "forever"} {
		if v := must(s.KVGet(ctx, tenant, key)); v != "v" {
			t.Errorf("%s = %q after the sweep", key, v)
		}
	}
}

// process is a CefasDB of the test's own. It does not check tokens, which the
// tests above cover; the store sends them all the same.
type process struct {
	t    *testing.T
	dir  string
	addr string
	http string
	cmd  *exec.Cmd
}

func startProcess(t *testing.T) *process {
	t.Helper()
	p := &process{t: t, dir: t.TempDir(), addr: freeAddr(t), http: freeAddr(t)}
	p.start()
	t.Cleanup(p.kill)
	return p
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	defer l.Close()
	return l.Addr().String()
}

func (p *process) start() {
	p.t.Helper()
	log, err := os.OpenFile(filepath.Join(p.dir, "log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	check(p.t, err)
	defer log.Close()
	p.cmd = exec.Command(stackEnv(p.t, "SOUS_STACK_CEFASDB_BIN"), "-data", filepath.Join(p.dir, "data"), "-fsync", "-grpc", p.addr, "-http", p.http)
	p.cmd.Stdout, p.cmd.Stderr = log, log
	check(p.t, p.cmd.Start())
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		conn, err := net.DialTimeout("tcp", p.addr, time.Second)
		if err == nil {
			_ = conn.Close()
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("CefasDB did not start: %s", p.tail())
		}
	}
}

func (p *process) kill() {
	_ = p.cmd.Process.Signal(syscall.SIGKILL)
	_ = p.cmd.Wait()
}

func (p *process) tail() string {
	f, err := os.Open(filepath.Join(p.dir, "log"))
	if err != nil {
		return err.Error()
	}
	defer f.Close()
	last := ""
	for scan := bufio.NewScanner(f); scan.Scan(); {
		last = scan.Text()
	}
	return last
}

func (p *process) config() config.Config {
	cfg := stackConfig(p.t)
	cfg.Plugins.Persistence.CefasDB.Addr = p.addr
	return cfg
}

// Everything Sous was told is stored survives the database being killed while it
// writes, and the services carry on by themselves once it is back.
func TestStackDatabaseKilledWhileWriting(t *testing.T) {
	ctx, tenant := context.Background(), newTenant()
	db := startProcess(t)
	s := openStore(t, db.config())
	check(t, s.Ping(ctx))
	check(t, s.CreateFunction(ctx, pay(tenant)))
	check(t, s.PublishVersion(ctx, publication(tenant, "d0", 1, make([]byte, 2*chunkBytes), "prod")))

	const writers, kills = 16, 5
	var (
		mu           sync.Mutex
		acknowledged = map[string]string{}
		started      = map[string]bool{}
		wg           sync.WaitGroup
	)
	stop := make(chan struct{})
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("%d-%d", w, i)
				if err := s.KVSet(ctx, tenant, key, "value of "+key, 0); err == nil {
					mu.Lock()
					acknowledged[key] = "value of " + key
					mu.Unlock()
				}
				// The answer to a condition must not depend on the crash:
				// each activation starts and completes exactly once.
				if ok, err := s.StartActivation(ctx, running(tenant, key), time.Hour); err == nil && ok {
					rec := running(tenant, key)
					rec.Status = "success"
					ok, err := s.CompleteActivation(ctx, rec, time.Hour)
					if err == nil && !ok {
						t.Errorf("activation %s could not complete", key)
					}
					if err == nil {
						mu.Lock()
						started[key] = true
						mu.Unlock()
					}
				} else if err == nil {
					t.Errorf("activation %s did not start", key)
				}
			}
		}()
	}
	for k := 0; k < kills; k++ {
		time.Sleep(400 * time.Millisecond)
		db.kill()
		time.Sleep(50 * time.Millisecond)
		db.start()
	}
	time.Sleep(300 * time.Millisecond)
	// The writers go on until both counts are past what the check below
	// asks, however fast the machine is: one that other suites keep busy
	// fits fewer writes in the time of the kills.
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		mu.Lock()
		enough := len(acknowledged) >= 100 && len(started) >= 100
		mu.Unlock()
		if enough {
			break
		}
	}
	close(stop)
	wg.Wait()
	db.kill()
	db.start()

	if len(acknowledged) < 100 || len(started) < 100 {
		t.Fatalf("only %d writes and %d activations were acknowledged", len(acknowledged), len(started))
	}
	for key, want := range acknowledged {
		if got := must(s.KVGet(ctx, tenant, key)); got != want {
			t.Errorf("the acknowledged write %s reads %q", key, got)
		}
	}
	for key := range started {
		if terminal, rec, err := s.IsActivationTerminal(ctx, tenant, key); err != nil || !terminal || rec.Status != "success" {
			t.Errorf("the completed activation %s is %q, err = %v", key, rec.Status, err)
		}
	}
	if v := must(s.ResolveVersion(ctx, tenant, "default", "pay", "prod", 0)); v != 1 {
		t.Errorf("prod = %d", v)
	}
	version := must(s.GetVersion(ctx, tenant, "default", "pay", 1))
	if n := len(must(s.GetBundle(ctx, tenant, "default", "pay", version.SHA256))); n != 2*chunkBytes {
		t.Errorf("the bundle has %d bytes", n)
	}
	t.Logf("%d writes and %d activations acknowledged across %d kills, none lost", len(acknowledged), len(started), kills+1)
}

// A publish cut off by a crash of the database finishes when repeated, under a
// number that no other publish got.
func TestStackPublishAcrossCrash(t *testing.T) {
	ctx, tenant := context.Background(), newTenant()
	db := startProcess(t)
	cfg := db.config()
	s := openStore(t, cfg)
	check(t, s.Ping(ctx))
	check(t, s.CreateFunction(ctx, pay(tenant)))
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		versions = map[int64]string{}
	)
	const publishes = 12
	for i := 0; i < publishes; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			draft := fmt.Sprint("draft-", i)
			bundle := []byte(strings.Repeat(draft, chunkBytes/8))
			for try := 0; try < 50; try++ {
				n, err := s.ReserveVersion(ctx, tenant, "default", "pay", draft)
				if err == nil {
					err = s.PublishVersion(ctx, publication(tenant, draft, n, bundle, "prod"))
				}
				if err != nil {
					continue
				}
				mu.Lock()
				defer mu.Unlock()
				if other, taken := versions[n]; taken {
					t.Errorf("%s and %s are both version %d", draft, other, n)
				}
				versions[n] = draft
				return
			}
			t.Errorf("%s was never published", draft)
		}()
	}
	for k := 0; k < 3; k++ {
		time.Sleep(150 * time.Millisecond)
		db.kill()
		db.start()
	}
	wg.Wait()
	var newest int64
	for n, draft := range versions {
		newest = max(newest, n)
		version := must(s.GetVersion(ctx, tenant, "default", "pay", n))
		if got := must(s.GetBundle(ctx, tenant, "default", "pay", version.SHA256)); !strings.HasPrefix(string(got), draft) {
			t.Errorf("version %d does not hold the code of %s", n, draft)
		}
	}
	if latest := must(s.GetLatestVersion(ctx, tenant, "default", "pay")); latest.Version != newest {
		t.Errorf("latest = %d, want %d", latest.Version, newest)
	}
	if _, ok := versions[must(s.ResolveVersion(ctx, tenant, "default", "pay", "prod", 0))]; !ok {
		t.Error("prod points to a version that nobody published")
	}
}

func TestStackWriteLatency(t *testing.T) {
	ctx, tenant := context.Background(), newTenant()
	s := openStore(t, stackConfig(t))
	check(t, s.Ping(ctx))
	for name, call := range map[string]func(i int) error{
		"read a version": func(int) error { _, err := s.GetVersion(ctx, tenant, "default", "pay", 1); return ignoreMissing(err) },
		"start":          func(i int) error { return wantTrue(s.StartActivation(ctx, running(tenant, fmt.Sprint(i)), time.Hour)) },
		"log of 100 lines": func(i int) error {
			return s.SaveActivationLogs(ctx, finished(tenant, fmt.Sprint(i)), make([]string, 100), time.Hour)
		},
		"record with 100 lines": func(i int) error {
			return s.RecordActivation(ctx, finished(tenant, fmt.Sprint("waited-", i)), make([]string, 100), time.Hour)
		},
		"begin and end a run": func(i int) error {
			name := fmt.Sprint("s", i)
			if err := wantTrue(s.BeginScheduleRun(ctx, tenant, "default", name, "tick", time.Minute)); err != nil {
				return err
			}
			return s.EndScheduleRun(ctx, tenant, "default", name, "tick")
		},
	} {
		samples := make([]time.Duration, 200)
		for i := range samples {
			start := time.Now()
			check(t, call(i))
			samples[i] = time.Since(start)
		}
		t.Logf("%-22s %s", name, summarize(samples))
	}
}

func ignoreMissing(err error) error {
	if errors.Is(err, persistence.ErrNotFound) {
		return nil
	}
	return err
}

func summarize(samples []time.Duration) string {
	slices.Sort(samples)
	at := func(q float64) time.Duration {
		return samples[int(q*float64(len(samples)-1))].Round(10 * time.Microsecond)
	}
	return fmt.Sprintf("n=%d p50=%v p95=%v max=%v", len(samples), at(0.5), at(0.95), at(1))
}
