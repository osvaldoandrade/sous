package cefasdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// runSuite states what Sous expects of its storage. open returns a new store
// on the same database, as another process of the installation would have. The
// database may hold data of earlier runs, so every test uses tenants of its
// own.
func runSuite(t *testing.T, open func(t *testing.T) *Store) {
	ctx := context.Background()
	for name, test := range map[string]func(*testing.T, *Store, *Store){
		"functions are created once":                  testFunctions,
		"drafts of any size":                          testDrafts,
		"a draft keeps its version number":            testReserveVersion,
		"publishing":                                  testPublish,
		"a publish cannot change a version":           testPublishTwice,
		"activations complete once":                   testActivations,
		"logs":                                        testLogs,
		"results":                                     testResults,
		"children of an activation":                   testChildren,
		"bindings are listed by exact namespace":      testBindings,
		"schedules":                                   testSchedules,
		"function data is separate per tenant":        testKV,
		"colliding partition keys do not mix tenants": testPartitionCollision,
		"leases":         testLeases,
		"audit history":  testAudit,
		"idempotency":    testIdempotency,
		"tenant records": testTenantRecords,
	} {
		t.Run(name, func(t *testing.T) {
			a, b := open(t), open(t)
			if err := a.Ping(ctx); err != nil {
				t.Fatalf("ping: %v", err)
			}
			test(t, a, b)
		})
	}
}

func newTenant() string { return "t" + strings.ReplaceAll(uuid.NewString(), "-", "")[:20] }

// later returns the store as it behaves d from now. Expiry is decided by the
// clock of the reader, so no test has to wait for it.
func later(s *Store, d time.Duration) *Store {
	db := &client{
		rpc: s.db.rpc, conn: s.db.conn, key: s.db.key, prefix: s.db.prefix, timeout: s.db.timeout, creating: s.db.creating,
		now: func() time.Time { return time.Now().Add(d) },
	}
	db.tablesExist.Store(s.db.tablesExist.Load())
	return &Store{db: db, limits: s.limits, logger: s.logger}
}

// must returns the value of a call that has to succeed. A panic fails the test
// with the line it happened on.
func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantNotFound(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, persistence.ErrNotFound) {
		t.Fatalf("err = %v, want not found", err)
	}
}

func codeOf(err error) cserrors.Code {
	var cserr *cserrors.CSError
	if errors.As(err, &cserr) {
		return cserr.Code
	}
	return ""
}

// race runs fn n times at once, alternating between the stores, and returns
// how many calls reported true.
func race(t *testing.T, n int, a, b *Store, fn func(s *Store, i int) (bool, error)) int {
	t.Helper()
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		wins int
	)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		s := a
		if i%2 == 1 {
			s = b
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			won, err := fn(s, i)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				t.Errorf("call %d: %v", i, err)
			}
			if won {
				wins++
			}
		}()
	}
	close(start)
	wg.Wait()
	return wins
}

func testFunctions(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	rec := api.FunctionRecord{Tenant: tenant, Namespace: "default", Name: "pay", Runtime: "cs-js", CreatedAtMS: 1}
	_, err := a.GetFunction(ctx, tenant, "default", "pay")
	wantNotFound(t, err)
	created := race(t, 16, a, b, func(s *Store, _ int) (bool, error) {
		err := s.CreateFunction(ctx, rec)
		if errors.Is(err, persistence.ErrExists) {
			return false, nil
		}
		return err == nil, err
	})
	if created != 1 {
		t.Fatalf("%d of 16 concurrent creates succeeded, want 1", created)
	}
	check(t, a.SoftDeleteFunction(ctx, tenant, "default", "pay", 42))
	got := must(b.GetFunction(ctx, tenant, "default", "pay"))
	if got.DeletedAtMS == nil || *got.DeletedAtMS != 42 || got.Runtime != "cs-js" {
		t.Fatalf("function after delete = %+v", got)
	}
	wantNotFound(t, a.SoftDeleteFunction(ctx, tenant, "default", "other", 42))
}

func testDrafts(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	// Two files whose JSON spans several rows.
	big := strings.Repeat("0123456789abcdef", 5<<20/16)
	for _, files := range []map[string]string{{}, {"function.js": "YQ=="}, {"a.js": big, "b.js": big}} {
		draft := api.DraftRecord{DraftID: uuid.NewString(), SHA256: "x", Files: files, ExpiresAtMS: 7}
		check(t, a.PutDraft(ctx, tenant, "default", "pay", draft, time.Hour))
		got := must(b.GetDraft(ctx, tenant, "default", "pay", draft.DraftID))
		if len(got.Files) != len(files) || got.SHA256 != "x" || got.Consumed || got.ExpiresAtMS != 7 {
			t.Fatalf("draft = %d files, %+v", len(got.Files), got.ExpiresAtMS)
		}
		for name, content := range files {
			if got.Files[name] != content {
				t.Fatalf("file %s changed: %d bytes, want %d", name, len(got.Files[name]), len(content))
			}
		}
		_, err := later(a, 2*time.Hour).GetDraft(ctx, tenant, "default", "pay", draft.DraftID)
		wantNotFound(t, err)
		// The mark outlives the files it was published from.
		check(t, later(a, 30*time.Minute).MarkDraftConsumed(ctx, tenant, "default", "pay", draft.DraftID, time.Hour))
		marked := must(later(b, 80*time.Minute).GetDraft(ctx, tenant, "default", "pay", draft.DraftID))
		if !marked.Consumed {
			t.Fatal("the draft is not marked as consumed")
		}
	}
	_, err := a.GetDraft(ctx, tenant, "default", "pay", "missing")
	wantNotFound(t, err)
}

func testReserveVersion(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	const drafts = 12
	var mu sync.Mutex
	numbers := map[string]map[int64]bool{}
	// Every draft is published twice at the same time.
	race(t, 2*drafts, a, b, func(s *Store, i int) (bool, error) {
		draft := fmt.Sprint("draft-", i/2)
		n, err := s.ReserveVersion(ctx, tenant, "default", "pay", draft)
		mu.Lock()
		defer mu.Unlock()
		if numbers[draft] == nil {
			numbers[draft] = map[int64]bool{}
		}
		numbers[draft][n] = true
		return true, err
	})
	seen := map[int64]bool{}
	for draft, got := range numbers {
		if len(got) != 1 {
			t.Fatalf("%s got the numbers %v, want one", draft, got)
		}
		for n := range got {
			if n < 1 || seen[n] {
				t.Fatalf("number %d was given out twice", n)
			}
			seen[n] = true
		}
	}
	if n := must(b.ReserveVersion(ctx, tenant, "default", "other", "draft-0")); n != 1 {
		t.Fatalf("another function starts at version %d, want 1", n)
	}
}

func publication(tenant, draft string, version int64, bundle []byte, alias string) persistence.Publication {
	return persistence.Publication{
		Tenant: tenant, Namespace: "default", Function: "pay", DraftID: draft, Alias: alias, Bundle: bundle, SBOM: []byte(`{"v":` + fmt.Sprint(version) + `}`),
		Version: api.VersionRecord{Version: version, SHA256: digest(bundle), Config: api.VersionConfig{TimeoutMS: 1000}, PublishedAtMS: time.Now().UnixMilli()},
	}
}

func testPublish(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	_, err := a.GetLatestVersion(ctx, tenant, "default", "pay")
	wantNotFound(t, err)
	// 16 MiB, the largest bundle Sous accepts, is more than CefasDB takes in
	// one message.
	bundle := make([]byte, 16<<20)
	for i := range bundle {
		bundle[i] = byte(rand.Uint32())
	}
	n := must(a.ReserveVersion(ctx, tenant, "default", "pay", "d1"))
	_, err = b.GetVersion(ctx, tenant, "default", "pay", n)
	wantNotFound(t, err)
	_, err = b.GetLatestVersion(ctx, tenant, "default", "pay")
	wantNotFound(t, err)
	check(t, a.PublishVersion(ctx, publication(tenant, "d1", n, bundle, "prod")))

	version := must(b.GetVersion(ctx, tenant, "default", "pay", n))
	if got := must(b.GetBundle(ctx, tenant, "default", "pay", version.SHA256)); !bytes.Equal(got, bundle) {
		t.Fatal("the bundle changed")
	}
	if got := must(b.GetSBOM(ctx, tenant, "default", "pay", n)); string(got) != `{"v":1}` {
		t.Fatalf("sbom = %s", got)
	}
	if v := must(b.ResolveVersion(ctx, tenant, "default", "pay", "prod", 0)); v != n {
		t.Fatalf("prod = %d, want %d", v, n)
	}

	// Versions published out of order: the newest one stays the latest.
	two := must(a.ReserveVersion(ctx, tenant, "default", "pay", "d2"))
	three := must(b.ReserveVersion(ctx, tenant, "default", "pay", "d3"))
	check(t, b.PublishVersion(ctx, publication(tenant, "d3", three, []byte("three"), "")))
	check(t, a.PublishVersion(ctx, publication(tenant, "d2", two, []byte("two"), "beta")))
	if latest := must(b.GetLatestVersion(ctx, tenant, "default", "pay")); latest.Version != three {
		t.Fatalf("latest = %d, want %d", latest.Version, three)
	}

	// Rolling back is moving the alias.
	check(t, a.SetAlias(ctx, tenant, "default", "pay", "prod", three))
	check(t, b.SetAlias(ctx, tenant, "default", "pay", "prod", n))
	aliases := must(a.ListAliases(ctx, tenant, "default", "pay"))
	if len(aliases) != 2 || aliases[0].Alias != "beta" || aliases[0].Version != two || aliases[1].Alias != "prod" || aliases[1].Version != n {
		t.Fatalf("aliases = %+v", aliases)
	}
	_, err = a.GetAlias(ctx, tenant, "default", "pay", "missing")
	wantNotFound(t, err)
	_, err = a.GetSBOM(ctx, tenant, "default", "pay", 99)
	wantNotFound(t, err)
}

func testPublishTwice(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	n := must(a.ReserveVersion(ctx, tenant, "default", "pay", "d1"))
	first := publication(tenant, "d1", n, []byte("code"), "")
	check(t, a.PublishVersion(ctx, first))
	// The same publish, repeated after its answer was lost.
	again := first
	again.Version.PublishedAtMS += 1000
	again.Alias = "prod"
	check(t, b.PublishVersion(ctx, again))
	if got := must(a.GetVersion(ctx, tenant, "default", "pay", n)); got.PublishedAtMS != first.Version.PublishedAtMS {
		t.Fatal("repeating a publish rewrote the version")
	}

	for name, change := range map[string]func(*persistence.Publication){
		"other code":          func(p *persistence.Publication) { p.Bundle = []byte("evil"); p.Version.SHA256 = digest(p.Bundle) },
		"other configuration": func(p *persistence.Publication) { p.Version.Config.TimeoutMS = 2000 },
		"other draft":         func(p *persistence.Publication) { p.DraftID = "d2" },
	} {
		other := publication(tenant, "d1", n, []byte("code"), "stolen")
		other.SBOM = []byte("other")
		change(&other)
		if err := b.PublishVersion(ctx, other); codeOf(err) != cserrors.CSIdempotencyConflict {
			t.Errorf("%s: err = %v, want %s", name, err, cserrors.CSIdempotencyConflict)
		}
	}
	if got := must(a.GetSBOM(ctx, tenant, "default", "pay", n)); string(got) != `{"v":1}` {
		t.Fatalf("a refused publish changed the sbom to %s", got)
	}
	_, err := a.GetAlias(ctx, tenant, "default", "pay", "stolen")
	wantNotFound(t, err)

	wrong := publication(tenant, "d9", 9, []byte("code"), "")
	wrong.Version.SHA256 = digest([]byte("other"))
	if err := a.PublishVersion(ctx, wrong); codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("a bundle that does not match its digest: err = %v", err)
	}
}

func running(tenant, id string) api.ActivationRecord {
	return api.ActivationRecord{ActivationID: id, Tenant: tenant, Namespace: "default", Function: "pay", Status: "running", StartMS: 1}
}

func testActivations(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	_, err := a.GetActivation(ctx, tenant, "a1")
	wantNotFound(t, err)
	if done := must(a.CompleteActivation(ctx, running(tenant, "a1"), time.Hour)); done {
		t.Fatal("completed an activation that never started")
	}
	// A second delivery takes over an execution that did not finish.
	for _, s := range []*Store{a, b} {
		if started := must(s.StartActivation(ctx, running(tenant, "a1"), time.Hour)); !started {
			t.Fatal("the activation did not start")
		}
	}
	if terminal, _, err := b.IsActivationTerminal(ctx, tenant, "a1"); err != nil || terminal {
		t.Fatalf("terminal = %v, err = %v", terminal, err)
	}
	completed := race(t, 12, a, b, func(s *Store, i int) (bool, error) {
		rec := running(tenant, "a1")
		rec.Status, rec.DurationMS = "success", int64(i)
		rec.Result = &api.FunctionResponse{StatusCode: 200, Body: strings.Repeat("é", s.limits.MaxResultBytes)}
		return s.CompleteActivation(ctx, rec, time.Hour)
	})
	if completed != 1 {
		t.Fatalf("%d of 12 executions completed the activation, want 1", completed)
	}
	terminal, rec, err := a.IsActivationTerminal(ctx, tenant, "a1")
	if err != nil || !terminal || rec.Status != "success" {
		t.Fatalf("terminal = %v, record = %s, err = %v", terminal, rec.Status, err)
	}
	if n := len(rec.Result.Body); !rec.ResultTruncated || n > a.limits.MaxResultBytes || n < a.limits.MaxResultBytes-1 || strings.Trim(rec.Result.Body, "é") != "" {
		t.Fatalf("result of %d bytes, truncated = %v", n, rec.ResultTruncated)
	}
	// A late delivery does not bring it back to running.
	if started := must(b.StartActivation(ctx, running(tenant, "a1"), time.Hour)); started {
		t.Fatal("a finished activation started again")
	}

	check(t, a.SaveInvocationOutput(ctx, persistence.InvocationOutput{Tenant: tenant, Recorded: true, Result: api.InvocationResult{ActivationID: "a1", RequestID: "r1"}}, time.Hour))
	_, err = later(b, 2*time.Hour).GetActivation(ctx, tenant, "a1")
	if codeOf(err) != cserrors.CSActivationTTLExpired {
		t.Fatalf("expired activation: err = %v", err)
	}
	if terminal, _, err := later(b, 2*time.Hour).IsActivationTerminal(ctx, tenant, "a1"); err != nil || terminal {
		t.Fatalf("expired activation: terminal = %v, err = %v", terminal, err)
	}
	_, err = later(b, 5*time.Hour).GetActivation(ctx, tenant, "a1")
	wantNotFound(t, err)
	// The same request may run again once its activation is forgotten.
	if started := must(later(a, 2*time.Hour).StartActivation(ctx, running(tenant, "a1"), time.Hour)); !started {
		t.Fatal("an expired activation cannot start")
	}
	_, err = a.GetActivation(ctx, newTenant(), "a1")
	wantNotFound(t, err)
}

func testLogs(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	save := func(id string, lines []string) {
		t.Helper()
		check(t, a.SaveInvocationOutput(ctx, persistence.InvocationOutput{
			Tenant: tenant, Recorded: true, Logs: lines, Result: api.InvocationResult{ActivationID: id, RequestID: "r-" + id},
		}, time.Hour))
	}
	var lines []string
	for i := 0; i < 1000; i++ {
		lines = append(lines, fmt.Sprintf("line %d", i))
	}
	lines[3], lines[700] = "", "\x00\xff not text é"
	save("long", lines)
	var got []string
	for offset := int64(0); ; {
		page := must(b.ListLogs(ctx, tenant, "long", offset, 300))
		if page.Truncated {
			t.Fatal("the log was not cut")
		}
		if len(page.Lines) == 0 {
			break
		}
		got = append(got, page.Lines...)
		offset = page.Next
	}
	if strings.Join(got, "\n") != strings.Join(lines, "\n") {
		t.Fatalf("%d lines came back, or not the same", len(got))
	}
	if page := must(b.ListLogs(ctx, tenant, "long", 255, 2)); len(page.Lines) != 2 || page.Lines[0] != "line 255" || page.Next != 257 {
		t.Fatalf("page = %+v", page)
	}

	// A log at the limit keeps what fits and says that it was cut.
	limit := a.limits.MaxLogBytes
	save("cut", []string{strings.Repeat("a", limit-1), "é", "never"})
	page := must(b.ListLogs(ctx, tenant, "cut", 0, 10))
	if !page.Truncated || len(page.Lines) != 2 || len(page.Lines[0]) != limit-1 || !strings.Contains(page.Lines[1], LogTruncationReason) {
		t.Fatalf("truncated = %v with %d lines", page.Truncated, len(page.Lines))
	}
	if page := must(b.ListLogs(ctx, tenant, "cut", 50, 10)); !page.Truncated || len(page.Lines) != 0 || page.Next != 50 {
		t.Fatalf("page after the end = %+v", page)
	}
	if page := must(b.ListLogs(ctx, tenant, "none", 0, 10)); page.Truncated || page.Lines == nil || len(page.Lines) != 0 {
		t.Fatalf("log of an unknown activation = %+v", page)
	}
}

func testResults(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	_, err := b.GetResultByRequestID(ctx, tenant, "r1")
	if codeOf(err) != cserrors.CSCodeQTimeout || !strings.Contains(err.Error(), "result not found") {
		t.Fatalf("a result that is not there yet: err = %v", err)
	}
	// Control characters take six bytes each in JSON: the worst case for a
	// result next to a full log.
	body := strings.Repeat("\x01", a.limits.MaxResultBytes)
	out := persistence.InvocationOutput{
		Tenant: tenant, Recorded: true, Logs: []string{strings.Repeat("x", a.limits.MaxLogBytes)},
		Result: api.InvocationResult{ActivationID: "a1", RequestID: "r1", Status: "success", Result: &api.FunctionResponse{StatusCode: 201, Body: body}},
	}
	check(t, a.SaveInvocationOutput(ctx, out, time.Hour))
	got := must(b.GetResultByRequestID(ctx, tenant, "r1"))
	if got.Status != "success" || got.Result.StatusCode != 201 || got.Result.Body != body {
		t.Fatalf("result = %+v", got.Status)
	}
	_, err = b.GetResultByRequestID(ctx, newTenant(), "r1")
	wantNotFound(t, err)

	out.Recorded, out.Result.ActivationID, out.Result.RequestID = false, "a2", "r2"
	check(t, a.SaveInvocationOutput(ctx, out, time.Hour))
	must(b.GetResultByRequestID(ctx, tenant, "r2"))
	if page := must(b.ListLogs(ctx, tenant, "a2", 0, 10)); len(page.Lines) != 0 {
		t.Fatal("an activation without a record has logs")
	}
}

func testChildren(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	for i, child := range []string{"z", "a", "m", "z"} {
		check(t, later(a, time.Duration(i)*time.Second).AppendActivationChild(ctx, tenant, "parent", child, time.Hour))
	}
	if got := strings.Join(must(b.GetActivationChildren(ctx, tenant, "parent")), ""); got != "zam" {
		t.Fatalf("children = %q, want zam", got)
	}
	if got := must(b.GetActivationChildren(ctx, tenant, "z")); got != nil {
		t.Fatalf("children of a leaf = %v", got)
	}
}

func testBindings(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	for _, name := range []string{"pay/one", "pay/two", "payments/one", "pa/one"} {
		ns, n, _ := strings.Cut(name, "/")
		check(t, a.PutSubscriptionBinding(ctx, api.SubscriptionBinding{Tenant: tenant, Namespace: ns, Name: n, Topic: name}))
	}
	names := func(list []api.SubscriptionBinding) string {
		var out []string
		for _, rec := range list {
			if rec.Tenant == tenant {
				out = append(out, rec.Topic)
			}
		}
		return strings.Join(out, " ")
	}
	if got := names(must(b.ListSubscriptionBindings(ctx, tenant, "pay"))); got != "pay/one pay/two" {
		t.Fatalf("bindings of pay = %q", got)
	}
	if got := names(must(b.ListAllSubscriptionBindings(ctx))); got != "pa/one pay/one pay/two payments/one" {
		t.Fatalf("all bindings = %q", got)
	}
	check(t, b.DeleteSubscriptionBinding(ctx, tenant, "pay", "one"))
	_, err := a.GetSubscriptionBinding(ctx, tenant, "pay", "one")
	wantNotFound(t, err)
	if got := must(a.GetSubscriptionBinding(ctx, tenant, "pay", "two")); got.Topic != "pay/two" {
		t.Fatalf("binding = %+v", got)
	}

	check(t, a.PutWorkerBinding(ctx, api.WorkerBinding{Tenant: tenant, Namespace: "pay", Name: "w", Domain: "d"}))
	found := func() (n int) {
		for _, rec := range must(b.ListAllWorkerBindings(ctx)) {
			if rec.Tenant == tenant && rec.Domain == "d" {
				n++
			}
		}
		return n
	}
	if found() != 1 {
		t.Fatal("the worker binding is not listed")
	}
	check(t, b.DeleteWorkerBinding(ctx, tenant, "pay", "w"))
	if found() != 0 {
		t.Fatal("a deleted worker binding is still listed")
	}
}

func testSchedules(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	check(t, a.PutSchedule(ctx, api.ScheduleRecord{Tenant: tenant, Namespace: "default", Name: "s", EverySeconds: 60, Enabled: true}))
	check(t, a.PutScheduleState(ctx, tenant, "default", "s", api.ScheduleState{NextTickMS: 5, TickSeq: 2}))
	check(t, a.SetScheduleInflight(ctx, tenant, "default", "s", "act", time.Minute))
	if state := must(b.GetScheduleState(ctx, tenant, "default", "s")); state.TickSeq != 2 || state.NextTickMS != 5 {
		t.Fatalf("state = %+v", state)
	}
	if id := must(b.GetScheduleInflight(ctx, tenant, "default", "s")); id != "act" {
		t.Fatalf("running tick = %q", id)
	}
	if id := must(later(b, 2*time.Minute).GetScheduleInflight(ctx, tenant, "default", "s")); id != "" {
		t.Fatalf("running tick after its time = %q", id)
	}
	check(t, b.ClearScheduleInflight(ctx, tenant, "default", "s"))
	if id := must(a.GetScheduleInflight(ctx, tenant, "default", "s")); id != "" {
		t.Fatalf("running tick after it was cleared = %q", id)
	}
	listed := func() (n int) {
		for _, rec := range must(b.ListAllSchedules(ctx)) {
			if rec.Tenant == tenant {
				n++
			}
		}
		return n
	}
	if listed() != 1 {
		t.Fatal("the schedule is not listed")
	}
	check(t, b.DeleteSchedule(ctx, tenant, "default", "s"))
	if state := must(a.GetScheduleState(ctx, tenant, "default", "s")); listed() != 0 || state != (api.ScheduleState{}) {
		t.Fatalf("after the delete: %d listed, state %+v", listed(), state)
	}
}

func testKV(t *testing.T, a, b *Store) {
	ctx, one, two := context.Background(), newTenant(), newTenant()
	if v := must(a.KVGet(ctx, one, "k")); v != "" {
		t.Fatalf("missing key = %q", v)
	}
	keys := []string{"k", "", "ctr:a/b", "ctr:a%2Fb", "a|b", "a\x00b", "\xff\xfe", "ключ", strings.Repeat("long", 500), one, "kv/" + two + "|k"}
	for i, key := range keys {
		check(t, a.KVSet(ctx, one, key, fmt.Sprintf("\xff%d", i), 0))
	}
	for i, key := range keys {
		if v := must(b.KVGet(ctx, one, key)); v != fmt.Sprintf("\xff%d", i) {
			t.Errorf("key %q = %q, want value %d", key, v, i)
		}
		if v := must(b.KVGet(ctx, two, key)); v != "" {
			t.Errorf("another tenant reads %q at %q", v, key)
		}
	}
	check(t, b.KVDel(ctx, two, "k"))
	if v := must(a.KVGet(ctx, one, "k")); v == "" {
		t.Fatal("another tenant deleted the key")
	}
	check(t, b.KVDel(ctx, one, "k"))
	if v := must(a.KVGet(ctx, one, "k")); v != "" {
		t.Fatalf("deleted key = %q", v)
	}
	check(t, a.KVSet(ctx, one, "k", "v", time.Minute))
	if v := must(later(b, 2*time.Minute).KVGet(ctx, one, "k")); v != "" {
		t.Fatalf("expired key = %q", v)
	}
	if err := a.KVSet(ctx, one, "k", strings.Repeat("v", maxRowBytes), 0); codeOf(err) != cserrors.CSStorageWriteFailed {
		t.Fatalf("a value that is too large: err = %v", err)
	}
	for _, err := range []error{a.KVSet(ctx, "", "k", "v", 0), a.KVDel(ctx, "", "k"), errorOf(a.KVGet(ctx, "", "k"))} {
		if codeOf(err) != cserrors.CSValidationFailed {
			t.Fatalf("access without a tenant: err = %v", err)
		}
	}
}

func errorOf[T any](_ T, err error) error { return err }

// CefasDB places rows by xxhash64 of the partition key. A tenant that picks the
// names of its namespace and function can construct the hash of a function of
// somebody else. This forges such names and shows that nothing is shared.
func testPartitionCollision(t *testing.T, a, b *Store) {
	ctx := context.Background()
	victim := [3]string{"acme-dev", strings.Repeat("a", 45), strings.Repeat("b", 64)}
	attacker, ok := forge(victim, newTenant())
	if !ok {
		t.Fatal("no collision found")
	}
	p, q := functionPartition(victim[0], victim[1], victim[2]), functionPartition(attacker[0], attacker[1], attacker[2])
	if p.name == q.name || xxhash.Sum64String(p.name) != xxhash.Sum64String(q.name) {
		t.Fatalf("%q and %q do not collide", p.name, q.name)
	}
	check(t, a.SetAlias(ctx, victim[0], victim[1], victim[2], "prod", 1))
	check(t, b.SetAlias(ctx, attacker[0], attacker[1], attacker[2], "prod", 999))
	check(t, b.SetAlias(ctx, attacker[0], attacker[1], attacker[2], "evil", 999))
	aliases := must(a.ListAliases(ctx, victim[0], victim[1], victim[2]))
	if len(aliases) != 1 || aliases[0].Alias != "prod" || aliases[0].Version != 1 {
		t.Fatalf("the aliases of the other function changed to %+v", aliases)
	}
}

// forge returns valid names of a function of tenant whose partition has the
// same xxhash64 as the victim's.
//
// The hash reads 32 bytes at a time into four independent lanes. After an
// arbitrary block, the next block that brings a lane to any wanted value can be
// computed. It is tried until it consists of characters allowed in a name.
func forge(victim [3]string, tenant string) ([3]string, bool) {
	const p1, p2 = 0x9E3779B185EBCA87, 0xC2B2AE3D27D4EB4F
	inverse := func(x uint64) uint64 {
		y := x
		for i := 0; i < 5; i++ {
			y *= 2 - x*y
		}
		return y
	}
	round := func(acc, in uint64) uint64 { return bits.RotateLeft64(acc+in*p2, 31) * p1 }
	target := functionPartition(victim[0], victim[1], victim[2]).name
	// function/<tenant>/<namespace>/<function>, where the function name fills
	// the last two blocks of 32 bytes.
	blocks := len(target) / 32
	prefix := "function/" + tenant + "/"
	namespace := (blocks-2)*32 - 1 - len(prefix)
	if len(target)%32 != 0 || namespace < 3 {
		return [3]string{}, false
	}
	const letters = "abcdefghijklmnopqrstuvwxyz0123456789_-"
	var allowed [256]bool
	for _, c := range []byte(letters) {
		allowed[c] = true
	}
	forged := []byte(prefix + strings.Repeat("n", namespace) + "/" + strings.Repeat("x", 64))
	var initial [4]uint64
	initial[0] += p1
	initial[0] += p2
	initial[1] += p2
	initial[3] -= p1
	for lane := 0; lane < 4; lane++ {
		want, have := initial[lane], initial[lane]
		for block := 0; block < blocks; block++ {
			at := block*32 + lane*8
			want = round(want, binary.LittleEndian.Uint64([]byte(target[at:])))
			if block < blocks-2 {
				have = round(have, binary.LittleEndian.Uint64(forged[at:]))
			}
		}
		// Solve want = round(round(have, free), solved) for solved.
		aim, inverseP2 := bits.RotateLeft64(want*inverse(p1), -31), inverse(p2)
		found := false
		for try := 0; try < 1<<28 && !found; try++ {
			var free uint64
			for r, i := rand.Uint64(), 0; i < 8; i++ {
				free = free<<8 | uint64(letters[r%uint64(len(letters))])
				r /= uint64(len(letters))
			}
			if lane == 0 {
				free = free&^0xff | 'f' // a name starts with a letter
			}
			solved := (aim - round(have, free)) * inverseP2
			found = true
			for rest := solved; rest != 0 && found; rest >>= 8 {
				found = allowed[byte(rest)]
			}
			if found = found && solved>>56 != 0; found {
				binary.LittleEndian.PutUint64(forged[(blocks-2)*32+lane*8:], free)
				binary.LittleEndian.PutUint64(forged[(blocks-1)*32+lane*8:], solved)
			}
		}
		if !found {
			return [3]string{}, false
		}
	}
	parts := strings.Split(string(forged), "/")
	return [3]string{parts[1], parts[2], parts[3]}, len(parts) == 4 && api.ValidateNamespace(parts[2]) == nil && api.ValidateFunction(parts[3]) == nil
}

func testLeases(t *testing.T, a, b *Store) {
	ctx, name := context.Background(), newTenant()
	held := race(t, 16, a, b, func(s *Store, i int) (bool, error) {
		return s.AcquireLease(ctx, name, fmt.Sprint("holder-", i), time.Minute)
	})
	if held != 1 {
		t.Fatalf("%d of 16 candidates hold the lease, want 1", held)
	}
	other := newTenant()
	if ok := must(a.AcquireLease(ctx, other, "a", time.Minute)); !ok {
		t.Fatal("a free lease was refused")
	}
	if ok := must(b.AcquireLease(ctx, other, "b", time.Minute)); ok {
		t.Fatal("two holders")
	}
	if ok := must(later(a, 50*time.Second).AcquireLease(ctx, other, "a", time.Minute)); !ok {
		t.Fatal("the holder could not renew")
	}
	if ok := must(later(b, 70*time.Second).AcquireLease(ctx, other, "b", time.Minute)); ok {
		t.Fatal("a renewed lease was taken")
	}
	if ok := must(later(b, 111*time.Second).AcquireLease(ctx, other, "b", time.Minute)); !ok {
		t.Fatal("an expired lease was refused")
	}
	if ok := must(later(a, 112*time.Second).AcquireLease(ctx, other, "a", time.Minute)); ok {
		t.Fatal("the former holder still renews")
	}
}

func testAudit(t *testing.T, a, b *Store) {
	ctx, tenant, now := context.Background(), newTenant(), time.Now()
	// The newest three expire first, and must not use up the limit.
	for i := 0; i < 10; i++ {
		ttl := time.Hour
		if i >= 7 {
			ttl = time.Minute
		}
		check(t, a.AppendAuditEvent(ctx, tenant, fmt.Sprint("e", i), now.Add(time.Duration(i)*time.Second), []byte(fmt.Sprint(i)), ttl))
	}
	list := func(s *Store, limit int) string {
		return string(bytes.Join(must(s.ListAuditEvents(ctx, tenant, limit)), nil))
	}
	if got := list(b, 4); got != "9876" {
		t.Fatalf("the newest events are %q", got)
	}
	if got := list(later(b, 2*time.Minute), 4); got != "6543" {
		t.Fatalf("the newest events after some expired are %q", got)
	}
	if got := list(later(b, 2*time.Minute), 100); got != "6543210" {
		t.Fatalf("all events = %q", got)
	}
}

func testIdempotency(t *testing.T, a, b *Store) {
	ctx, key := context.Background(), newTenant()
	created := race(t, 12, a, b, func(s *Store, i int) (bool, error) {
		got, err := s.Idempotency().Reserve(ctx, key, "act", "body", time.Hour)
		if err == nil && got.Record.ActivationID != "act" {
			err = fmt.Errorf("record = %+v", got.Record)
		}
		return got.Created, err
	})
	if created != 1 {
		t.Fatalf("%d of 12 requests reserved the key, want 1", created)
	}
	if _, err := b.Idempotency().Reserve(ctx, key, "act", "other body", time.Hour); !errors.Is(err, idempotency.ErrConflict) {
		t.Fatalf("another body: err = %v", err)
	}
	if err := b.Idempotency().Commit(ctx, key, "other body", nil, ""); !errors.Is(err, idempotency.ErrConflict) {
		t.Fatalf("commit of another body: err = %v", err)
	}
	check(t, a.Idempotency().Commit(ctx, key, "body", []byte("answer"), ""))
	got, err := b.Idempotency().Reserve(ctx, key, "act", "body", time.Hour)
	if err != nil || got.Created || !got.Record.Terminal || string(got.Record.Result) != "answer" {
		t.Fatalf("replay = %+v, err = %v", got, err)
	}
	if _, ok := later(b, 2*time.Hour).Idempotency().Get(ctx, key); ok {
		t.Fatal("the answer did not expire")
	}
	again, err := later(a, 2*time.Hour).Idempotency().Reserve(ctx, key, "act", "other body", time.Hour)
	if err != nil || !again.Created {
		t.Fatalf("the key after it expired = %+v, err = %v", again, err)
	}
}

func testTenantRecords(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	_, err := a.GetEgressPolicy(ctx, tenant)
	if codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("no policy: err = %v", err)
	}
	check(t, a.PutEgressPolicy(ctx, tenant, api.EgressPolicy{AllowedHosts: []string{"example.com"}, DefaultDeny: true}))
	if got := must(b.GetEgressPolicy(ctx, tenant)); !got.DefaultDeny || len(got.AllowedHosts) != 1 || got.UpdatedAtMS == 0 {
		t.Fatalf("policy = %+v", got)
	}
	_, err = a.GetSigningKey(ctx, tenant)
	wantNotFound(t, err)
	check(t, a.PutSigningKey(ctx, tenant, api.TenantSigningKey{KID: "k1", PublicKey: []byte{1, 2}}))
	if got := must(b.GetSigningKey(ctx, tenant)); got.KID != "k1" || !bytes.Equal(got.PublicKey, []byte{1, 2}) {
		t.Fatalf("key = %+v", got)
	}
}

// testLargestOutput stores what an invocation may leave behind at most: with
// the highest limits a configuration can set, and control characters, which
// take six bytes each in JSON. That is more than CefasDB takes in one message.
func testLargestOutput(t *testing.T, cfg config.Config) {
	ctx, tenant := context.Background(), newTenant()
	cfg.CSInvokerPool.Limits.MaxLogBytes = maxLogLimit
	cfg.CSInvokerPool.Limits.MaxResultBytes = maxResultLimit
	s := openStore(t, cfg)
	result := &api.FunctionResponse{StatusCode: 200, Body: strings.Repeat("\x01", maxResultLimit)}
	check(t, wantTrue(s.StartActivation(ctx, running(tenant, "a1"), time.Hour)))
	rec := running(tenant, "a1")
	rec.Status, rec.Result = "success", result
	check(t, wantTrue(s.CompleteActivation(ctx, rec, time.Hour)))
	lines := make([]string, 3000)
	for i := range lines {
		lines[i] = strings.Repeat("\x02", maxLogLimit/len(lines))
	}
	check(t, s.SaveInvocationOutput(ctx, persistence.InvocationOutput{
		Tenant: tenant, Recorded: true, Logs: lines, Result: api.InvocationResult{ActivationID: "a1", RequestID: "r1", Status: "success", Result: result},
	}, time.Hour))
	if got := must(s.GetResultByRequestID(ctx, tenant, "r1")); got.Result.Body != result.Body {
		t.Fatalf("the result has %d bytes", len(got.Result.Body))
	}
	if got := must(s.GetActivation(ctx, tenant, "a1")); got.Result.Body != result.Body {
		t.Fatalf("the recorded result has %d bytes", len(got.Result.Body))
	}
	if page := must(s.ListLogs(ctx, tenant, "a1", 2900, 500)); len(page.Lines) != 100 || page.Lines[99] != lines[2999] || page.Truncated {
		t.Fatalf("the last page has %d lines, truncated = %v", len(page.Lines), page.Truncated)
	}
}
