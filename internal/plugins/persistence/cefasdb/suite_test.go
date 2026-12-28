package cefasdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/google/uuid"
	"google.golang.org/grpc"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb/cefaspb"
)

// runSuite states what Sous expects of its storage. open returns a new store
// on the same database, as another process of the installation would have. The
// database may hold data of earlier runs, so every test uses tenants of its
// own.
func runSuite(t *testing.T, open func(t *testing.T) *Store) {
	ctx := context.Background()
	for name, test := range map[string]func(*testing.T, *Store, *Store){
		"functions are created once":                  testFunctions,
		"a deleted function is purged":                testPurge,
		"drafts of any size":                          testDrafts,
		"a draft keeps its version number":            testReserveVersion,
		"publishing":                                  testPublish,
		"a publish cannot change a version":           testPublishTwice,
		"a publish across a delete and a create":      testPublishCrossedByARecreate,
		"an alias moved across a delete and a create": testAliasMoveCrossedByARecreate,
		"a draft marked across a delete and a create": testDraftMarkCrossedByARecreate,
		"an alias set across a delete and a create":   testAliasSetCrossedByARecreate,
		"an alias set as the function is recreated":   testAliasSetConfirmedAfterARecreate,
		"a draft stored across a delete and a create": testDraftStoredAcrossARecreate,
		"activations complete once":                   testActivations,
		"a queued activation starts once":             testQueuedActivations,
		"an activation recorded in one write":         testRecordActivation,
		"activations recorded together":               testRecordActivations,
		"logs":                                        testLogs,
		"a log says where it ends":                    testLogEnds,
		"a log is read while it is written":           testLiveLogs,
		"a live log ends with its run":                testLiveLogEnds,
		"the lines of a live log are dropped":         testDropLiveLog,
		"a queued activation is abandoned once":       testAbandonActivation,
		"children of an activation":                   testChildren,
		"bindings are listed by exact namespace":      testBindings,
		"a worker binding is created once":            testCreateWorkerBinding,
		"a topic has one subscription":                testTopicClaims,
		"a disabled subscription lets its topic go":   testDisabledSubscriptionTopics,
		"a subscription is created once":              testCreateSubscription,
		"a subscription is replaced as it was read":   testReplaceSubscription,
		"a replace disables and enables":              testReplaceDisabledSubscription,
		"a refused write gives up its own claim":      testGiveUpClaims,
		"a refused write leaves a later claim":        testRefusedWriteAndALaterClaim,
		"a delete crossed by a create":                testDeleteCrossedByACreate,
		"a move crossed by a move back":               testMoveCrossedByAMoveBack,
		"a subscription stored without its claim":     testSubscriptionStoredWithoutItsClaim,
		"triggers are deleted as they were read":      testDeleteTriggersAsRead,
		"schedules":                                   testSchedules,
		"a schedule is created once":                  testCreateSchedule,
		"a schedule is replaced as it was read":       testReplaceSchedule,
		"a schedule runs for one holder at a time":    testScheduleRuns,
		"function data is separate per tenant":        testKV,
		"a counter is incremented":                    testKVIncr,
		"increments at once all count":                testKVIncrementsAtOnce,
		"a key is set on a condition":                 testKVSetIf,
		"of conditional sets at once one takes a key": testKVSetIfAtOnce,
		"colliding partition keys do not mix tenants": testPartitionCollision,
		"leases":                          testLeases,
		"audit history":                   testAudit,
		"functions are listed":            testListFunctions,
		"namespaces are listed":           testListNamespaces,
		"versions are listed":             testListVersions,
		"an alias is deleted":             testDeleteAlias,
		"schedules are listed":            testListSchedules,
		"activations are listed":          testListActivations,
		"idempotency":                     testIdempotency,
		"an idempotent request runs once": testIdempotentRuns,
		"tenant records":                  testTenantRecords,
		"key history":                     testSigningKeyHistory,
		"key revocation":                  testSigningKeyRevocation,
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

// crossing is what another request does between two writes of a request:
// do runs once, before the request's first put of the row under key. With
// frees, that is its first put that frees the row; without, its first that
// stores it.
type crossing struct {
	key   rowKey
	frees bool
	// confirms makes it the first put over the row as the request read or
	// staged it, whether or not that put frees the row.
	confirms bool
	do       func()
	done     bool
}

// crossedRPC makes the calls of a store to CefasDB, and before a put runs
// the crossings it is the moment of.
type crossedRPC struct {
	cefaspb.CefasClient
	crossings []*crossing
}

func (c *crossedRPC) PutItem(ctx context.Context, in *cefaspb.PutItemRequest, opts ...grpc.CallOption) (*cefaspb.PutItemResponse, error) {
	_, frees := in.GetItem()[attrExpires]
	for _, x := range c.crossings {
		if !x.done && (x.confirms && in.GetCondition() == unchanged(row{}).expression || !x.confirms && x.frees == frees) && in.GetItem()[attrSort].GetS() == x.key.sort {
			x.done = true
			x.do()
		}
	}
	return c.CefasClient.PutItem(ctx, in, opts...)
}

// crossed returns the store as a request whose puts the crossings cross.
func crossed(s *Store, crossings ...*crossing) *Store {
	c := later(s, 0)
	c.db.rpc = &crossedRPC{CefasClient: s.db.rpc, crossings: crossings}
	return c
}

// confirmedAfter returns the store as a request that do crosses right before
// the request writes over the row under key as it read or staged it.
func confirmedAfter(s *Store, key rowKey, do func()) *Store {
	return crossed(s, &crossing{key: key, confirms: true, do: do})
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

// wantNotFound requires the error of a missing record: one that code tests
// for with errors.Is and that a client receives as 404.
func wantNotFound(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, persistence.ErrNotFound) || codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("err = %v, want %s", err, cserrors.CSNotFound)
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
	rec := domain.Function{Tenant: tenant, Namespace: "default", Name: "pay", Runtime: "cs-js", CreatedAtMS: 1}
	_, err := a.GetFunction(ctx, tenant, "default", "pay")
	wantNotFound(t, err)
	created := race(t, 16, a, b, func(s *Store, _ int) (bool, error) {
		err := s.CreateFunction(ctx, rec)
		if errors.Is(err, persistence.ErrExists) && codeOf(err) == cserrors.CSAlreadyExists {
			return false, nil
		}
		return err == nil, err
	})
	if created != 1 {
		t.Fatalf("%d of 16 concurrent creates succeeded, want 1", created)
	}
	if err := a.PurgeFunction(ctx, tenant, "default", "pay"); err == nil {
		t.Fatal("a function that is not marked deleted was purged")
	}
	check(t, a.SoftDeleteFunction(ctx, tenant, "default", "pay", 42))
	got := must(b.GetFunction(ctx, tenant, "default", "pay"))
	if got.DeletedAtMS == nil || *got.DeletedAtMS != 42 || got.Runtime != "cs-js" {
		t.Fatalf("function after delete = %+v", got)
	}
	// Marking it again succeeds, so that an interrupted delete can be
	// repeated. Until it is purged, the name stays taken.
	check(t, b.SoftDeleteFunction(ctx, tenant, "default", "pay", 43))
	if err := b.CreateFunction(ctx, rec); !errors.Is(err, persistence.ErrExists) {
		t.Fatalf("creating a function marked deleted: err = %v", err)
	}
	wantNotFound(t, a.SoftDeleteFunction(ctx, tenant, "default", "other", 42))
}

// Purging a deleted function removes its aliases, versions and drafts and
// frees its name. A function created again under the name starts without
// them, and its version numbers go on from the old ones.
func testPurge(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	rec := domain.Function{Tenant: tenant, Namespace: "default", Name: "pay"}
	check(t, a.CreateFunction(ctx, rec))
	for _, draft := range []string{"d1", "d2"} {
		n := must(a.ReserveVersion(ctx, tenant, "default", "pay", draft))
		check(t, a.PublishVersion(ctx, publication(tenant, draft, n, []byte(draft), "prod")))
	}
	check(t, a.PutDraft(ctx, tenant, "default", "pay", rec.Incarnation(), domain.Draft{DraftID: "d3", Files: map[string]string{"f": "x"}}, time.Hour))
	check(t, a.SoftDeleteFunction(ctx, tenant, "default", "pay", 1))
	check(t, b.PurgeFunction(ctx, tenant, "default", "pay"))
	// Purging again, as a repeated delete does, finds nothing to do.
	check(t, a.PurgeFunction(ctx, tenant, "default", "pay"))

	_, err := a.GetFunction(ctx, tenant, "default", "pay")
	wantNotFound(t, err)
	for _, v := range []int64{1, 2} {
		_, err := b.GetVersion(ctx, tenant, "default", "pay", v)
		wantNotFound(t, err)
	}
	_, err = b.GetLatestVersion(ctx, tenant, "default", "pay")
	wantNotFound(t, err)
	_, err = b.GetDraft(ctx, tenant, "default", "pay", "d3")
	wantNotFound(t, err)

	check(t, b.CreateFunction(ctx, rec))
	if aliases := must(a.ListAliases(ctx, tenant, "default", "pay")); len(aliases) != 0 {
		t.Fatalf("the function created again has the aliases %+v", aliases)
	}
	// The draft of the old function published once more does not come back
	// under its old number.
	if n := must(a.ReserveVersion(ctx, tenant, "default", "pay", "d1")); n != 3 {
		t.Fatalf("the first version of the function created again is %d, want 3", n)
	}
}

func testDrafts(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	check(t, a.CreateFunction(ctx, pay(tenant)))
	// Two files whose JSON spans several rows.
	big := strings.Repeat("0123456789abcdef", 5<<20/16)
	for _, files := range []map[string]string{{}, {"function.js": "YQ=="}, {"a.js": big, "b.js": big}} {
		draft := domain.Draft{DraftID: uuid.NewString(), SHA256: "x", Files: files, ExpiresAtMS: 7}
		check(t, a.PutDraft(ctx, tenant, "default", "pay", pay(tenant).Incarnation(), draft, time.Hour))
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

// publication is the publication of the version of a draft of pay, the
// function the suite creates with pay(tenant): it names that function.
func publication(tenant, draft string, version int64, bundle []byte, alias string) persistence.Publication {
	return persistence.Publication{
		Tenant: tenant, Namespace: "default", Function: "pay", DraftID: draft, Alias: alias, Bundle: bundle, SBOM: []byte(`{"v":` + fmt.Sprint(version) + `}`),
		Version: domain.Version{Version: version, SHA256: digest(bundle), Config: domain.VersionConfig{TimeoutMS: 1000}, PublishedAtMS: time.Now().UnixMilli()},
	}
}

func testPublish(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	check(t, a.CreateFunction(ctx, pay(tenant)))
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
	check(t, a.SetAlias(ctx, tenant, "default", "pay", pay(tenant).Incarnation(), "prod", three))
	check(t, b.SetAlias(ctx, tenant, "default", "pay", pay(tenant).Incarnation(), "prod", n))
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
	check(t, a.CreateFunction(ctx, pay(tenant)))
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

func running(tenant, id string) domain.Activation {
	return domain.Activation{ActivationID: id, Tenant: tenant, Namespace: "default", Function: "pay", Status: "running", StartMS: 1}
}

// finished is the final state of an activation.
func finished(tenant, id string) domain.Activation {
	rec := running(tenant, id)
	rec.Status, rec.DurationMS = "success", 7
	return rec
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
		rec.Result = &domain.FunctionResponse{StatusCode: 200, Body: strings.Repeat("é", s.limits.MaxResultBytes)}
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

	// The log, here an empty one, brings the tombstone.
	check(t, a.SaveActivationLogs(ctx, finished(tenant, "a1"), nil, time.Hour))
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
	// The log of an activation that was recorded when it started.
	save := func(id string, lines []string) {
		t.Helper()
		check(t, wantTrue(a.StartActivation(ctx, running(tenant, id), time.Hour)))
		check(t, wantTrue(a.CompleteActivation(ctx, finished(tenant, id), time.Hour)))
		check(t, a.SaveActivationLogs(ctx, finished(tenant, id), lines, time.Hour))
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
	// Saving the log leaves the state of the activation as it was.
	if rec := must(b.GetActivation(ctx, tenant, "long")); rec.Status != "success" || rec.DurationMS != 7 {
		t.Fatalf("the record after its log was saved = %+v", rec)
	}
	if page := must(b.ListLogs(ctx, newTenant(), "long", 0, 10)); len(page.Lines) != 0 {
		t.Fatalf("another tenant reads %d lines of the log", len(page.Lines))
	}
	if page := must(later(b, 2*time.Hour).ListLogs(ctx, tenant, "long", 0, 10)); len(page.Lines) != 0 {
		t.Fatalf("%d lines of the log outlived it", len(page.Lines))
	}
}

// An activation whose caller waited is not recorded when it starts. Its final
// state, its log and its tombstone are stored in one write when it is over.
func testRecordActivation(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	// Control characters take six bytes each in JSON: the worst case for a
	// result next to a full log.
	rec := finished(tenant, "a1")
	rec.Result = &domain.FunctionResponse{StatusCode: http.StatusCreated, Body: strings.Repeat("\x01", a.limits.MaxResultBytes)}
	lines := []string{"first", "", "\x00\xff not text é", strings.Repeat("x", a.limits.MaxLogBytes-32)}
	check(t, a.RecordActivation(ctx, rec, lines, time.Hour))

	got := must(b.GetActivation(ctx, tenant, "a1"))
	if got.Status != "success" || got.DurationMS != 7 || got.Function != "pay" || got.ResultTruncated || got.Result == nil || got.Result.StatusCode != http.StatusCreated || got.Result.Body != rec.Result.Body {
		t.Fatalf("record = %s of %s after %d ms, truncated = %v", got.Status, got.Function, got.DurationMS, got.ResultTruncated)
	}
	if terminal, seen, err := b.IsActivationTerminal(ctx, tenant, "a1"); err != nil || !terminal || seen.Status != "success" {
		t.Fatalf("terminal = %v, record = %s, err = %v", terminal, seen.Status, err)
	}
	if page := must(b.ListLogs(ctx, tenant, "a1", 0, 10)); page.Truncated || strings.Join(page.Lines, "\n") != strings.Join(lines, "\n") {
		t.Fatalf("%d lines came back, or not the same; truncated = %v", len(page.Lines), page.Truncated)
	}
	// It is over: a delivery of the same activation neither starts nor
	// completes it again.
	if started := must(b.StartActivation(ctx, running(tenant, "a1"), time.Hour)); started {
		t.Fatal("a recorded activation started again")
	}
	if done := must(b.CompleteActivation(ctx, finished(tenant, "a1"), time.Hour)); done {
		t.Fatal("a recorded activation was completed again")
	}

	// Another tenant sees nothing of it.
	other := newTenant()
	_, err := b.GetActivation(ctx, other, "a1")
	wantNotFound(t, err)
	if terminal, _, err := b.IsActivationTerminal(ctx, other, "a1"); err != nil || terminal {
		t.Fatalf("for another tenant: terminal = %v, err = %v", terminal, err)
	}
	if page := must(b.ListLogs(ctx, other, "a1", 0, 10)); len(page.Lines) != 0 {
		t.Fatalf("another tenant reads %d lines of the log", len(page.Lines))
	}

	// The limits on the result and on the log hold here as well.
	capped := finished(tenant, "capped")
	capped.Result = &domain.FunctionResponse{StatusCode: 200, Body: strings.Repeat("é", a.limits.MaxResultBytes)}
	check(t, a.RecordActivation(ctx, capped, []string{strings.Repeat("a", a.limits.MaxLogBytes), "never"}, time.Hour))
	got = must(b.GetActivation(ctx, tenant, "capped"))
	if n := len(got.Result.Body); !got.ResultTruncated || n > a.limits.MaxResultBytes || n < a.limits.MaxResultBytes-1 || strings.Trim(got.Result.Body, "é") != "" {
		t.Fatalf("result of %d bytes, truncated = %v", n, got.ResultTruncated)
	}
	if capped.ResultTruncated || len(capped.Result.Body) != 2*a.limits.MaxResultBytes {
		t.Fatal("recording changed the caller's result")
	}
	if page := must(b.ListLogs(ctx, tenant, "capped", 0, 10)); !page.Truncated || len(page.Lines) != 2 || !strings.Contains(page.Lines[1], LogTruncationReason) {
		t.Fatalf("log truncated = %v with %d lines", page.Truncated, len(page.Lines))
	}

	// An activation that logged nothing has an empty log, not a missing one.
	check(t, a.RecordActivation(ctx, finished(tenant, "quiet"), nil, time.Hour))
	if page := must(b.ListLogs(ctx, tenant, "quiet", 0, 10)); page.Truncated || page.Lines == nil || len(page.Lines) != 0 {
		t.Fatalf("log of a quiet activation = %+v", page)
	}

	// The record and the log go when their time is over. The tombstone tells
	// the expired activation from one that never existed, and goes later.
	for _, id := range []string{"a1", "quiet"} {
		_, err = later(b, 2*time.Hour).GetActivation(ctx, tenant, id)
		if codeOf(err) != cserrors.CSActivationTTLExpired {
			t.Fatalf("expired activation %s: err = %v", id, err)
		}
		if terminal, _, err := later(b, 2*time.Hour).IsActivationTerminal(ctx, tenant, id); err != nil || terminal {
			t.Fatalf("expired activation %s: terminal = %v, err = %v", id, terminal, err)
		}
		_, err = later(b, 5*time.Hour).GetActivation(ctx, tenant, id)
		wantNotFound(t, err)
	}
	if page := must(later(b, 2*time.Hour).ListLogs(ctx, tenant, "a1", 0, 10)); len(page.Lines) != 0 {
		t.Fatalf("%d lines of the log outlived the activation", len(page.Lines))
	}
	_, err = later(b, 2*time.Hour).GetActivation(ctx, other, "a1")
	wantNotFound(t, err)
	// The same request may run again once its activation is forgotten.
	if started := must(later(a, 2*time.Hour).StartActivation(ctx, running(tenant, "a1"), time.Hour)); !started {
		t.Fatal("an expired activation cannot start")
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
		check(t, a.PutSubscriptionBinding(ctx, domain.Subscription{Tenant: tenant, Namespace: ns, Name: n, Topic: name}))
	}
	names := func(list []domain.Subscription) string {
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
	wantNotFound(t, a.DeleteSubscriptionBinding(ctx, tenant, "pay", "one"))
	if got := must(a.GetSubscriptionBinding(ctx, tenant, "pay", "two")); got.Topic != "pay/two" {
		t.Fatalf("binding = %+v", got)
	}

	check(t, a.PutWorkerBinding(ctx, domain.WorkerBinding{Tenant: tenant, Namespace: "pay", Name: "w", Domain: "d", Kind: "workflow", InputCodec: "msgpack", OutputCodec: "raw"}))
	check(t, a.PutWorkerBinding(ctx, domain.WorkerBinding{Tenant: tenant, Namespace: "pay", Name: "v", Domain: "e"}))
	check(t, a.PutWorkerBinding(ctx, domain.WorkerBinding{Tenant: tenant, Namespace: "payments", Name: "u", Domain: "e"}))
	if got := must(b.GetWorkerBinding(ctx, tenant, "pay", "w")); got.Domain != "d" || got.Kind != "workflow" || got.InputCodec != "msgpack" || got.OutputCodec != "raw" {
		t.Fatalf("worker binding = %+v", got)
	}
	var listed []string
	for _, rec := range must(b.ListWorkerBindings(ctx, tenant, "pay")) {
		listed = append(listed, rec.Namespace+"/"+rec.Name)
	}
	if strings.Join(listed, " ") != "pay/v pay/w" {
		t.Fatalf("worker bindings of pay = %q", listed)
	}
	check(t, b.DeleteWorkerBinding(ctx, tenant, "pay", "v"))
	check(t, b.DeleteWorkerBinding(ctx, tenant, "payments", "u"))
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
	wantNotFound(t, a.DeleteWorkerBinding(ctx, tenant, "pay", "w"))
	_, err = a.GetWorkerBinding(ctx, tenant, "pay", "w")
	wantNotFound(t, err)
}

// A worker binding is created where its name is free, and once, and it is
// replaced only while it is the one that was read: one that was written or
// deleted since stays as it is.
func testCreateWorkerBinding(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	binding := func(tasklist string) domain.WorkerBinding {
		return domain.WorkerBinding{
			Tenant: tenant, Namespace: "pay", Name: "w", Domain: "d", Tasklist: tasklist,
			ActivityMap: map[string]domain.Ref{"Charge": {Function: "charge", Alias: "prod"}}, Enabled: true,
		}
	}
	created := race(t, 16, a, b, func(s *Store, i int) (bool, error) {
		err := s.CreateWorkerBinding(ctx, binding(fmt.Sprint("tl-", i)))
		if errors.Is(err, persistence.ErrExists) && codeOf(err) == cserrors.CSAlreadyExists {
			return false, nil
		}
		return err == nil, err
	})
	if created != 1 {
		t.Fatalf("%d of 16 concurrent creates of one name succeeded, want 1", created)
	}
	wantNotFound(t, a.ReplaceWorkerBinding(ctx, binding("never-stored"), binding("x")))
	wantNotFound(t, a.ReplaceWorkerBinding(ctx, domain.WorkerBinding{Tenant: tenant, Namespace: "pay", Name: "absent"}, binding("x")))

	read := must(a.GetWorkerBinding(ctx, tenant, "pay", "w"))
	replaced := race(t, 16, a, b, func(s *Store, i int) (bool, error) {
		err := s.ReplaceWorkerBinding(ctx, read, binding(fmt.Sprint("replaced-", i)))
		if errors.Is(err, persistence.ErrNotFound) {
			return false, nil
		}
		return err == nil, err
	})
	if replaced != 1 {
		t.Fatalf("%d of 16 concurrent replaces of one read succeeded, want 1", replaced)
	}
	stored := must(b.GetWorkerBinding(ctx, tenant, "pay", "w"))
	if !strings.HasPrefix(stored.Tasklist, "replaced-") {
		t.Fatalf("the binding after the replaces = %+v", stored)
	}
	// What was read before the replace is no longer what is stored.
	wantNotFound(t, b.ReplaceWorkerBinding(ctx, read, binding("stale")))
	if got := must(a.GetWorkerBinding(ctx, tenant, "pay", "w")); !reflect.DeepEqual(got, stored) {
		t.Fatalf("a replace of a stale read stored %+v", got)
	}
	// The delete wins over a replace that read the binding before it.
	check(t, b.DeleteWorkerBinding(ctx, tenant, "pay", "w"))
	wantNotFound(t, a.ReplaceWorkerBinding(ctx, stored, binding("back")))
	_, err := b.GetWorkerBinding(ctx, tenant, "pay", "w")
	wantNotFound(t, err)
	check(t, a.CreateWorkerBinding(ctx, binding("again")))
}

// codeQ gives each message of a topic to one consumer, so a tenant's topic has
// one subscription at most, also when several are created at once. A topic is
// free again once its subscription is deleted or moves to another topic.
func testTopicClaims(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	binding := func(name, topic string) domain.Subscription {
		return domain.Subscription{Tenant: tenant, Namespace: "default", Name: name, Topic: topic, Enabled: true}
	}
	created := race(t, 16, a, b, func(s *Store, i int) (bool, error) {
		err := s.PutSubscriptionBinding(ctx, binding(fmt.Sprint("sub", i), "orders"))
		if errors.Is(err, persistence.ErrExists) && codeOf(err) == cserrors.CSAlreadyExists {
			return false, nil
		}
		return err == nil, err
	})
	if created != 1 {
		t.Fatalf("%d of 16 subscriptions to one topic were created, want 1", created)
	}
	var owner string
	for _, rec := range must(a.ListSubscriptionBindings(ctx, tenant, "default")) {
		owner = rec.Name
	}
	// Its own subscription may be put again; another tenant has topics of
	// its own.
	check(t, b.PutSubscriptionBinding(ctx, binding(owner, "orders")))
	check(t, a.PutSubscriptionBinding(ctx, domain.Subscription{Tenant: newTenant(), Namespace: "default", Name: "sub", Topic: "orders", Enabled: true}))
	// Moving the subscription frees its old topic.
	check(t, a.PutSubscriptionBinding(ctx, binding(owner, "invoices")))
	check(t, b.PutSubscriptionBinding(ctx, binding("next", "orders")))
	if err := a.PutSubscriptionBinding(ctx, binding("late", "invoices")); !errors.Is(err, persistence.ErrExists) {
		t.Fatalf("a second subscription to the moved topic: err = %v", err)
	}
	// Deleting it frees the topic.
	check(t, b.DeleteSubscriptionBinding(ctx, tenant, "default", owner))
	check(t, a.PutSubscriptionBinding(ctx, binding("late", "invoices")))

	// A delete that stopped before it freed the topic leaves a claim without
	// its subscription. It holds for a while, the time a create takes, and
	// then no longer.
	check(t, a.PutSubscriptionBinding(ctx, binding("crashed", "refunds")))
	check(t, a.db.remove(ctx, subscriptions.row(tenant, "default", "crashed")))
	if err := b.PutSubscriptionBinding(ctx, binding("heir", "refunds")); !errors.Is(err, persistence.ErrExists) {
		t.Fatalf("a recent claim without its subscription: err = %v, want it to hold", err)
	}
	check(t, later(b, 2*topicClaimGrace).PutSubscriptionBinding(ctx, binding("heir", "refunds")))
}

func testSchedules(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	_, err := a.GetSchedule(ctx, tenant, "default", "s")
	wantNotFound(t, err)
	rec := domain.Schedule{
		Tenant: tenant, Namespace: "default", Name: "s", Kind: "cron", Cron: "*/5 * * * *", TZ: "America/Sao_Paulo", Enabled: true,
		OverlapPolicy: "skip", Ref: domain.Ref{Function: "pay", Alias: "prod"}, CreatedAtMS: 5,
	}
	check(t, a.PutSchedule(ctx, rec))
	if got := must(b.GetSchedule(ctx, tenant, "default", "s")); !reflect.DeepEqual(got, rec) {
		t.Fatalf("schedule = %+v, want %+v", got, rec)
	}
	// Putting it again changes it.
	rec.Enabled, rec.Cron = false, "0 * * * *"
	check(t, b.PutSchedule(ctx, rec))
	if got := must(a.GetSchedule(ctx, tenant, "default", "s")); got.Enabled || got.Cron != "0 * * * *" {
		t.Fatalf("schedule after the change = %+v", got)
	}
	// A schedule is found only under its own tenant, namespace and name.
	for _, miss := range [][3]string{{newTenant(), "default", "s"}, {tenant, "other", "s"}, {tenant, "default", "s2"}, {tenant, "default/s", ""}} {
		_, err := b.GetSchedule(ctx, miss[0], miss[1], miss[2])
		wantNotFound(t, err)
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
	if _, err := a.GetSchedule(ctx, tenant, "default", "s"); listed() != 0 || !errors.Is(err, persistence.ErrNotFound) {
		t.Fatalf("after the delete: %d listed, err = %v", listed(), err)
	}
	// Deleting what is not there says so.
	wantNotFound(t, a.DeleteSchedule(ctx, tenant, "default", "s"))
}

// A schedule is created where its name is free, and once: of creates of one
// name at once, one stores its schedule, and the others are told that the
// name is taken and change nothing. Deleting the schedule frees the name.
func testCreateSchedule(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	schedule := func(every int) domain.Schedule {
		return domain.Schedule{Tenant: tenant, Namespace: "default", Name: "s", EverySeconds: every, Enabled: true}
	}
	var mu sync.Mutex
	stored := 0
	created := race(t, 16, a, b, func(s *Store, i int) (bool, error) {
		err := s.CreateSchedule(ctx, schedule(i+1))
		if errors.Is(err, persistence.ErrExists) && codeOf(err) == cserrors.CSAlreadyExists {
			return false, nil
		}
		if err == nil {
			mu.Lock()
			stored = i + 1
			mu.Unlock()
		}
		return err == nil, err
	})
	if created != 1 {
		t.Fatalf("%d of 16 concurrent creates of one name succeeded, want 1", created)
	}
	if got := must(b.GetSchedule(ctx, tenant, "default", "s")); got.EverySeconds != stored {
		t.Fatalf("the schedule = %+v, want the one of the create that succeeded, every %d s", got, stored)
	}
	// A name is taken in its own tenant and namespace only.
	check(t, a.CreateSchedule(ctx, domain.Schedule{Tenant: newTenant(), Namespace: "default", Name: "s"}))
	check(t, a.CreateSchedule(ctx, domain.Schedule{Tenant: tenant, Namespace: "other", Name: "s"}))
	check(t, b.DeleteSchedule(ctx, tenant, "default", "s"))
	check(t, a.CreateSchedule(ctx, schedule(99)))
	if got := must(b.GetSchedule(ctx, tenant, "default", "s")); got.EverySeconds != 99 {
		t.Fatalf("the schedule created after the delete = %+v", got)
	}
}

// A schedule is replaced only while it is the one that was read, whatever
// its payload holds: of replaces of one read at once, one is stored, and a
// schedule that was written or deleted since stays as it is.
func testReplaceSchedule(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	schedule := func(every int) domain.Schedule {
		return domain.Schedule{
			Tenant: tenant, Namespace: "default", Name: "s", EverySeconds: every, Enabled: true, CreatedAtMS: 5, OverlapPolicy: "skip",
			Ref:     domain.Ref{Function: "pay", Alias: "prod"},
			Payload: map[string]any{"n": 3, "half": 1.5, "list": []any{"a", true, nil}, "nested": map[string]any{"k": "v"}},
		}
	}
	wantNotFound(t, a.ReplaceSchedule(ctx, schedule(1), schedule(2)))
	_, err := b.GetSchedule(ctx, tenant, "default", "s")
	wantNotFound(t, err)

	check(t, a.CreateSchedule(ctx, schedule(1)))
	read := must(b.GetSchedule(ctx, tenant, "default", "s"))
	replaced := race(t, 16, a, b, func(s *Store, i int) (bool, error) {
		err := s.ReplaceSchedule(ctx, read, schedule(100+i))
		if errors.Is(err, persistence.ErrNotFound) && codeOf(err) == cserrors.CSNotFound {
			return false, nil
		}
		return err == nil, err
	})
	if replaced != 1 {
		t.Fatalf("%d of 16 concurrent replaces of one read succeeded, want 1", replaced)
	}
	stored := must(a.GetSchedule(ctx, tenant, "default", "s"))
	if stored.EverySeconds < 100 || stored.CreatedAtMS != 5 {
		t.Fatalf("the schedule after the replaces = %+v", stored)
	}
	// What was read before the replace is no longer what is stored.
	wantNotFound(t, b.ReplaceSchedule(ctx, read, schedule(2)))
	if got := must(a.GetSchedule(ctx, tenant, "default", "s")); !reflect.DeepEqual(got, stored) {
		t.Fatalf("a replace of a stale read stored %+v", got)
	}
	// The schedule as it reads now is replaced, once.
	check(t, b.ReplaceSchedule(ctx, stored, schedule(3)))
	wantNotFound(t, a.ReplaceSchedule(ctx, stored, schedule(4)))

	// The delete wins over a replace that read the schedule before it, also
	// when a schedule of the name is created again in between.
	read = must(a.GetSchedule(ctx, tenant, "default", "s"))
	check(t, b.DeleteSchedule(ctx, tenant, "default", "s"))
	wantNotFound(t, a.ReplaceSchedule(ctx, read, schedule(5)))
	_, err = b.GetSchedule(ctx, tenant, "default", "s")
	wantNotFound(t, err)
	again := schedule(6)
	again.CreatedAtMS = 9
	check(t, b.CreateSchedule(ctx, again))
	wantNotFound(t, a.ReplaceSchedule(ctx, read, schedule(7)))
	if got := must(a.GetSchedule(ctx, tenant, "default", "s")); got.EverySeconds != 6 || got.CreatedAtMS != 9 {
		t.Fatalf("a replace of a read from before the delete stored %+v", got)
	}
}

// A tick marks its schedule as running, so that the next tick can tell that
// the one before it is not over. A tick that codeQ delivers again finds its
// own mark and goes on.
func testScheduleRuns(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	begin := func(s *Store, name, holder string) bool {
		t.Helper()
		return must(s.BeginScheduleRun(ctx, tenant, "default", name, holder, time.Minute))
	}
	began := race(t, 16, a, b, func(s *Store, i int) (bool, error) {
		return s.BeginScheduleRun(ctx, tenant, "default", "raced", fmt.Sprint("tick-", i), time.Minute)
	})
	if began != 1 {
		t.Fatalf("%d of 16 ticks run the schedule at once, want 1", began)
	}

	if !begin(a, "s", "tick-1") {
		t.Fatal("a schedule that does not run was refused")
	}
	if begin(b, "s", "tick-2") {
		t.Fatal("two ticks run the schedule")
	}
	// The mark is of one schedule only.
	if !begin(b, "s2", "tick-2") || !must(b.BeginScheduleRun(ctx, newTenant(), "default", "s", "tick-2", time.Minute)) || !must(b.BeginScheduleRun(ctx, tenant, "other", "s", "tick-2", time.Minute)) {
		t.Fatal("the mark of one schedule holds back another")
	}
	if !begin(later(b, 50*time.Second), "s", "tick-1") {
		t.Fatal("the tick that runs the schedule could not go on")
	}
	if begin(later(b, 70*time.Second), "s", "tick-2") {
		t.Fatal("a renewed mark was taken")
	}
	// A tick that died leaves its mark, which stops counting after its time.
	if !begin(later(b, 111*time.Second), "s", "tick-2") {
		t.Fatal("an expired mark holds the schedule back")
	}
	if begin(later(a, 112*time.Second), "s", "tick-1") {
		t.Fatal("the tick whose mark expired still runs the schedule")
	}

	// The tick whose mark expired ends at last. The mark is no longer its
	// own, and stays.
	check(t, a.EndScheduleRun(ctx, tenant, "default", "s", "tick-1"))
	if begin(b, "s", "tick-3") {
		t.Fatal("a tick that ended late took away the mark of the one running now")
	}
	check(t, b.EndScheduleRun(ctx, tenant, "default", "s", "tick-2"))
	if !begin(a, "s", "tick-3") {
		t.Fatal("the schedule is still marked after its run ended")
	}
	// Ending a run that is not marked is no error, and marks nothing.
	check(t, a.EndScheduleRun(ctx, tenant, "default", "never", "tick-3"))
	if !begin(b, "never", "tick-3") {
		t.Fatal("ending a run that never began marked the schedule")
	}

	// A schedule deleted while it runs and created again starts unmarked.
	check(t, a.PutSchedule(ctx, domain.Schedule{Tenant: tenant, Namespace: "default", Name: "s", EverySeconds: 60, Enabled: true}))
	if begin(a, "s", "tick-4") {
		t.Fatal("two ticks run the schedule")
	}
	check(t, b.DeleteSchedule(ctx, tenant, "default", "s"))
	if !begin(a, "s", "tick-4") {
		t.Fatal("the mark outlived its schedule")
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
	for _, f := range [][3]string{victim, attacker} {
		// The victim's names are fixed, so an earlier run may have created it.
		if err := a.CreateFunction(ctx, domain.Function{Tenant: f[0], Namespace: f[1], Name: f[2]}); err != nil && !errors.Is(err, persistence.ErrExists) {
			t.Fatal(err)
		}
	}
	check(t, a.SetAlias(ctx, victim[0], victim[1], victim[2], domain.Incarnation{}, "prod", 1))
	check(t, b.SetAlias(ctx, attacker[0], attacker[1], attacker[2], domain.Incarnation{}, "prod", 999))
	check(t, b.SetAlias(ctx, attacker[0], attacker[1], attacker[2], domain.Incarnation{}, "evil", 999))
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
	return [3]string{parts[1], parts[2], parts[3]}, len(parts) == 4 && domain.ValidateNamespace(parts[2]) == nil && domain.ValidateFunction(parts[3]) == nil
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

// Of the requests with one key that start at once, from any process, one
// runs. Its run holds the key until it answers, gives the key up, or its hold
// ends because its process stopped.
func testIdempotentRuns(t *testing.T, a, b *Store) {
	ctx, key := context.Background(), newTenant()
	var runner string
	ran := race(t, 12, a, b, func(s *Store, i int) (bool, error) {
		got, err := s.Idempotency().Start(ctx, key, "act", "body", time.Hour, time.Minute)
		if err == nil && (got.Record.ActivationID != "act" || got.Record.Terminal || !got.Record.Running(time.Now())) {
			err = fmt.Errorf("record = %+v", got.Record)
		}
		if got.Run {
			runner = got.Record.Runner
		}
		return got.Run, err
	})
	if ran != 1 {
		t.Fatalf("%d of 12 requests run, want 1", ran)
	}
	if _, err := b.Idempotency().Start(ctx, key, "act", "other body", time.Hour, time.Minute); !errors.Is(err, idempotency.ErrConflict) {
		t.Fatalf("another body: err = %v", err)
	}
	start := func(s *Store) idempotency.Started {
		t.Helper()
		got, err := s.Idempotency().Start(ctx, key, "act", "body", time.Hour, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	check(t, b.Idempotency().Release(ctx, key, "another run"))
	if got := start(a); got.Run {
		t.Fatal("a request ran after another run released a key it did not hold")
	}
	check(t, b.Idempotency().Release(ctx, key, runner))
	second := start(b)
	if !second.Run || second.Record.Runner == runner {
		t.Fatalf("after the release: %+v", second)
	}

	// The process of the second run stops: its hold ends, and then the key
	// goes to the next request, once.
	if got := start(later(a, 50*time.Second)); got.Run {
		t.Fatal("a request ran while the hold lasted")
	}
	third := race(t, 6, later(a, 70*time.Second), later(b, 70*time.Second), func(s *Store, _ int) (bool, error) {
		got, err := s.Idempotency().Start(ctx, key, "act", "body", time.Hour, time.Minute)
		return got.Run, err
	})
	if third != 1 {
		t.Fatalf("%d of 6 requests ran after the hold ended, want 1", third)
	}

	check(t, a.Idempotency().Commit(ctx, key, "body", []byte("answer"), ""))
	if got := start(later(b, 3*time.Minute)); got.Run || !got.Record.Terminal || string(got.Record.Result) != "answer" {
		t.Fatalf("after the answer: %+v", got)
	}
	// A key that is held lives at least as long as its hold.
	short := newTenant()
	if got, err := a.Idempotency().Start(ctx, short, "act", "body", time.Second, time.Minute); err != nil || !got.Run {
		t.Fatalf("a key with a short life: %+v, %v", got, err)
	}
	if got, err := later(b, 30*time.Second).Idempotency().Start(ctx, short, "act", "body", time.Second, time.Minute); err != nil || got.Run {
		t.Fatalf("a held key outlived by its hold: %+v, %v", got, err)
	}
}

func testTenantRecords(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	_, err := a.GetEgressPolicy(ctx, tenant)
	wantNotFound(t, err)
	check(t, a.PutEgressPolicy(ctx, tenant, domain.EgressPolicy{AllowedHosts: []string{"example.com"}, DefaultDeny: true}))
	if got := must(b.GetEgressPolicy(ctx, tenant)); !got.DefaultDeny || len(got.AllowedHosts) != 1 || got.UpdatedAtMS == 0 {
		t.Fatalf("policy = %+v", got)
	}
	_, err = a.GetSigningKey(ctx, tenant)
	wantNotFound(t, err)
	check(t, a.PutSigningKey(ctx, tenant, domain.SigningKey{KID: "k1", PublicKey: []byte{1, 2}}))
	if got := must(b.GetSigningKey(ctx, tenant)); got.KID != "k1" || !bytes.Equal(got.PublicKey, []byte{1, 2}) {
		t.Fatalf("key = %+v", got)
	}
}

// A rotation makes a new key active, and every key the tenant had stays
// readable by its id, for the versions it signed.
func testSigningKeyHistory(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	_, err := a.GetSigningKeyByKID(ctx, tenant, "k0")
	wantNotFound(t, err)
	// A key stored before the history was kept is only in the active slot.
	check(t, a.putJSON(ctx, "signing key", tenantPartition(tenant).row(signingKeyRow), domain.SigningKey{KID: "k0", PublicKey: []byte{0}}))
	if got := must(b.GetSigningKeyByKID(ctx, tenant, "k0")); got.KID != "k0" {
		t.Fatalf("key k0 = %+v", got)
	}
	check(t, a.PutSigningKey(ctx, tenant, domain.SigningKey{KID: "k1", PublicKey: []byte{1}}))
	check(t, a.PutSigningKey(ctx, tenant, domain.SigningKey{KID: "k2", PublicKey: []byte{2}}))
	if got := must(b.GetSigningKey(ctx, tenant)); got.KID != "k2" {
		t.Fatalf("active key = %+v, want k2", got)
	}
	for kid, public := range map[string]byte{"k0": 0, "k1": 1, "k2": 2} {
		if got := must(b.GetSigningKeyByKID(ctx, tenant, kid)); got.KID != kid || !bytes.Equal(got.PublicKey, []byte{public}) {
			t.Fatalf("key %s = %+v", kid, got)
		}
	}
	_, err = b.GetSigningKeyByKID(ctx, tenant, "k3")
	wantNotFound(t, err)
	_, err = b.GetSigningKeyByKID(ctx, newTenant(), "k1")
	wantNotFound(t, err)
}

// testLargestOutput stores what an invocation may leave behind at most: with
// the highest limits a configuration can set, and control characters, which
// take six bytes each in JSON. That is more than CefasDB takes in one message.
func testLargestOutput(t *testing.T, cfg config.Config) {
	ctx, tenant := context.Background(), newTenant()
	cfg.CSInvokerPool.Limits.MaxLogBytes = maxLogLimit
	cfg.CSInvokerPool.Limits.MaxResultBytes = maxResultLimit
	s := openStore(t, cfg)
	result := &domain.FunctionResponse{StatusCode: 200, Body: strings.Repeat("\x01", maxResultLimit)}
	lines := make([]string, 3000)
	for i := range lines {
		lines[i] = strings.Repeat("\x02", maxLogLimit/len(lines))
	}
	// Recorded when it started, as queued work is.
	check(t, wantTrue(s.StartActivation(ctx, running(tenant, "a1"), time.Hour)))
	rec := running(tenant, "a1")
	rec.Status, rec.Result = "success", result
	check(t, wantTrue(s.CompleteActivation(ctx, rec, time.Hour)))
	check(t, s.SaveActivationLogs(ctx, rec, lines, time.Hour))
	// Recorded in one call when it was over, as work whose caller waits is.
	rec.ActivationID = "a2"
	check(t, s.RecordActivation(ctx, rec, lines, time.Hour))
	for _, id := range []string{"a1", "a2"} {
		if got := must(s.GetActivation(ctx, tenant, id)); got.Status != "success" || got.ResultTruncated || got.Result.Body != result.Body {
			t.Fatalf("the recorded result of %s has %d bytes, truncated = %v", id, len(got.Result.Body), got.ResultTruncated)
		}
		if page := must(s.ListLogs(ctx, tenant, id, 2900, 500)); len(page.Lines) != 100 || page.Lines[99] != lines[2999] || page.Truncated {
			t.Fatalf("the last page of %s has %d lines, truncated = %v", id, len(page.Lines), page.Truncated)
		}
	}
}
