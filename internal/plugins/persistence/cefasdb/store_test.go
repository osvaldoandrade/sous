package cefasdb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
)

func openStore(t *testing.T, cfg config.Config) *Store {
	t.Helper()
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestStore(t *testing.T) {
	server := cefastest.Start(t)
	runSuite(t, func(t *testing.T) *Store { return openStore(t, server.Config()) })
}

func TestLargestOutput(t *testing.T) { testLargestOutput(t, cefastest.Start(t).Config()) }

// The services of a new installation start together, and each may be the one
// that creates the tables.
func TestTablesAreCreatedOnceByConcurrentServices(t *testing.T) {
	server := cefastest.Start(t)
	a, b := openStore(t, server.Config()), openStore(t, server.Config())
	race(t, 16, a, b, func(s *Store, _ int) (bool, error) { return true, s.Ping(context.Background()) })
	if n := server.Calls("CreateTable"); n < 3 || n > 6 {
		t.Fatalf("%d tables were requested by two services", n)
	}
	if n := server.Calls("DescribeTable"); n > 12 {
		t.Fatalf("%d descriptions were requested, want them cached", n)
	}
}

func TestForeignTableIsRefused(t *testing.T) {
	server := cefastest.Start(t)
	s := openStore(t, server.Config())
	if err := s.db.ensureTable(context.Background(), "sous_kv"); err != nil {
		t.Fatal(err)
	}
	other := openStore(t, server.Config())
	server.SetTTLAttribute("sous_kv", "expires")
	if err := other.Ping(context.Background()); codeOf(err) != cserrors.CSStorageUnavailable || !strings.Contains(err.Error(), "sous_kv was not created by Sous") {
		t.Fatalf("err = %v", err)
	}
}

// Every write whose answer gets lost has happened. Repeating it must not turn
// a success into a failure, nor do the work twice.
func TestLostAnswersAreResolved(t *testing.T) {
	ctx := context.Background()
	for name, step := range map[string]func(s *Store, tenant string) error{
		"create a function": func(s *Store, tenant string) error {
			return s.CreateFunction(ctx, domain.Function{Tenant: tenant, Namespace: "default", Name: "pay"})
		},
		"delete a function": func(s *Store, tenant string) error {
			return s.SoftDeleteFunction(ctx, tenant, "default", "existing", 1)
		},
		"purge a function": func(s *Store, tenant string) error {
			if err := s.SoftDeleteFunction(ctx, tenant, "default", "existing", 1); err != nil {
				return err
			}
			if err := s.PurgeFunction(ctx, tenant, "default", "existing"); err != nil {
				return err
			}
			return s.CreateFunction(ctx, domain.Function{Tenant: tenant, Namespace: "default", Name: "existing"})
		},
		"reserve a version": func(s *Store, tenant string) error {
			n, err := s.ReserveVersion(ctx, tenant, "default", "pay", "d1")
			if err == nil && n != 1 {
				return fmt.Errorf("version %d was reserved, want 1", n)
			}
			return err
		},
		"publish": func(s *Store, tenant string) error {
			if err := s.CreateFunction(ctx, pay(tenant)); err != nil {
				return err
			}
			return s.PublishVersion(ctx, publication(tenant, "d1", 1, []byte("code"), "prod"))
		},
		"start an activation": func(s *Store, tenant string) error {
			return wantTrue(s.StartActivation(ctx, running(tenant, "a1"), time.Hour))
		},
		"complete an activation": func(s *Store, tenant string) error {
			rec := running(tenant, "existing")
			rec.Status = "success"
			return wantTrue(s.CompleteActivation(ctx, rec, time.Hour))
		},
		"take a lease": func(s *Store, tenant string) error {
			return wantTrue(s.AcquireLease(ctx, tenant, "me", time.Minute))
		},
		"reserve an idempotency key": func(s *Store, tenant string) error {
			got, err := s.Idempotency().Reserve(ctx, tenant, "act", "body", time.Hour)
			return wantTrue(got.Created, err)
		},
		"start a request with an idempotency key": func(s *Store, tenant string) error {
			got, err := s.Idempotency().Start(ctx, tenant, "act", "body", time.Hour, time.Minute)
			return wantTrue(got.Run, err)
		},
		"record an activation": func(s *Store, tenant string) error {
			if err := s.RecordActivation(ctx, finished(tenant, "a2"), []string{"x"}, time.Hour); err != nil {
				return err
			}
			terminal, _, err := s.IsActivationTerminal(ctx, tenant, "a2")
			if err == nil && !terminal {
				return errors.New("the recorded activation is not finished")
			}
			return err
		},
		"save the log of an activation": func(s *Store, tenant string) error {
			if err := s.SaveActivationLogs(ctx, finished(tenant, "existing"), []string{"x"}, time.Hour); err != nil {
				return err
			}
			page, err := s.ListLogs(ctx, tenant, "existing", 0, 10)
			if err == nil && len(page.Lines) != 1 {
				return fmt.Errorf("the log has %d lines, want 1", len(page.Lines))
			}
			return err
		},
		"begin a schedule run": func(s *Store, tenant string) error {
			return wantTrue(s.BeginScheduleRun(ctx, tenant, "default", "s", "me", time.Minute))
		},
		"end a schedule run": func(s *Store, tenant string) error {
			if err := s.EndScheduleRun(ctx, tenant, "default", "running", "other"); err != nil {
				return err
			}
			return wantTrue(s.BeginScheduleRun(ctx, tenant, "default", "running", "me", time.Minute))
		},
		"delete a schedule": func(s *Store, tenant string) error {
			if err := s.DeleteSchedule(ctx, tenant, "default", "running"); err != nil {
				return err
			}
			return wantTrue(s.BeginScheduleRun(ctx, tenant, "default", "running", "me", time.Minute))
		},
		"delete a key": func(s *Store, tenant string) error { return s.KVDel(ctx, tenant, "k") },
	} {
		t.Run(name, func(t *testing.T) {
			server := cefastest.Start(t)
			s, tenant := openStore(t, server.Config()), newTenant()
			check(t, s.CreateFunction(ctx, domain.Function{Tenant: tenant, Namespace: "default", Name: "existing"}))
			check(t, wantTrue(s.StartActivation(ctx, running(tenant, "existing"), time.Hour)))
			check(t, s.PutSchedule(ctx, domain.Schedule{Tenant: tenant, Namespace: "default", Name: "running"}))
			check(t, wantTrue(s.BeginScheduleRun(ctx, tenant, "default", "running", "other", time.Minute)))
			// Every other write loses its answer.
			var writes atomic.Int64
			server.Inject(func(method string) cefastest.Fault {
				if (method == "PutItem" || method == "BatchWriteItem") && writes.Add(1)%2 == 1 {
					return cefastest.LoseAnswer
				}
				return cefastest.None
			})
			check(t, step(s, tenant))
			if writes.Load() < 2 {
				t.Fatal("no answer was lost")
			}
		})
	}
}

// An attempt that went unanswered may also have done nothing. What another
// process holds must then not be taken for the result of the repeated write.
func TestRefusalAfterAnUnansweredAttempt(t *testing.T) {
	ctx := context.Background()
	server := cefastest.Start(t)
	s := openStore(t, server.Config())
	check(t, wantTrue(s.AcquireLease(ctx, "l", "other", time.Minute)))
	var first atomic.Bool
	server.Inject(func(method string) cefastest.Fault {
		if method == "PutItem" && first.CompareAndSwap(false, true) {
			return cefastest.Refuse
		}
		return cefastest.None
	})
	if held := must(s.AcquireLease(ctx, "l", "me", time.Minute)); held || !first.Load() {
		t.Fatalf("held = %v, an attempt went unanswered = %v", held, first.Load())
	}
	// The same holds for the mark of a schedule that another tick runs.
	check(t, wantTrue(s.BeginScheduleRun(ctx, "acme", "default", "s", "other", time.Minute)))
	first.Store(false)
	if began := must(s.BeginScheduleRun(ctx, "acme", "default", "s", "me", time.Minute)); began || !first.Load() {
		t.Fatalf("began = %v, an attempt went unanswered = %v", began, first.Load())
	}
}

// Only a condition that does not hold means "somebody else was first".
func TestMisroutedWriteIsAnError(t *testing.T) {
	ctx := context.Background()
	server := cefastest.Start(t)
	s := openStore(t, server.Config())
	check(t, s.Ping(ctx))
	server.Inject(func(string) cefastest.Fault { return cefastest.Misroute })
	if started, err := s.StartActivation(ctx, running("acme", "a1"), time.Hour); started || codeOf(err) != cserrors.CSStorageWriteFailed {
		t.Fatalf("started = %v, err = %v", started, err)
	}
	// A tick must not take it for another tick that runs its schedule.
	if began, err := s.BeginScheduleRun(ctx, "acme", "default", "s", "me", time.Minute); began || codeOf(err) != cserrors.CSStorageWriteFailed {
		t.Fatalf("began = %v, err = %v", began, err)
	}
}

// What an invocation leaves behind when it is over fits one message of
// CefasDB at the default limits, so it appears at once or not at all.
func TestActivationOutputIsOneWrite(t *testing.T) {
	ctx := context.Background()
	server := cefastest.Start(t)
	s := openStore(t, server.Config())
	check(t, s.Ping(ctx))
	writes := func() (batches, puts int) { return server.Calls("BatchWriteItem"), server.Calls("PutItem") }
	lines := []string{strings.Repeat("x", s.limits.MaxLogBytes/2), strings.Repeat("y", s.limits.MaxLogBytes/2)}
	rec := finished("acme", "a1")
	rec.Result = &domain.FunctionResponse{StatusCode: 200, Body: strings.Repeat("\x01", s.limits.MaxResultBytes)}

	batches, puts := writes()
	check(t, s.RecordActivation(ctx, rec, lines, time.Hour))
	if b, p := writes(); b-batches != 1 || p != puts {
		t.Fatalf("recording an activation took %d batches and %d single writes, want one batch", b-batches, p-puts)
	}
	batches, puts = writes()
	check(t, s.SaveActivationLogs(ctx, finished("acme", "a2"), lines, time.Hour))
	if b, p := writes(); b-batches != 1 || p != puts {
		t.Fatalf("saving a log took %d batches and %d single writes, want one batch", b-batches, p-puts)
	}

	// A write that CefasDB never took leaves no trace of the activation.
	server.Inject(func(method string) cefastest.Fault {
		if method == "BatchWriteItem" {
			return cefastest.Refuse
		}
		return cefastest.None
	})
	rec.ActivationID = "a3"
	if err := s.RecordActivation(ctx, rec, lines, time.Hour); codeOf(err) != cserrors.CSStorageUnavailable {
		t.Fatalf("recording during an outage: err = %v", err)
	}
	server.Inject(nil)
	_, err := s.GetActivation(ctx, "acme", "a3")
	wantNotFound(t, err)
	if page := must(s.ListLogs(ctx, "acme", "a3", 0, 10)); len(page.Lines) != 0 {
		t.Fatalf("an activation that was not recorded has %d log lines", len(page.Lines))
	}
}

func wantTrue(ok bool, err error) error {
	if err == nil && !ok {
		return errors.New("the call reported false")
	}
	return err
}

// A process that publishes can stop after any of its writes. Whatever it left
// behind, a reader sees no version or a complete one, and repeating the publish
// finishes it.
func TestPublishInterruptedAtEveryWrite(t *testing.T) {
	ctx := context.Background()
	bundle := make([]byte, 2*chunkBytes+1)
	for stop := int64(0); ; stop++ {
		server := cefastest.Start(t)
		s, tenant := openStore(t, server.Config()), newTenant()
		check(t, s.Ping(ctx))
		check(t, s.CreateFunction(ctx, pay(tenant)))
		publish := func() (int64, error) {
			n, err := s.ReserveVersion(ctx, tenant, "default", "pay", "d1")
			if err != nil {
				return 0, err
			}
			return n, s.PublishVersion(ctx, publication(tenant, "d1", n, bundle, "prod"))
		}
		var writes atomic.Int64
		server.Inject(func(method string) cefastest.Fault {
			if method == "PutItem" && writes.Add(1) > stop {
				return cefastest.Refuse
			}
			return cefastest.None
		})
		_, failure := publish()
		server.Inject(nil)

		latest, err := s.GetLatestVersion(ctx, tenant, "default", "pay")
		if err == nil {
			if got := must(s.GetBundle(ctx, tenant, "default", "pay", latest.SHA256)); len(got) != len(bundle) {
				t.Fatalf("after %d writes the version has a bundle of %d bytes", stop, len(got))
			}
			must(s.GetSBOM(ctx, tenant, "default", "pay", latest.Version))
		} else {
			wantNotFound(t, err)
			_, err := s.GetAlias(ctx, tenant, "default", "pay", "prod")
			wantNotFound(t, err)
		}

		// Stopped between taking a number and binding it to the draft, the
		// number is lost. At any other point the publish keeps it.
		want := int64(1)
		if stop == 1 {
			want = 2
		}
		n, err := publish()
		if err != nil || n != want {
			t.Fatalf("repeated after %d writes: version %d, err = %v, want version %d", stop, n, err, want)
		}
		if v := must(s.ResolveVersion(ctx, tenant, "default", "pay", "prod", 0)); v != want {
			t.Fatalf("repeated after %d writes: prod = %d", stop, v)
		}
		if failure == nil {
			// Sequence, publication, 3 bundle rows, SBOM, the version
			// staged, the alias staged, the version confirmed, latest, the
			// alias moved.
			if stop != 11 {
				t.Fatalf("a publish took %d writes, want 11", stop)
			}
			return
		}
		if codeOf(failure) != cserrors.CSStorageUnavailable {
			t.Fatalf("failure after %d writes = %v", stop, failure)
		}
	}
}

func TestOutagesAreRetriedAndThenReported(t *testing.T) {
	ctx := context.Background()
	server := cefastest.Start(t)
	s := openStore(t, server.Config())
	check(t, s.Ping(ctx))
	var left atomic.Int64
	server.Inject(func(string) cefastest.Fault {
		if left.Add(-1) >= 0 {
			return cefastest.Refuse
		}
		return cefastest.None
	})
	left.Store(callAttempts - 1)
	check(t, s.KVSet(ctx, "acme", "k", "v", 0))
	left.Store(callAttempts - 1)
	if got := must(s.ListAliases(ctx, "acme", "default", "pay")); len(got) != 0 {
		t.Fatalf("aliases = %v", got)
	}
	left.Store(1 << 30)
	for what, err := range map[string]error{
		"read": errorOf(s.KVGet(ctx, "acme", "k")), "write": s.KVSet(ctx, "acme", "k", "v", 0),
		"list": errorOf(s.ListAllSchedules(ctx)), "delete": s.KVDel(ctx, "acme", "k"), "ping": s.Ping(ctx),
		"record an activation": s.RecordActivation(ctx, finished("acme", "a1"), []string{"x"}, time.Hour),
		"read a schedule":      errorOf(s.GetSchedule(ctx, "acme", "default", "s")),
		"begin a schedule run": errorOf(s.BeginScheduleRun(ctx, "acme", "default", "s", "me", time.Minute)),
	} {
		if codeOf(err) != cserrors.CSStorageUnavailable {
			t.Errorf("%s during an outage: err = %v", what, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	start := time.Now()
	if err := s.KVSet(canceled, "acme", "k", "v", 0); codeOf(err) != cserrors.CSStorageUnavailable || time.Since(start) > time.Second {
		t.Fatalf("a canceled call took %v and returned %v", time.Since(start), err)
	}
}

func TestRefusedCredential(t *testing.T) {
	server := cefastest.Start(t)
	server.RejectTokens(true)
	s := openStore(t, server.Config())
	err := s.Ping(context.Background())
	if codeOf(err) != cserrors.CSStorageUnavailable || !strings.Contains(err.Error(), "refused the credential") {
		t.Fatalf("err = %v", err)
	}
	// Tikti limits how often a key is used, so a fresh token that is refused
	// is not replaced.
	if n := server.TokenRequests(); n != 1 {
		t.Fatalf("%d tokens were requested, want 1", n)
	}
	// CefasDB accepts the installation again, for example after its Tikti
	// configuration was fixed.
	server.RejectTokens(false)
	check(t, s.Ping(context.Background()))
}

// A row that cannot be decoded does not hide the others.
func TestUnreadableRecordIsSkippedInLists(t *testing.T) {
	ctx := context.Background()
	s := openStore(t, cefastest.Start(t).Config())
	check(t, s.PutSchedule(ctx, domain.Schedule{Tenant: "acme", Namespace: "default", Name: "good"}))
	must(s.db.put(ctx, row{key: schedules.row("acme", "default", "bad"), doc: []byte("{")}, condition{}))
	if got := must(s.ListAllSchedules(ctx)); len(got) != 1 || got[0].Name != "good" {
		t.Fatalf("schedules = %+v", got)
	}
}

func TestMissingChunkIsNoticed(t *testing.T) {
	ctx := context.Background()
	s := openStore(t, cefastest.Start(t).Config())
	check(t, s.CreateFunction(ctx, pay("acme")))
	check(t, s.PublishVersion(ctx, publication("acme", "d1", 1, make([]byte, 2*chunkBytes), "")))
	sha := must(s.GetVersion(ctx, "acme", "default", "pay", 1)).SHA256
	check(t, s.db.remove(ctx, functionPartition("acme", "default", "pay").row(bundleRow, sha, number(1))))
	if _, err := s.GetBundle(ctx, "acme", "default", "pay", sha); codeOf(err) != cserrors.CSStorageReadFailed || !strings.Contains(err.Error(), "1 of 2 parts") {
		t.Fatalf("err = %v", err)
	}
}

// Different identities never share a key, whatever characters they hold, and a
// key is always printable ASCII that starts with its partition.
func TestSortKeysNeverMeet(t *testing.T) {
	parts := []string{"", "a", "b", "/", "|", "%", "%2F", "a/b", "a|b", "\x00", "\xff", "é", " "}
	seen := map[string]string{}
	for _, x := range parts {
		for _, y := range parts {
			for shape, key := range map[string]rowKey{
				"function":  functionPartition("tenant", x, y).row(functionRow),
				"alias":     functionPartition("tenant", x, "f").row(aliasRow, y),
				"namespace": functionPartition(x, y, "f").row(functionRow),
				"kv":        kvKey(x, y),
			} {
				identity := fmt.Sprintf("%s of %q and %q", shape, x, y)
				full := tableNames[key.table] + " " + key.sort
				if other, ok := seen[full]; ok {
					t.Fatalf("%s and %s share the key %q", identity, other, full)
				}
				seen[full] = identity
				if !strings.HasPrefix(key.sort, key.name+separator) {
					t.Fatalf("the sort key %q does not start with its partition %q", key.sort, key.name)
				}
				if strings.ContainsFunc(key.sort, func(r rune) bool { return r <= ' ' || r >= 0x7f }) {
					t.Fatalf("the sort key %q is not printable ASCII", key.sort)
				}
			}
		}
	}
}

func TestOpenValidatesTheConfiguration(t *testing.T) {
	valid := cefastest.Start(t).Config()
	for name, tc := range map[string]struct {
		change func(*config.Config)
		want   string
	}{
		"address":         {func(c *config.Config) { c.Plugins.Persistence.CefasDB.Addr = " " }, "addr is required"},
		"token endpoint":  {func(c *config.Config) { c.Plugins.Persistence.CefasDB.TokenURL = "" }, "token_url is required"},
		"credential":      {func(c *config.Config) { c.Plugins.Persistence.CefasDB.Credential = "" }, "credential"},
		"credential file": {func(c *config.Config) { c.Plugins.Persistence.CefasDB.CredentialFile = "/none" }, "not both"},
		"table prefix":    {func(c *config.Config) { c.Plugins.Persistence.CefasDB.TablePrefix = "a:b" }, "table_prefix"},
		"result limit":    {func(c *config.Config) { c.CSInvokerPool.Limits.MaxResultBytes = maxResultLimit + 1 }, "max_result_bytes"},
		"log limit":       {func(c *config.Config) { c.CSInvokerPool.Limits.MaxLogBytes = maxLogLimit + 1 }, "max_log_bytes"},
		"CA without TLS":  {func(c *config.Config) { c.Plugins.Persistence.CefasDB.TLS.CAFile = "/none" }, "tls.enabled"},
		"missing CA": {func(c *config.Config) {
			c.Plugins.Persistence.CefasDB.TLS.Enabled = true
			c.Plugins.Persistence.CefasDB.TLS.CAFile = "/none"
		}, "ca_file"},
	} {
		cfg := valid
		tc.change(&cfg)
		if s, err := NewFromConfig(cfg); err == nil || s != nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
	}
	s, err := NewFromConfig(valid)
	check(t, err)
	check(t, s.Close())
}
