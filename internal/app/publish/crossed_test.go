package publish

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// memoryStore is the storage of the functions of one namespace and of what
// they publish, in memory, as persistence.Provider states it: versions,
// aliases and drafts are kept by the name of their function and go with its
// purge, the numbers of a name go on across a delete, and the version and the
// alias move of a publication land only on the function it names, live. A
// function of before, when one is set for a method, or for "the alias move"
// of a publication, runs once before it, as a request that crosses the
// publish there. The function has no triggers.
type memoryStore struct {
	functions.Store

	records  map[string]domain.Function
	drafts   map[string]map[string]domain.Draft
	reserved map[string]map[string]int64
	sequence map[string]int64
	versions map[string]map[int64]domain.Version
	aliases  map[string]map[string]int64
	before   map[string]func()
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		records: map[string]domain.Function{}, drafts: map[string]map[string]domain.Draft{},
		reserved: map[string]map[string]int64{}, sequence: map[string]int64{},
		versions: map[string]map[int64]domain.Version{}, aliases: map[string]map[string]int64{},
		before: map[string]func(){},
	}
}

// cross runs, once, what crosses the step.
func (m *memoryStore) cross(step string) {
	if crossing := m.before[step]; crossing != nil {
		delete(m.before, step)
		crossing()
	}
}

// is reports whether function is the one of names, and live.
func (m *memoryStore) is(function string, of domain.Incarnation) bool {
	rec, ok := m.records[function]
	return ok && rec.DeletedAtMS == nil && rec.Incarnation() == of
}

// names reports whether the function of p is the one p names, and live.
func (m *memoryStore) names(p Publication) bool { return m.is(p.Function, p.Incarnation) }

func (m *memoryStore) CreateFunction(_ context.Context, rec domain.Function) error {
	if _, ok := m.records[rec.Name]; ok {
		return domain.Exists("function already exists")
	}
	m.records[rec.Name] = rec
	return nil
}

func (m *memoryStore) GetFunction(_ context.Context, _, _, function string) (domain.Function, error) {
	rec, ok := m.records[function]
	if !ok {
		return domain.Function{}, domain.NotFound("function")
	}
	return rec, nil
}

func (m *memoryStore) SoftDeleteFunction(_ context.Context, _, _, function string, deletedAtMS int64) error {
	rec, ok := m.records[function]
	if !ok {
		return domain.NotFound("function")
	}
	if rec.DeletedAtMS == nil {
		rec.DeletedAtMS = &deletedAtMS
		m.records[function] = rec
	}
	return nil
}

func (m *memoryStore) PurgeFunction(_ context.Context, _, _, function string) error {
	delete(m.records, function)
	delete(m.drafts, function)
	delete(m.reserved, function)
	delete(m.versions, function)
	delete(m.aliases, function)
	return nil
}

func (m *memoryStore) ListAllSchedules(context.Context) ([]domain.Schedule, error) { return nil, nil }

func (m *memoryStore) ListSubscriptionBindings(context.Context, string, string) ([]domain.Subscription, error) {
	return nil, nil
}

func (m *memoryStore) ListAllWorkerBindings(context.Context) ([]domain.WorkerBinding, error) {
	return nil, nil
}

func (m *memoryStore) PutDraft(_ context.Context, _, _, function string, of domain.Incarnation, draft domain.Draft, _ time.Duration) error {
	if !m.is(function, of) {
		return domain.NotFound("function")
	}
	if m.drafts[function] == nil {
		m.drafts[function] = map[string]domain.Draft{}
	}
	m.drafts[function][draft.DraftID] = draft
	return nil
}

func (m *memoryStore) GetDraft(_ context.Context, _, _, function, draftID string) (domain.Draft, error) {
	draft, ok := m.drafts[function][draftID]
	if !ok {
		return domain.Draft{}, domain.NotFound("draft")
	}
	return draft, nil
}

func (m *memoryStore) MarkDraftConsumed(_ context.Context, _, _, function, draftID string, _ time.Duration) error {
	m.cross("MarkDraftConsumed")
	draft, ok := m.drafts[function][draftID]
	if !ok {
		return domain.NotFound("draft")
	}
	draft.Consumed, draft.Files = true, nil
	m.drafts[function][draftID] = draft
	return nil
}

func (m *memoryStore) ReserveVersion(_ context.Context, _, _, function, draftID string) (int64, error) {
	m.cross("ReserveVersion")
	if n, ok := m.reserved[function][draftID]; ok {
		return n, nil
	}
	if m.reserved[function] == nil {
		m.reserved[function] = map[string]int64{}
	}
	m.sequence[function]++
	m.reserved[function][draftID] = m.sequence[function]
	return m.sequence[function], nil
}

func (m *memoryStore) PublishVersion(_ context.Context, p Publication) error {
	m.cross("PublishVersion")
	if !m.names(p) {
		return domain.NotFound("function")
	}
	if m.versions[p.Function] == nil {
		m.versions[p.Function] = map[int64]domain.Version{}
	}
	if _, ok := m.versions[p.Function][p.Version.Version]; !ok {
		m.versions[p.Function][p.Version.Version] = p.Version
	}
	if p.Alias == "" {
		return nil
	}
	m.cross("the alias move")
	if !m.names(p) {
		// The delete came after the version took effect, and the move
		// writes nothing.
		return nil
	}
	if m.aliases[p.Function] == nil {
		m.aliases[p.Function] = map[string]int64{}
	}
	m.aliases[p.Function][p.Alias] = p.Version.Version
	return nil
}

func (m *memoryStore) GetVersion(_ context.Context, _, _, function string, version int64) (domain.Version, error) {
	v, ok := m.versions[function][version]
	if !ok {
		return domain.Version{}, domain.NotFound("version")
	}
	return v, nil
}

// filesOf are the files of a draft of fn1 that answers body.
func filesOf(body string) map[string]string {
	return map[string]string{
		"manifest.json": base64.StdEncoding.EncodeToString([]byte(validManifest)),
		"function.js":   base64.StdEncoding.EncodeToString([]byte(`export default function(){ return {statusCode:200, body:"` + body + `"} }`)),
	}
}

// The delete of fn1 and the create of another function under its name can
// come between the steps of a publish of a draft of fn1. The publish then
// fails as not found, and stores nothing for the function created again: no
// version and no alias, and the first version the function created again
// publishes has a number that no version of the name had.
func TestAPublishCrossedByADeleteAndACreateLeavesTheNewFunctionAlone(t *testing.T) {
	for _, step := range []string{"ReserveVersion", "PublishVersion", "the alias move"} {
		t.Run("before "+step, func(t *testing.T) {
			ctx := context.Background()
			store := newMemoryStore()
			ids := 0
			fns := functions.New(store, functions.UnscheduleFunc(func(context.Context, string, string, string) {}), functions.Options{
				DraftTTL: time.Hour, MaxBundleBytes: 1 << 20, Now: func() time.Time { return now },
				NewID: func() string { ids++; return fmt.Sprint(ids) },
			})
			svc := New(store, resolver{}, &signatures{}, secretRefs{}, Options{MaxBundleBytes: 1 << 20, DraftTTL: time.Hour, Now: func() time.Time { return now }})
			spec := functions.Spec{Tenant: fn1.Tenant, Namespace: fn1.Namespace, Name: fn1.Name}
			upload := func(body string) (functions.Live, string) {
				t.Helper()
				fn, err := fns.Live(ctx, fn1)
				if err != nil {
					t.Fatal(err)
				}
				receipt, err := fns.UploadDraft(ctx, fn, filesOf(body))
				if err != nil {
					t.Fatal(err)
				}
				return fn, receipt.DraftID
			}

			if _, _, err := fns.Create(ctx, spec); err != nil {
				t.Fatal(err)
			}
			fn, draft := upload("old")
			store.before[step] = func() {
				if _, err := fns.Delete(ctx, fn1); err != nil {
					t.Fatal(err)
				}
				if _, _, err := fns.Create(ctx, spec); err != nil {
					t.Fatal(err)
				}
			}
			_, err := svc.Publish(ctx, fn, Request{DraftID: draft, Alias: "prod"})
			if len(store.versions[fn1.Name]) != 0 || len(store.aliases[fn1.Name]) != 0 {
				t.Fatalf("the function created again has the versions %v and the aliases %v", store.versions[fn1.Name], store.aliases[fn1.Name])
			}
			if !errors.Is(err, domain.ErrNotFound) {
				t.Fatalf("Publish = %v, want not found", err)
			}

			again, own := upload("new")
			res, err := svc.Publish(ctx, again, Request{DraftID: own, Alias: "prod"})
			if err != nil {
				t.Fatal(err)
			}
			if res.Version != 2 || len(store.versions[fn1.Name]) != 1 || store.aliases[fn1.Name]["prod"] != 2 {
				t.Fatalf("the function created again published version %d, and has the versions %v and the aliases %v; want 2 alone",
					res.Version, store.versions[fn1.Name], store.aliases[fn1.Name])
			}
		})
	}
}
