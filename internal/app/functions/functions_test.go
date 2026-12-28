package functions

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

var (
	now = time.UnixMilli(1_700_000_000_000)
	fn1 = ID{Tenant: "t_abc123", Namespace: "ns1", Name: "fn1"}
)

func newService(store *fakeStore) (*Service, *unscheduled) {
	var u unscheduled
	return New(store, &u, Options{
		DraftTTL:       time.Hour,
		MaxBundleBytes: 1 << 20,
		Now:            fixedClock(now),
		NewID:          func() string { return "0123" },
	}), &u
}

func codeOf(err error) cserrors.Code {
	var cs *cserrors.CSError
	if errors.As(err, &cs) {
		return cs.Code
	}
	return ""
}

func spec(name string) Spec {
	return Spec{Tenant: fn1.Tenant, Namespace: fn1.Namespace, Name: name}
}

func TestCreateFillsTheDefaults(t *testing.T) {
	svc, _ := newService(newFakeStore())
	rec, created, err := svc.Create(context.Background(), spec("fn1"))
	if err != nil || !created {
		t.Fatalf("Create = %v, %v", created, err)
	}
	want := domain.Function{Tenant: "t_abc123", Namespace: "ns1", Name: "fn1", Runtime: "cs-js", Entry: "function.js", Handler: "default", CreatedAtMS: now.UnixMilli()}
	if rec.Tenant != want.Tenant || rec.Runtime != want.Runtime || rec.Entry != want.Entry || rec.Handler != want.Handler || rec.CreatedAtMS != want.CreatedAtMS {
		t.Fatalf("Create = %+v, want %+v", rec, want)
	}
}

func TestCreateRefusesInvalidNames(t *testing.T) {
	svc, _ := newService(newFakeStore())
	for _, s := range []Spec{
		{Tenant: "T_Bad!", Namespace: "ns1", Name: "fn1"},
		{Tenant: "t_abc123", Namespace: "", Name: "fn1"},
		spec("x"),
	} {
		if _, _, err := svc.Create(context.Background(), s); codeOf(err) != cserrors.CSValidationName {
			t.Errorf("Create(%+v) = %v, want CS_VALIDATION_NAME_INVALID", s, err)
		}
	}
}

func TestCreateIsIdempotentOnTheSameIdentity(t *testing.T) {
	store := newFakeStore()
	svc, _ := newService(store)
	first, _, _ := svc.Create(context.Background(), spec("fn1"))
	again, created, err := svc.Create(context.Background(), spec("fn1"))
	if err != nil || created || again != first {
		t.Fatalf("second Create = %+v, %v, %v; want the first record, false", again, created, err)
	}
}

// A function deleted and created again under its name is another function,
// even when both are created in the same millisecond: their records differ,
// so that what a publish found of the first is not taken for the second.
func TestAFunctionCreatedAgainIsAnotherFunction(t *testing.T) {
	ids := 0
	svc := New(newFakeStore(), &unscheduled{}, Options{Now: fixedClock(now), NewID: func() string {
		ids++
		return fmt.Sprint("id", ids)
	}})
	ctx := context.Background()
	first, _, err := svc.Create(ctx, spec("fn1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Delete(ctx, fn1); err != nil {
		t.Fatal(err)
	}
	again, created, err := svc.Create(ctx, spec("fn1"))
	if err != nil || !created {
		t.Fatalf("Create again = %v, %v", created, err)
	}
	if again == first {
		t.Fatalf("the function created again is %+v, the record of the one before", again)
	}
}

func TestCreateConflicts(t *testing.T) {
	deletedAt := int64(1)
	for name, existing := range map[string]domain.Function{
		"another runtime": {Tenant: "t_abc123", Namespace: "ns1", Name: "fn1", Runtime: "cs-python", Entry: "function.js", Handler: "default"},
		"being deleted":   {Tenant: "t_abc123", Namespace: "ns1", Name: "fn1", Runtime: "cs-js", Entry: "function.js", Handler: "default", DeletedAtMS: &deletedAt},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			store.functions["fn1"] = existing
			svc, _ := newService(store)
			if _, _, err := svc.Create(context.Background(), spec("fn1")); codeOf(err) != cserrors.CSAlreadyExists || !errors.Is(err, domain.ErrExists) {
				t.Fatalf("Create = %v, want CS_ALREADY_EXISTS", err)
			}
		})
	}
}

func TestCreatePassesOnAFailureOfTheStore(t *testing.T) {
	store := newFakeStore()
	store.createErr = cserrors.New(cserrors.CSStorageWriteFailed, "down")
	svc, _ := newService(store)
	if _, _, err := svc.Create(context.Background(), spec("fn1")); codeOf(err) != cserrors.CSStorageWriteFailed {
		t.Fatalf("Create = %v, want the error of the store", err)
	}
}

func TestLive(t *testing.T) {
	store := newFakeStore()
	svc, _ := newService(store)
	if _, err := svc.Live(context.Background(), fn1); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Live of a missing function = %v, want not found", err)
	}
	store.functions["fn1"] = domain.Function{Name: "fn1", CreatedAtMS: 5, Generation: "g1"}
	live, err := svc.Live(context.Background(), fn1)
	if err != nil || live.ID() != fn1 || live.Incarnation() != (domain.Incarnation{Generation: "g1", CreatedAtMS: 5}) {
		t.Fatalf("Live = %+v, %v", live, err)
	}
	deletedAt := int64(1)
	store.functions["fn1"] = domain.Function{Name: "fn1", DeletedAtMS: &deletedAt}
	if _, err := svc.Live(context.Background(), fn1); !errors.Is(err, domain.ErrNotFound) || codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("Live of a deleted function = %v, want CS_NOT_FOUND", err)
	}
}

func TestReadHidesADeletedFunctionUnlessAsked(t *testing.T) {
	store := newFakeStore()
	deletedAt := int64(1)
	store.functions["fn1"] = domain.Function{Name: "fn1", DeletedAtMS: &deletedAt}
	store.aliases = []domain.Alias{{Alias: "prod", Version: 2}}
	store.latest = &domain.Version{Version: 2}
	svc, _ := newService(store)
	if _, err := svc.Read(context.Background(), fn1, false); codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("Read = %v, want CS_NOT_FOUND", err)
	}
	view, err := svc.Read(context.Background(), fn1, true)
	if err != nil || view.Function.Name != "fn1" || len(view.Aliases) != 1 || view.LatestVersion == nil || view.LatestVersion.Version != 2 {
		t.Fatalf("Read with deleted = %+v, %v", view, err)
	}
}

func TestReadWithoutVersions(t *testing.T) {
	store := newFakeStore()
	store.functions["fn1"] = domain.Function{Name: "fn1"}
	svc, _ := newService(store)
	view, err := svc.Read(context.Background(), fn1, false)
	if err != nil || view.LatestVersion != nil {
		t.Fatalf("Read = %+v, %v; want no latest version", view, err)
	}
	store.latestErr = cserrors.New(cserrors.CSStorageReadFailed, "down")
	if _, err := svc.Read(context.Background(), fn1, false); codeOf(err) != cserrors.CSStorageReadFailed {
		t.Fatalf("Read = %v, want the error of the store", err)
	}
}

func TestSBOMRefusesVersionsBelowOne(t *testing.T) {
	store := newFakeStore()
	store.sbom = []byte(`{}`)
	svc, _ := newService(store)
	for _, v := range []int64{0, -1} {
		if _, err := svc.SBOM(context.Background(), fn1, v); codeOf(err) != cserrors.CSValidationFailed {
			t.Errorf("SBOM(%d) = %v, want CS_VALIDATION_FAILED", v, err)
		}
	}
	if raw, err := svc.SBOM(context.Background(), fn1, 1); err != nil || string(raw) != `{}` {
		t.Fatalf("SBOM(1) = %s, %v", raw, err)
	}
}

func TestDeleteRemovesWhatTriggersTheFunction(t *testing.T) {
	store := newFakeStore()
	store.functions["fn1"] = domain.Function{Name: "fn1"}
	store.schedules = []domain.Schedule{
		{Tenant: "t_abc123", Namespace: "ns1", Name: "nightly", Ref: domain.Ref{Function: "fn1"}},
		{Tenant: "t_abc123", Namespace: "ns1", Name: "hourly", Ref: domain.Ref{Function: "other"}},
		{Tenant: "t_other1", Namespace: "ns1", Name: "foreign", Ref: domain.Ref{Function: "fn1"}},
	}
	store.subscriptions = []domain.Subscription{
		{Name: "orders", Ref: domain.Ref{Function: "fn1"}},
		{Name: "billing", Ref: domain.Ref{Function: "other"}},
	}
	store.bindings = []domain.WorkerBinding{
		{Tenant: "t_abc123", Namespace: "ns1", Name: "solo", ActivityMap: map[string]domain.Ref{"A": {Function: "fn1"}}},
		{Tenant: "t_abc123", Namespace: "ns1", Name: "mixed", ActivityMap: map[string]domain.Ref{"A": {Function: "fn1"}, "B": {Function: "other"}}},
		{Tenant: "t_abc123", Namespace: "ns1", Name: "untouched", ActivityMap: map[string]domain.Ref{"B": {Function: "other"}}},
	}
	svc, queue := newService(store)

	removed, err := svc.Delete(context.Background(), fn1)
	if err != nil {
		t.Fatal(err)
	}
	if store.softDeletedAtMS != now.UnixMilli() {
		t.Errorf("marked deleted at %d, want %d", store.softDeletedAtMS, now.UnixMilli())
	}
	if !slices.Equal(removed.Schedules, []string{"nightly"}) || !slices.Equal(store.deletedSchedules, []string{"nightly"}) || !slices.Equal(*queue, []string{"nightly"}) {
		t.Errorf("schedules removed %v, deleted %v, unscheduled %v; want nightly", removed.Schedules, store.deletedSchedules, *queue)
	}
	if !slices.Equal(removed.Subscriptions, []string{"orders"}) || !slices.Equal(store.deletedSubscriptions, []string{"orders"}) {
		t.Errorf("subscriptions removed %v, deleted %v; want orders", removed.Subscriptions, store.deletedSubscriptions)
	}
	if !slices.Equal(removed.WorkerBindings, []string{"solo", "mixed"}) || !slices.Equal(store.deletedBindings, []string{"solo"}) {
		t.Errorf("bindings changed %v, deleted %v; want solo and mixed, solo deleted", removed.WorkerBindings, store.deletedBindings)
	}
	if len(store.putBindings) != 1 || len(store.putBindings[0].ActivityMap) != 1 || store.putBindings[0].ActivityMap["B"].Function != "other" {
		t.Errorf("bindings put %+v, want mixed with B alone", store.putBindings)
	}
	if !slices.Equal(store.purged, []string{"fn1"}) {
		t.Errorf("purged %v, want fn1", store.purged)
	}
}

func TestDeleteTreatsARecordAlreadyGoneAsRemoved(t *testing.T) {
	store := newFakeStore()
	store.schedules = []domain.Schedule{{Tenant: "t_abc123", Namespace: "ns1", Name: "nightly", Ref: domain.Ref{Function: "fn1"}}}
	// Another request deletes the schedule after the listing.
	store.crossSchedules = func(f *fakeStore) { f.schedules = nil }
	svc, _ := newService(store)
	if removed, err := svc.Delete(context.Background(), fn1); err != nil || !slices.Equal(removed.Schedules, []string{"nightly"}) {
		t.Fatalf("Delete = %+v, %v", removed, err)
	}
}

// The delete of a function writes the triggers it changes only as it read
// them. A request that crosses it, between the listing of the triggers and
// their write, may point a trigger at another function, delete a binding or
// add an activity to one: the delete of the function leaves what that
// request did, and still takes the function out of what runs it.
func TestDeleteLeavesWhatACrossingRequestChanged(t *testing.T) {
	triggers := func() *fakeStore {
		store := newFakeStore()
		store.functions["fn1"] = domain.Function{Name: "fn1"}
		store.schedules = []domain.Schedule{{Tenant: "t_abc123", Namespace: "ns1", Name: "nightly", Ref: domain.Ref{Function: "fn1"}}}
		store.subscriptions = []domain.Subscription{{Name: "orders", Ref: domain.Ref{Function: "fn1"}}}
		store.bindings = []domain.WorkerBinding{
			{Tenant: "t_abc123", Namespace: "ns1", Name: "solo", ActivityMap: map[string]domain.Ref{"A": {Function: "fn1"}}},
			{Tenant: "t_abc123", Namespace: "ns1", Name: "mixed", ActivityMap: map[string]domain.Ref{"A": {Function: "fn1"}, "B": {Function: "other"}}},
		}
		return store
	}
	binding := func(f *fakeStore, name string) (domain.WorkerBinding, bool) {
		i := f.bindingAt("t_abc123", "ns1", name)
		if i < 0 {
			return domain.WorkerBinding{}, false
		}
		return f.bindings[i], true
	}
	for name, tc := range map[string]struct {
		cross func(*fakeStore)
		check func(*testing.T, *fakeStore, Removed, unscheduled)
	}{
		"a schedule pointed at another function": {
			cross: func(f *fakeStore) { f.crossSchedules = func(f *fakeStore) { f.schedules[0].Ref.Function = "other" } },
			check: func(t *testing.T, f *fakeStore, removed Removed, queue unscheduled) {
				if len(f.schedules) != 1 || f.schedules[0].Ref.Function != "other" || len(removed.Schedules) != 0 || len(queue) != 0 {
					t.Fatalf("schedules %+v, removed %v, unscheduled %v; want the schedule of the other function left alone", f.schedules, removed.Schedules, queue)
				}
			},
		},
		"a subscription pointed at another function": {
			cross: func(f *fakeStore) {
				f.crossSubscriptions = func(f *fakeStore) { f.subscriptions[0].Ref.Function = "other" }
			},
			check: func(t *testing.T, f *fakeStore, removed Removed, _ unscheduled) {
				if len(f.subscriptions) != 1 || f.subscriptions[0].Ref.Function != "other" || len(removed.Subscriptions) != 0 {
					t.Fatalf("subscriptions %+v, removed %v; want the subscription of the other function left alone", f.subscriptions, removed.Subscriptions)
				}
			},
		},
		"a binding deleted": {
			cross: func(f *fakeStore) {
				f.crossBindings = func(f *fakeStore) {
					f.bindings = slices.DeleteFunc(f.bindings, func(b domain.WorkerBinding) bool { return b.Name == "mixed" })
				}
			},
			check: func(t *testing.T, f *fakeStore, _ Removed, _ unscheduled) {
				if rec, there := binding(f, "mixed"); there {
					t.Fatalf("the delete of the function brought back a binding that was deleted: %+v", rec)
				}
			},
		},
		"an activity added to a binding": {
			cross: func(f *fakeStore) {
				f.crossBindings = func(f *fakeStore) {
					i := f.bindingAt("t_abc123", "ns1", "mixed")
					added := maps.Clone(f.bindings[i].ActivityMap)
					added["C"] = domain.Ref{Function: "third"}
					f.bindings[i].ActivityMap = added
				}
			},
			check: func(t *testing.T, f *fakeStore, removed Removed, _ unscheduled) {
				rec, there := binding(f, "mixed")
				want := map[string]domain.Ref{"B": {Function: "other"}, "C": {Function: "third"}}
				if !there || !maps.Equal(rec.ActivityMap, want) || !slices.Contains(removed.WorkerBindings, "mixed") {
					t.Fatalf("binding %+v, removed %v; want the activities of the other functions, the one added meanwhile among them", rec, removed.WorkerBindings)
				}
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := triggers()
			tc.cross(store)
			svc, queue := newService(store)
			removed, err := svc.Delete(context.Background(), fn1)
			if err != nil {
				t.Fatal(err)
			}
			tc.check(t, store, removed, *queue)
			if !slices.Equal(store.purged, []string{"fn1"}) {
				t.Fatalf("purged %v, want fn1", store.purged)
			}
		})
	}
}

func TestDeleteStopsWhenTheMarkFails(t *testing.T) {
	store := newFakeStore()
	store.softDeleteErr = cserrors.New(cserrors.CSStorageWriteFailed, "down")
	store.schedules = []domain.Schedule{{Tenant: "t_abc123", Namespace: "ns1", Name: "nightly", Ref: domain.Ref{Function: "fn1"}}}
	svc, queue := newService(store)
	if _, err := svc.Delete(context.Background(), fn1); codeOf(err) != cserrors.CSStorageWriteFailed {
		t.Fatalf("Delete = %v, want the error of the store", err)
	}
	if len(store.deletedSchedules) != 0 || len(*queue) != 0 || len(store.purged) != 0 {
		t.Fatalf("a delete that could not mark the function removed %v, unscheduled %v, purged %v", store.deletedSchedules, *queue, store.purged)
	}
}

func liveFn(t *testing.T, svc *Service, store *fakeStore) Live {
	t.Helper()
	store.functions[fn1.Name] = domain.Function{Name: fn1.Name}
	live, err := svc.Live(context.Background(), fn1)
	if err != nil {
		t.Fatal(err)
	}
	return live
}

// bundleFiles is a draft of a manifest and function.js with code, base64.
func bundleFiles(code string) map[string]string {
	return map[string]string{
		"manifest.json": base64.StdEncoding.EncodeToString([]byte(`{"runtime":"cs-js"}`)),
		"function.js":   base64.StdEncoding.EncodeToString([]byte(code)),
	}
}

func TestUploadDraft(t *testing.T) {
	store := newFakeStore()
	svc, _ := newService(store)
	files := bundleFiles("export default () => 1")
	receipt, err := svc.UploadDraft(context.Background(), liveFn(t, svc, store), files)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.DraftID != "drf_0123" || len(receipt.SHA256) != 64 || receipt.SizeBytes <= 0 || receipt.ExpiresAtMS != now.Add(time.Hour).UnixMilli() {
		t.Fatalf("receipt = %+v", receipt)
	}
	if len(store.drafts) != 1 {
		t.Fatalf("drafts put: %+v", store.drafts)
	}
	put := store.drafts[0]
	if put.of != store.functions["fn1"].Incarnation() {
		t.Fatalf("the draft was put for the function %+v", put.of)
	}
	if put.function != "fn1" || put.ttl != time.Hour || put.draft.DraftID != receipt.DraftID || put.draft.SHA256 != receipt.SHA256 ||
		put.draft.CreatedAtMS != now.UnixMilli() || put.draft.ExpiresAtMS != receipt.ExpiresAtMS || put.draft.Files["function.js"] != files["function.js"] {
		t.Fatalf("draft put = %+v", put)
	}
}

func TestUploadDraftRefusals(t *testing.T) {
	for name, tc := range map[string]struct {
		files map[string]string
		code  cserrors.Code
	}{
		"no files":       {map[string]string{}, cserrors.CSValidationFailed},
		"not base64":     {map[string]string{"function.js": "@@@"}, cserrors.CSValidationFailed},
		"a path outside": {map[string]string{"../x.js": "eA=="}, cserrors.CSValidationFailed},
		"too large":      {bundleFiles(strings.Repeat("x", 2<<20)), cserrors.CSBundleTooLarge},
		// The size is told before what the files hold, as an archive
		// upload tells it while it reads.
		"too large and no manifest": {
			map[string]string{"function.js": base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", 1<<20+1)))},
			cserrors.CSBundleTooLarge,
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			svc, _ := newService(store)
			if _, err := svc.UploadDraft(context.Background(), liveFn(t, svc, store), tc.files); codeOf(err) != tc.code {
				t.Fatalf("UploadDraft = %v, want %s", err, tc.code)
			}
			if len(store.drafts) != 0 {
				t.Fatalf("a refused draft was stored: %+v", store.drafts)
			}
		})
	}
}

func TestDraftExpired(t *testing.T) {
	d := domain.Draft{ExpiresAtMS: now.UnixMilli()}
	if DraftExpired(d, now) {
		t.Error("a draft is expired at its expiry instant")
	}
	if !DraftExpired(d, now.Add(time.Millisecond)) {
		t.Error("a draft is not expired after its expiry")
	}
}

func TestNewFillsTheClockAndTheIDs(t *testing.T) {
	svc := New(newFakeStore(), UnscheduleFunc(func(context.Context, string, string, string) {}), Options{})
	first, second := svc.opts.NewID(), svc.opts.NewID()
	if svc.opts.Now == nil || len(first) != 32 || first == second {
		t.Fatal("New does not fill a clock and random IDs")
	}
}
