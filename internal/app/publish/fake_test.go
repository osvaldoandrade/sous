package publish

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// fakeStore is a Store that holds one draft and records what is stored.
type fakeStore struct {
	draft      domain.Draft
	publishErr error

	reserved  []string
	published []Publication
	consumed  []time.Duration
	// versions are the versions stored before, by number.
	versions map[int64]domain.Version
}

func (f *fakeStore) GetDraft(_ context.Context, _, _, _, draftID string) (domain.Draft, error) {
	if draftID != f.draft.DraftID {
		return domain.Draft{}, domain.NotFound("draft")
	}
	return f.draft, nil
}

func (f *fakeStore) MarkDraftConsumed(_ context.Context, _, _, _, _ string, ttl time.Duration) error {
	f.consumed = append(f.consumed, ttl)
	return nil
}

func (f *fakeStore) ReserveVersion(_ context.Context, _, _, _, draftID string) (int64, error) {
	f.reserved = append(f.reserved, draftID)
	return 7, nil
}

func (f *fakeStore) GetVersion(_ context.Context, _, _, _ string, version int64) (domain.Version, error) {
	v, ok := f.versions[version]
	if !ok {
		return domain.Version{}, domain.NotFound("version")
	}
	return v, nil
}

func (f *fakeStore) PublishVersion(_ context.Context, p Publication) error {
	if f.publishErr != nil {
		return f.publishErr
	}
	f.published = append(f.published, p)
	return nil
}

// resolver is an ImportResolver that adds extra to the files, or fails with
// err.
type resolver struct {
	extra map[string][]byte
	err   error
}

func (r resolver) Resolve(_ context.Context, _ domain.Manifest, files map[string][]byte) (bundle.ResolveResult, error) {
	if r.err != nil {
		return bundle.ResolveResult{}, r.err
	}
	out := map[string][]byte{}
	for k, v := range files {
		out[k] = v
	}
	for k, v := range r.extra {
		out[k] = v
	}
	return bundle.ResolveResult{Files: out}, nil
}

// signatures is a Signatures that records what it verified and answers sig
// or err.
type signatures struct {
	sig      *domain.BundleSignature
	err      error
	verified []Signed
}

func (s *signatures) Verify(_ context.Context, v Signed) (*domain.BundleSignature, error) {
	s.verified = append(s.verified, v)
	return s.sig, s.err
}

// secretRefs refuses a reference whose path climbs with "..".
type secretRefs struct{}

func (secretRefs) CheckSecretRef(raw string) error {
	if strings.Contains(raw, "..") {
		return errors.New("secret reference has an invalid path")
	}
	return nil
}

// liveFunctions is the storage behind functions.Service.Live: every function
// exists, was created at fn1Created with the generation fn1Generation, and
// runs on runtime. Publish calls nothing else of it.
type liveFunctions struct {
	functions.Store
	runtime string
}

const (
	fn1Created    = 1_600_000_000_000
	fn1Generation = "g1"
)

func (f liveFunctions) GetFunction(_ context.Context, tenant, namespace, function string) (domain.Function, error) {
	return domain.Function{Tenant: tenant, Namespace: namespace, Name: function, Runtime: f.runtime, CreatedAtMS: fn1Created, Generation: fn1Generation}, nil
}

var (
	now = time.UnixMilli(1_700_000_000_000)
	fn1 = functions.ID{Tenant: "t_abc123", Namespace: "ns1", Name: "fn1"}
)

// live is fn1, a function whose record names no runtime, as one created
// before functions had one.
func live(t *testing.T) functions.Live {
	t.Helper()
	return liveOn(t, "")
}

// liveOn is fn1, a function that runs on runtime.
func liveOn(t *testing.T, runtime string) functions.Live {
	t.Helper()
	fn, err := functions.New(liveFunctions{runtime: runtime}, nil, functions.Options{}).Live(context.Background(), fn1)
	if err != nil {
		t.Fatal(err)
	}
	return fn
}

const validManifest = `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",` +
	`"limits":{"timeoutMs":1000,"memoryMb":64,"maxConcurrency":2},` +
	`"capabilities":{"kv":{"prefixes":["ctr:"],"ops":["get"]},"codeq":{"publishTopics":["jobs.*"]},"http":{"allowHosts":["example.com"],"timeoutMs":1000}}}`

// workflowManifest is validManifest for a Cadence workflow.
var workflowManifest = strings.Replace(validManifest, `"handler":"default",`, `"handler":"default","cadence":{"kind":"workflow"},`, 1)

// draftOf is an unexpired draft drf_1 of a manifest and function.js, with
// the sha256 of its canonical bundle.
func draftOf(t *testing.T, manifest, code string) domain.Draft {
	t.Helper()
	files := map[string][]byte{"manifest.json": []byte(manifest), "function.js": []byte(code)}
	_, sha, _, err := bundle.BuildCanonical(files)
	if err != nil {
		t.Fatal(err)
	}
	encoded := map[string]string{}
	for k, v := range files {
		encoded[k] = base64.StdEncoding.EncodeToString(v)
	}
	return domain.Draft{DraftID: "drf_1", SHA256: sha, Files: encoded, ExpiresAtMS: now.Add(time.Minute).UnixMilli()}
}

// harness is a Service over fakes.
type harness struct {
	store *fakeStore
	sigs  *signatures
	svc   *Service
}

func newHarness(t *testing.T, draft domain.Draft, imports resolver) *harness {
	t.Helper()
	h := &harness{store: &fakeStore{draft: draft}, sigs: &signatures{}}
	h.svc = New(h.store, imports, h.sigs, secretRefs{}, Options{
		MaxBundleBytes: 1 << 20,
		DraftTTL:       time.Hour,
		Now:            func() time.Time { return now },
	})
	return h
}

func codeOf(err error) cserrors.Code {
	var cs *cserrors.CSError
	if errors.As(err, &cs) {
		return cs.Code
	}
	return ""
}
