package publish

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

const code = `export default function(){ return {statusCode:200, body:"ok"} }`

func TestPublishStoresTheVersionAndConsumesTheDraft(t *testing.T) {
	h := newHarness(t, draftOf(t, validManifest, code), resolver{})
	h.sigs.sig = &domain.BundleSignature{KID: "kid_1"}
	res, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Alias: "prod", Config: domain.VersionConfig{TimeoutMS: 500}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Version != 7 || res.SHA256 != h.store.draft.SHA256 || res.PublishedAtMS != now.UnixMilli() || res.DraftID != "drf_1" {
		t.Fatalf("Result = %+v", res)
	}
	if len(h.store.reserved) != 1 || h.store.reserved[0] != "drf_1" {
		t.Fatalf("reserved for %v, want drf_1", h.store.reserved)
	}
	if len(h.store.published) != 1 {
		t.Fatalf("published %d times", len(h.store.published))
	}
	p := h.store.published[0]
	if p.Tenant != "t_abc123" || p.Namespace != "ns1" || p.Function != "fn1" || p.DraftID != "drf_1" || p.Alias != "prod" ||
		p.Version.Version != 7 || p.Version.SHA256 != res.SHA256 || p.Version.Signature != h.sigs.sig || len(p.Bundle) == 0 {
		t.Fatalf("publication = %+v", p)
	}
	// The version is stored for the function the publish was given, and no
	// other function of its name.
	if p.Incarnation != (domain.Incarnation{Generation: fn1Generation, CreatedAtMS: fn1Created}) {
		t.Fatalf("the publication names the function %+v", p.Incarnation)
	}
	var sbom map[string]any
	if err := json.Unmarshal(p.SBOM, &sbom); err != nil || sbom["bomFormat"] != "CycloneDX" {
		t.Fatalf("SBOM = %s, %v", p.SBOM, err)
	}
	if len(h.store.consumed) != 1 || h.store.consumed[0] != time.Hour {
		t.Fatalf("draft consumed %v, want once for the draft TTL", h.store.consumed)
	}
}

// A version takes the durability of its manifest unless the publish names
// one.
func TestPublishTakesTheDurabilityOfTheManifest(t *testing.T) {
	async := strings.Replace(validManifest, `"handler":"default",`, `"handler":"default","durability":"async",`, 1)
	for name, tt := range map[string]struct {
		manifest, asked, want string
	}{
		"named nowhere":           {validManifest, "", ""},
		"named by the manifest":   {async, "", domain.DurabilityAsync},
		"named by the publish":    {validManifest, domain.DurabilityAsync, domain.DurabilityAsync},
		"the publish has the say": {async, domain.DurabilitySync, domain.DurabilitySync},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, draftOf(t, tt.manifest, code), resolver{})
			if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Config: domain.VersionConfig{Durability: tt.asked}}); err != nil {
				t.Fatal(err)
			}
			if got := h.store.published[0].Version.Config.Durability; got != tt.want {
				t.Fatalf("stored durability = %q, want %q", got, tt.want)
			}
		})
	}
}

// A version takes the way its log is written from its manifest unless the
// publish names one.
func TestPublishTakesTheLogsOfTheManifest(t *testing.T) {
	liveLogs := strings.Replace(validManifest, `"handler":"default",`, `"handler":"default","logs":"live",`, 1)
	for name, tt := range map[string]struct {
		manifest, asked, want string
	}{
		"named nowhere":           {validManifest, "", ""},
		"named by the manifest":   {liveLogs, "", domain.LogsLive},
		"named by the publish":    {validManifest, domain.LogsLive, domain.LogsLive},
		"the publish has the say": {liveLogs, domain.LogsEnd, domain.LogsEnd},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, draftOf(t, tt.manifest, code), resolver{})
			if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Config: domain.VersionConfig{Logs: tt.asked}}); err != nil {
				t.Fatal(err)
			}
			if got := h.store.published[0].Version.Config.Logs; got != tt.want {
				t.Fatalf("stored logs = %q, want %q", got, tt.want)
			}
		})
	}
}

// The manifest fills what the request leaves out, and the signature covers
// the configuration the version is stored with.
func TestPublishSignsTheConfigurationTheManifestCompletes(t *testing.T) {
	h := newHarness(t, draftOf(t, validManifest, code), resolver{})
	if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Config: domain.VersionConfig{TimeoutMS: 500}}); err != nil {
		t.Fatal(err)
	}
	cfg := h.store.published[0].Version.Config
	if cfg.TimeoutMS != 500 || cfg.MemoryMB != 64 || cfg.MaxConcurrency != 2 || cfg.Capabilities["kv"] == nil {
		t.Fatalf("stored configuration = %+v", cfg)
	}
	if len(h.sigs.verified) != 1 {
		t.Fatalf("verified %d times", len(h.sigs.verified))
	}
	signed := h.sigs.verified[0]
	if signed.Tenant != "t_abc123" || signed.Function != "fn1" || signed.SHA256 != h.store.draft.SHA256 || signed.Config.MemoryMB != 64 {
		t.Fatalf("signed = %+v", signed)
	}
}

// The functions a manifest lets its function call are in the configuration
// it is stored and signed with; a manifest that lets it call none leaves the
// member out, as before functions could call functions.
func TestPublishStoresTheFunctionsAManifestMayCall(t *testing.T) {
	calling := strings.Replace(validManifest, `"timeoutMs":1000}}}`, `"timeoutMs":1000},"invoke":{"functions":["notify","billing/charge"]}}}`, 1)
	for manifest, want := range map[string]any{
		validManifest: nil,
		calling:       map[string]any{"functions": []string{"notify", "billing/charge"}},
	} {
		h := newHarness(t, draftOf(t, manifest, code), resolver{})
		if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1"}); err != nil {
			t.Fatal(err)
		}
		stored, signed := h.store.published[0].Version.Config, h.sigs.verified[0].Config
		if got := stored.Capabilities["invoke"]; !reflect.DeepEqual(got, want) || !reflect.DeepEqual(signed.Capabilities["invoke"], want) {
			t.Errorf("stored capabilities.invoke %#v, signed %#v, want %#v", got, signed.Capabilities["invoke"], want)
		}
	}
}

func TestPublishRefusals(t *testing.T) {
	good := func(t *testing.T) domain.Draft { return draftOf(t, validManifest, code) }
	for name, tc := range map[string]struct {
		draft   func(*testing.T) domain.Draft
		req     Request
		imports resolver
		code    cserrors.Code
	}{
		"no draft id":        {draft: good, req: Request{}, code: cserrors.CSValidationFailed},
		"timeout too long":   {draft: good, req: Request{DraftID: "drf_1", Config: domain.VersionConfig{TimeoutMS: 900001}}, code: cserrors.CSValidationFailed},
		"escaping secret":    {draft: good, req: Request{DraftID: "drf_1", Config: domain.VersionConfig{Secrets: []string{"K=../x"}}}, code: cserrors.CSValidationFailed},
		"unknown draft":      {draft: good, req: Request{DraftID: "drf_2"}, code: cserrors.CSNotFound},
		"expired draft":      {draft: func(t *testing.T) domain.Draft { d := good(t); d.ExpiresAtMS = now.UnixMilli() - 1; return d }, req: Request{DraftID: "drf_1"}, code: cserrors.CSValidationFailed},
		"not base64":         {draft: func(t *testing.T) domain.Draft { d := good(t); d.Files["function.js"] = "@@@"; return d }, req: Request{DraftID: "drf_1"}, code: cserrors.CSValidationFailed},
		"changed files":      {draft: func(t *testing.T) domain.Draft { d := good(t); d.SHA256 = strings.Repeat("b", 64); return d }, req: Request{DraftID: "drf_1"}, code: cserrors.CSValidationFailed},
		"invalid manifest":   {draft: func(t *testing.T) domain.Draft { return draftOf(t, `{"schema":"x"}`, code) }, req: Request{DraftID: "drf_1"}, code: cserrors.CSValidationManifest},
		"import refused":     {draft: good, req: Request{DraftID: "drf_1"}, imports: resolver{err: errors.New("mirror not allowed")}, code: cserrors.CSValidationFailed},
		"too large imported": {draft: good, req: Request{DraftID: "drf_1"}, imports: resolver{extra: map[string][]byte{"deps/big.js": make([]byte, 2<<20)}}, code: cserrors.CSBundleTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, tc.draft(t), tc.imports)
			if _, err := h.svc.Publish(context.Background(), live(t), tc.req); codeOf(err) != tc.code {
				t.Fatalf("Publish = %v, want %s", err, tc.code)
			}
			if len(h.sigs.verified)+len(h.store.reserved)+len(h.store.published)+len(h.store.consumed) != 0 {
				t.Fatalf("a refused publish went on: verified %v, reserved %v, published %d, consumed %v",
					h.sigs.verified, h.store.reserved, len(h.store.published), h.store.consumed)
			}
		})
	}
}

// A version runs on the runtime its manifest names, and the function says
// which runtime its versions run on: a manifest that names another is
// refused, with the field at fault, and nothing is stored. A manifest that
// names none runs cs-js, and so does a function created before functions had
// a runtime.
func TestPublishKeepsToTheRuntimeOfTheFunction(t *testing.T) {
	unnamed := strings.Replace(validManifest, `"runtime":"cs-js",`, "", 1)
	for name, tc := range map[string]struct {
		function, manifest string
		refused            bool
	}{
		"the runtime of the function":           {function: domain.RuntimeCSJS, manifest: validManifest},
		"no runtime, which is cs-js":            {function: domain.RuntimeCSJS, manifest: unnamed},
		"a function that names no runtime":      {function: "", manifest: validManifest},
		"another runtime than the function's":   {function: domain.RuntimeCSPython, manifest: validManifest, refused: true},
		"no runtime, for a function of another": {function: domain.RuntimeCSWASM, manifest: unnamed, refused: true},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, draftOf(t, tc.manifest, code), resolver{})
			_, err := h.svc.Publish(context.Background(), liveOn(t, tc.function), Request{DraftID: "drf_1"})
			if !tc.refused {
				if err != nil || len(h.store.published) != 1 {
					t.Fatalf("Publish = %v, published %d", err, len(h.store.published))
				}
				return
			}
			var refusal *cserrors.CSError
			if !errors.As(err, &refusal) || refusal.Code != cserrors.CSValidationFailed || len(refusal.Details) != 1 || refusal.Details[0].Field != "manifest.runtime" {
				t.Fatalf("Publish = %v, want %s for manifest.runtime", err, cserrors.CSValidationFailed)
			}
			if len(h.sigs.verified)+len(h.store.reserved)+len(h.store.published)+len(h.store.consumed) != 0 {
				t.Fatal("a publish refused for its runtime went on")
			}
		})
	}
}

func TestPublishRefusesANonDeterministicWorkflow(t *testing.T) {
	h := newHarness(t, draftOf(t, workflowManifest, `export default () => String(Date.now())`), resolver{})
	_, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1"})
	var nd *NonDeterministicError
	if !errors.As(err, &nd) || len(nd.Violations) != 1 || nd.Violations[0].Pattern != "Date.now" {
		t.Fatalf("Publish = %v, want one Date.now violation", err)
	}
	if codeOf(err) != cserrors.CSWorkflowNonDeterministic {
		t.Fatalf("code = %s, want CS_WORKFLOW_NON_DETERMINISTIC", codeOf(err))
	}
	if len(h.store.reserved) != 0 {
		t.Fatal("a nondeterministic workflow reserved a version")
	}
}

// An activity, the default, may call what a workflow may not.
func TestPublishLetsAnActivityCallAnyAPI(t *testing.T) {
	h := newHarness(t, draftOf(t, validManifest, `export default () => String(Date.now())`), resolver{})
	if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1"}); err != nil {
		t.Fatal(err)
	}
}

func TestPublishStopsAtARefusedSignature(t *testing.T) {
	h := newHarness(t, draftOf(t, validManifest, code), resolver{})
	h.sigs.err = cserrors.New(cserrors.CSSignatureInvalid, "does not verify")
	if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1"}); codeOf(err) != cserrors.CSSignatureInvalid {
		t.Fatalf("Publish = %v, want CS_SIGNATURE_INVALID", err)
	}
	if len(h.store.reserved) != 0 {
		t.Fatal("a refused signature reserved a version")
	}
}

// A publish that fails once the version is reserved leaves the draft
// unconsumed, so that it can be repeated.
func TestPublishKeepsTheDraftWhenTheStoreFails(t *testing.T) {
	h := newHarness(t, draftOf(t, validManifest, code), resolver{})
	h.store.publishErr = cserrors.New(cserrors.CSStorageWriteFailed, "down")
	if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1"}); codeOf(err) != cserrors.CSStorageWriteFailed {
		t.Fatalf("Publish = %v, want the error of the store", err)
	}
	if len(h.store.consumed) != 0 {
		t.Fatal("a failed publish consumed the draft")
	}
}

// The SBOM describes the uploaded files, not the imports frozen with them,
// and the bundle has both.
func TestPublishFreezesImportsIntoTheBundle(t *testing.T) {
	h := newHarness(t, draftOf(t, validManifest, code), resolver{extra: map[string][]byte{"deps/lib.js": []byte("export const x = 1")}})
	res, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1"})
	if err != nil {
		t.Fatal(err)
	}
	if res.SHA256 == h.store.draft.SHA256 {
		t.Fatal("the version has the sha256 of the draft, without its imports")
	}
	if !strings.Contains(string(h.store.published[0].Bundle), "deps/lib.js") {
		t.Fatal("the bundle lacks the frozen import")
	}
	if strings.Contains(string(h.store.published[0].SBOM), "deps/lib.js") {
		t.Fatal("the SBOM lists the frozen import as an uploaded file")
	}
}

func TestValidateConfig(t *testing.T) {
	for _, cfg := range []domain.VersionConfig{
		{},
		{TimeoutMS: 1, MemoryMB: 16, MaxConcurrency: 1},
		{TimeoutMS: 900000, MemoryMB: 4096, MaxConcurrency: 100, Secrets: []string{"K=a/b"}},
		{Durability: domain.DurabilitySync},
		{Durability: domain.DurabilityAsync},
		{Logs: domain.LogsEnd},
		{Logs: domain.LogsLive},
	} {
		if err := ValidateConfig(cfg, secretRefs{}); err != nil {
			t.Errorf("ValidateConfig(%+v) = %v", cfg, err)
		}
	}
	for want, cfg := range map[string]domain.VersionConfig{
		"timeout_ms out of range":                       {TimeoutMS: 900001},
		"memory_mb out of range":                        {MemoryMB: 8},
		"max_concurrency out of range":                  {MaxConcurrency: 101},
		"secrets: secret reference has an invalid path": {Secrets: []string{"K=../x"}},
		"durability must be sync or async":              {Durability: "later"},
		"logs must be end or live":                      {Logs: "stream"},
	} {
		if err := ValidateConfig(cfg, secretRefs{}); err == nil || err.Error() != want {
			t.Errorf("ValidateConfig(%+v) = %v, want %q", cfg, err, want)
		}
	}
}

func TestDecodeDraftChecksTheFilesAreTheUploadedOnes(t *testing.T) {
	d := draftOf(t, validManifest, code)
	files, err := decodeDraft(d)
	if err != nil || string(files["function.js"]) != code {
		t.Fatalf("decodeDraft = %v, %v", files, err)
	}
	d.Files["extra.js"] = base64.StdEncoding.EncodeToString([]byte("x"))
	if _, err := decodeDraft(d); err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
		t.Fatalf("decodeDraft of changed files = %v", err)
	}
}
