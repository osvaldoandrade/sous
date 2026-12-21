package client

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
)

// controlPlane is a fake control plane for Deploy: it keeps the functions it
// created and answers the upload and the publish.
type controlPlane struct {
	functions map[string]api.Function
	published []api.PublishVersionRequest
	uploaded  map[string][]byte
	// failPublish answers the publish with this status when it is not 0.
	failPublish int
}

func (p *controlPlane) answer(w http.ResponseWriter, r request) {
	const fns = "/v1/tenants/acme/namespaces/payments/functions"
	name, rest, _ := strings.Cut(strings.TrimPrefix(r.Path, fns+"/"), "/")
	switch {
	case r.Method == http.MethodPost && r.Path == fns:
		var req api.CreateFunctionRequest
		_ = json.Unmarshal(r.Body, &req)
		fn := api.Function{Tenant: "acme", Namespace: "payments", Name: req.Name, Runtime: req.Runtime, Entry: req.Entry, Handler: req.Handler}
		p.functions[req.Name] = fn
		writeJSON(w, http.StatusCreated, fn)
	case r.Method == http.MethodGet && rest == "":
		fn, ok := p.functions[name]
		if !ok {
			writeError(w, http.StatusNotFound, string(api.CodeNotFound), "function not found")
			return
		}
		writeJSON(w, http.StatusOK, api.FunctionDetail{Function: fn, Aliases: []api.Alias{}})
	case r.Method == http.MethodPut && rest == "draft":
		var req api.UploadDraftRequest
		_ = json.Unmarshal(r.Body, &req)
		p.uploaded = map[string][]byte{}
		for file, data := range req.Files {
			p.uploaded[file], _ = base64.StdEncoding.DecodeString(data)
		}
		writeJSON(w, http.StatusOK, api.DraftUploaded{DraftID: "drf_1", SHA256: "abc", SizeBytes: 10})
	case r.Method == http.MethodPost && rest == "versions":
		if p.failPublish != 0 {
			writeError(w, p.failPublish, string(api.CodeValidationManifestInvalid), "bad manifest")
			return
		}
		var req api.PublishVersionRequest
		_ = json.Unmarshal(r.Body, &req)
		p.published = append(p.published, req)
		writeJSON(w, http.StatusCreated, api.VersionPublished{Version: 7, SHA256: "abc", PublishedAtMS: 1})
	default:
		writeError(w, http.StatusNotFound, string(api.CodeNotFound), r.Method+" "+r.Path)
	}
}

// functionDir writes the files of a function into a new directory named
// name, and returns its path.
func functionDir(t *testing.T, name string, files map[string]string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	for file, data := range files {
		path := filepath.Join(dir, filepath.FromSlash(file))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const jsManifest = `{"schema":"cs.function.script.v1","runtime":"cs-js","limits":{"timeoutMs":3000,"memoryMb":64,"maxConcurrency":2},
"imports":{"util":{"path":"lib/util.js"},"zod":{"url":"https://mirror.example.com/zod.js"}}}`

func TestDeployCreatesUploadsAndPublishes(t *testing.T) {
	p := &controlPlane{functions: map[string]api.Function{}}
	h := newHarness(t, p.answer)
	dir := functionDir(t, "reconcile", map[string]string{
		"manifest.json": jsManifest,
		"function.js":   "export default () => ({statusCode: 200})",
		"lib/util.js":   "export const x = 1",
		"README.md":     "not part of the bundle",
	})
	var signed SignRequest
	result, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{
		Alias: "prod",
		Config: api.VersionConfig{
			MemoryMB: 128,
			Env:      map[string]string{"LOG_LEVEL": "debug"},
			Authz:    api.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}},
		},
		Sign: func(_ context.Context, req SignRequest) (string, error) {
			signed = req
			return "kid1:c2ln", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	wantConfig := api.VersionConfig{
		TimeoutMS: 3000, MemoryMB: 128, MaxConcurrency: 2,
		Env: map[string]string{"LOG_LEVEL": "debug"}, Authz: api.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}},
	}
	want := DeployResult{
		Function: api.Function{Tenant: "acme", Namespace: "payments", Name: "reconcile", Runtime: "cs-js", Entry: "function.js", Handler: "default"},
		Created:  true,
		Files:    []string{"function.js", "lib/util.js", "manifest.json"},
		Draft:    api.DraftUploaded{DraftID: "drf_1", SHA256: "abc", SizeBytes: 10},
		Version:  api.VersionPublished{Version: 7, SHA256: "abc", PublishedAtMS: 1},
		Alias:    "prod",
	}
	if !reflect.DeepEqual(result, want) {
		t.Errorf("result %+v\nwant   %+v", result, want)
	}
	if string(p.uploaded["lib/util.js"]) != "export const x = 1" || string(p.uploaded["manifest.json"]) != jsManifest || len(p.uploaded) != 3 {
		t.Errorf("uploaded %q", p.uploaded)
	}
	wantPublish := api.PublishVersionRequest{DraftID: "drf_1", Alias: "prod", Config: wantConfig}
	if len(p.published) != 1 || !reflect.DeepEqual(p.published[0], wantPublish) {
		t.Errorf("published %+v\nwant      %+v", p.published, wantPublish)
	}
	wantSigned := SignRequest{Tenant: "acme", Namespace: "payments", Function: "reconcile", Draft: want.Draft, Config: wantConfig}
	if !reflect.DeepEqual(signed, wantSigned) {
		t.Errorf("signed %+v\nwant   %+v", signed, wantSigned)
	}

	var methods []string
	for _, r := range h.requests() {
		methods = append(methods, r.Method+" "+strings.TrimPrefix(r.Path, "/v1/tenants/acme/namespaces/payments"))
		if r.Method == http.MethodPost && len(r.Header.Get("Idempotency-Key")) != 32 {
			t.Errorf("%s %s without an Idempotency-Key", r.Method, r.Path)
		}
		if strings.HasSuffix(r.Path, "/versions") && r.Header.Get("X-CS-Signature") != "kid1:c2ln" {
			t.Errorf("the publish has no signature")
		}
	}
	wantMethods := []string{"GET /functions/reconcile", "POST /functions", "PUT /functions/reconcile/draft", "POST /functions/reconcile/versions"}
	if !reflect.DeepEqual(methods, wantMethods) {
		t.Errorf("requests %q, want %q", methods, wantMethods)
	}
}

func TestDeployUsesAFunctionThatExists(t *testing.T) {
	p := &controlPlane{functions: map[string]api.Function{"hello": {Name: "hello", Runtime: "cs-python"}}}
	h := newHarness(t, p.answer)
	dir := functionDir(t, "src", map[string]string{"manifest.json": `{"runtime":"cs-python"}`, "function.py": "def handler(e, c): pass"})
	result, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{Name: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Created || result.Function.Name != "hello" || result.Alias != "" {
		t.Errorf("result %+v", result)
	}
	// Only the values that are set are sent: no limits, no alias.
	if len(p.published) != 1 || !reflect.DeepEqual(p.published[0], api.PublishVersionRequest{DraftID: "drf_1"}) {
		t.Errorf("published %+v", p.published)
	}
	if len(p.uploaded) != 2 || p.uploaded["function.py"] == nil {
		t.Errorf("uploaded %q", p.uploaded)
	}
}

func TestDeployRefusesWhatItCannotPublish(t *testing.T) {
	for _, tc := range []struct {
		name     string
		files    map[string]string
		existing api.Function
		check    func(error) bool
	}{
		{
			name: "no manifest", files: map[string]string{"function.js": "x"},
			check: func(err error) bool { return errors.Is(err, fs.ErrNotExist) },
		},
		{
			name: "a manifest that is not JSON", files: map[string]string{"manifest.json": "{", "function.js": "x"},
			check: func(err error) bool { var syntax *json.SyntaxError; return errors.As(err, &syntax) },
		},
		{
			name: "an unknown runtime", files: map[string]string{"manifest.json": `{"runtime":"cs-cobol"}`},
			check: func(err error) bool { return errors.Is(err, ErrInvalidArgument) },
		},
		{
			name: "no entry file", files: map[string]string{"manifest.json": `{"runtime":"cs-wasm"}`, "function.js": "x"},
			check: func(err error) bool { return errors.Is(err, fs.ErrNotExist) },
		},
		{
			name: "an import outside the directory", files: map[string]string{"manifest.json": `{"imports":{"x":{"path":"../secret.js"}}}`, "function.js": "x"},
			check: func(err error) bool { return err != nil && strings.Contains(err.Error(), "../secret.js") },
		},
		{
			name: "a function of another runtime", files: map[string]string{"manifest.json": `{}`, "function.js": "x"},
			existing: api.Function{Name: "reconcile", Runtime: "cs-python"},
			check: func(err error) bool {
				return errors.Is(err, ErrInvalidArgument) && strings.Contains(err.Error(), "cs-python")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}}
			if tc.existing.Name != "" {
				p.functions[tc.existing.Name] = tc.existing
			}
			h := newHarness(t, p.answer)
			dir := functionDir(t, "reconcile", tc.files)
			// A file next to the directory, which no import may read.
			if err := os.WriteFile(filepath.Join(filepath.Dir(dir), "secret.js"), []byte("secret"), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{})
			if !tc.check(err) {
				t.Fatalf("error %v", err)
			}
			for _, r := range h.requests() {
				if r.Method != http.MethodGet {
					t.Errorf("%s %s was sent", r.Method, r.Path)
				}
			}
		})
	}
}

func TestDeployReportsTheStepsItDid(t *testing.T) {
	p := &controlPlane{functions: map[string]api.Function{}, failPublish: http.StatusBadRequest}
	h := newHarness(t, p.answer)
	dir := functionDir(t, "reconcile", map[string]string{"manifest.json": `{}`, "function.js": "x"})
	result, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{})
	if ErrorCodeOf(err) != api.CodeValidationManifestInvalid || !strings.Contains(err.Error(), "publish the draft drf_1") {
		t.Fatalf("error %v", err)
	}
	if !result.Created || result.Draft.DraftID != "drf_1" || result.Version.Version != 0 {
		t.Errorf("result %+v", result)
	}
}

func TestDeployDoesNotPublishWhatItCouldNotSign(t *testing.T) {
	p := &controlPlane{functions: map[string]api.Function{}}
	h := newHarness(t, p.answer)
	dir := functionDir(t, "reconcile", map[string]string{"manifest.json": `{}`, "function.js": "x"})
	noKey := errors.New("no signing key")
	_, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{
		Sign: func(context.Context, SignRequest) (string, error) { return "", noKey },
	})
	if !errors.Is(err, noKey) || len(p.published) != 0 {
		t.Fatalf("error %v, %d publishes", err, len(p.published))
	}
}
