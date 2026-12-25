package client

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// controlPlane is a fake control plane for Deploy: it keeps the functions it
// created and answers the upload and the publish. The digest of a draft is
// the one of the server, and so is the verification of a signed publish.
type controlPlane struct {
	functions map[string]api.Function
	published []api.PublishVersionRequest
	uploaded  map[string][]byte
	draftSHA  string
	// failPublish answers the publish with this status when it is not 0.
	failPublish int
	// publicKey, when set, verifies the signature of a publish as the server
	// does, against the configuration it stores the version with.
	publicKey ed25519.PublicKey
}

// verify verifies the X-CS-Signature of a publish of function name with the
// server's own code: the configuration of the request with the manifest's
// defaults filled in, the payload of package signing, and Ed25519.
func (p *controlPlane) verify(name string, r request, req api.PublishVersionRequest) error {
	kid, sig, err := signing.ParseHeader(r.Header.Get("X-CS-Signature"))
	if err != nil {
		return err
	}
	var m domain.Manifest
	if err := json.Unmarshal(p.uploaded["manifest.json"], &m); err != nil {
		return err
	}
	cfg := serverDefaults(domainConfig(req.Config), m)
	payload, err := signing.VersionPayload(kid, p.draftSHA, "acme", "payments", name, cfg)
	if err != nil {
		return err
	}
	if !signing.Verify(payload, sig, p.publicKey) {
		return errors.New("the signature does not verify")
	}
	return nil
}

// serverDefaults fills cfg in with the manifest as the publish of the server
// does, which stores the capabilities of the manifest whatever the request
// says of them, and refuses a request that names others.
func serverDefaults(cfg domain.VersionConfig, m domain.Manifest) domain.VersionConfig {
	cfg.Capabilities = nil
	return cfg.WithManifestDefaults(m)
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
		_, sha, size, err := bundle.BuildCanonical(p.uploaded)
		if err != nil {
			writeError(w, http.StatusBadRequest, string(api.CodeValidationFailed), err.Error())
			return
		}
		p.draftSHA = sha
		writeJSON(w, http.StatusOK, api.DraftUploaded{DraftID: "drf_1", SHA256: sha, SizeBytes: size})
	case r.Method == http.MethodPost && rest == "versions":
		if p.failPublish != 0 {
			writeError(w, p.failPublish, string(api.CodeValidationManifestInvalid), "bad manifest")
			return
		}
		var req api.PublishVersionRequest
		_ = json.Unmarshal(r.Body, &req)
		if p.publicKey != nil {
			if err := p.verify(name, r, req); err != nil {
				writeError(w, http.StatusBadRequest, string(api.CodeSignatureInvalid), err.Error())
				return
			}
		}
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
"capabilities":{"kv":{"prefixes":["ctr:"],"ops":["get"]},"codeq":{"publishTopics":["jobs.*"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1500}},
"imports":{"util":{"path":"lib/util.js"},"zod":{"url":"https://mirror.example.com/zod.js"}}}`

// sameJSON reports whether a and b have the same JSON.
func sameJSON(t *testing.T, a, b any) bool {
	t.Helper()
	ra, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	rb, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return jsonEqual(t, ra, string(rb))
}

func TestDeployCreatesUploadsAndPublishes(t *testing.T) {
	p := &controlPlane{functions: map[string]api.Function{}}
	h := newHarness(t, p.answer)
	dir := functionDir(t, "reconcile", map[string]string{
		"manifest.json": jsManifest,
		"function.js":   "export default () => ({statusCode: 200})",
		"lib/util.js":   "export const x = 1",
		"README.md":     "not part of the bundle",
	})
	result, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{
		Alias: "prod",
		Config: api.VersionConfig{
			MemoryMB: 128,
			Env:      map[string]string{"LOG_LEVEL": "debug"},
			Authz:    api.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// The configuration is sent whole: the limits the options leave at 0 and
	// the capabilities they leave out are the manifest's.
	wantConfig := api.VersionConfig{
		TimeoutMS: 3000, MemoryMB: 128, MaxConcurrency: 2,
		Env: map[string]string{"LOG_LEVEL": "debug"}, Authz: api.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}},
		Capabilities: map[string]any{
			"kv":    map[string]any{"prefixes": []string{"ctr:"}, "ops": []string{"get"}},
			"codeq": map[string]any{"publish_topics": []string{"jobs.*"}},
			"http":  map[string]any{"allow_hosts": []string{"api.example.com"}, "timeout_ms": 1500},
		},
	}
	want := DeployResult{
		Function: api.Function{Tenant: "acme", Namespace: "payments", Name: "reconcile", Runtime: "cs-js", Entry: "function.js", Handler: "default"},
		Created:  true,
		Files:    []string{"function.js", "lib/util.js", "manifest.json"},
		Draft:    api.DraftUploaded{DraftID: "drf_1", SHA256: p.draftSHA, SizeBytes: result.Draft.SizeBytes},
		Version:  api.VersionPublished{Version: 7, SHA256: "abc", PublishedAtMS: 1},
		Alias:    "prod",
	}
	if !reflect.DeepEqual(result, want) || len(p.draftSHA) != 64 {
		t.Errorf("result %+v\nwant   %+v", result, want)
	}
	if string(p.uploaded["lib/util.js"]) != "export const x = 1" || string(p.uploaded["manifest.json"]) != jsManifest || len(p.uploaded) != 3 {
		t.Errorf("uploaded %q", p.uploaded)
	}
	wantPublish := api.PublishVersionRequest{DraftID: "drf_1", Alias: "prod", Config: wantConfig}
	if len(p.published) != 1 || !sameJSON(t, p.published[0], wantPublish) {
		t.Errorf("published %+v\nwant      %+v", p.published, wantPublish)
	}

	var methods []string
	for _, r := range h.requests() {
		methods = append(methods, r.Method+" "+strings.TrimPrefix(r.Path, "/v1/tenants/acme/namespaces/payments"))
		if r.Method == http.MethodPost && len(r.Header.Get("Idempotency-Key")) != 32 {
			t.Errorf("%s %s without an Idempotency-Key", r.Method, r.Path)
		}
		if r.Header.Get("X-CS-Signature") != "" {
			t.Errorf("%s %s is signed", r.Method, r.Path)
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
	// A manifest without limits or capabilities leaves them at 0 and null,
	// as the server would; no alias is sent.
	wantPublish := `{"draft_id":"drf_1","config":{"timeout_ms":0,"memory_mb":0,"max_concurrency":0,"env":null,
		"capabilities":{"codeq":{"publish_topics":null},"http":{"allow_hosts":null,"timeout_ms":0},"kv":{"ops":null,"prefixes":null}},
		"authz":{"invoke_http_roles":null,"invoke_schedule_roles":null,"invoke_cadence_roles":null}}}`
	if raw, _ := json.Marshal(p.published); len(p.published) != 1 || !jsonEqual(t, raw, "["+wantPublish+"]") {
		t.Errorf("published %s", raw)
	}
	if len(p.uploaded) != 2 || p.uploaded["function.py"] == nil {
		t.Errorf("uploaded %q", p.uploaded)
	}
}

// A deploy sends the request id of its options with each of its requests,
// as the TypeScript and Rust deploys do, and one that no header holds stops
// it before anything is sent.
func TestDeploySendsItsRequestIDWithEachRequest(t *testing.T) {
	p := &controlPlane{functions: map[string]api.Function{}}
	h := newHarness(t, p.answer)
	dir := functionDir(t, "hello", map[string]string{"manifest.json": `{"runtime":"cs-js"}`, "function.js": "export default () => 1"})
	if _, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{Alias: "prod", RequestID: "req-deploy-1"}); err != nil {
		t.Fatal(err)
	}
	got := h.requests()
	if len(got) != 4 {
		t.Fatalf("%d requests, want the read, the creation, the upload and the publish", len(got))
	}
	for _, r := range got {
		if id := r.Header.Get("X-Request-Id"); id != "req-deploy-1" {
			t.Errorf("%s %s sent the request id %q", r.Method, r.Path, id)
		}
	}

	h = newHarness(t, p.answer)
	_, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{RequestID: "req\n1"})
	if !errors.Is(err, ErrInvalidArgument) || len(h.requests()) != 0 {
		t.Errorf("error %v after %d requests, want ErrInvalidArgument before any", err, len(h.requests()))
	}
}

// A deploy names the function as its options do, or else as the manifest
// does, or else by the base name of the directory.
func TestDeployNamesTheFunction(t *testing.T) {
	for _, tc := range []struct {
		name     string
		option   string
		manifest string
		// inside is added to the path of the directory as it is.
		inside string
		want   string
	}{
		{name: "the options' before the manifest's", option: "from-options", manifest: `{"name":"from-manifest"}`, want: "from-options"},
		{name: "the manifest's before the directory's", manifest: `{"name":"from-manifest"}`, want: "from-manifest"},
		{name: "the directory's without one in the manifest", manifest: `{}`, want: "from-directory"},
		{name: "the directory's when the manifest's is blank", manifest: `{"name":"  "}`, want: "from-directory"},
		{name: "the directory's when the manifest's is null", manifest: `{"name":null}`, want: "from-directory"},
		{name: "the directory's by its absolute path", manifest: `{}`, inside: "/lib/..", want: "from-directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}}
			h := newHarness(t, p.answer)
			dir := functionDir(t, "from-directory", map[string]string{"manifest.json": tc.manifest, "function.js": "x", "lib/notes.txt": "x"})
			result, err := h.c.Functions.Deploy(context.Background(), dir+tc.inside, DeployOptions{Name: tc.option})
			if err != nil {
				t.Fatal(err)
			}
			if result.Function.Name != tc.want || !result.Created {
				t.Errorf("deployed %+v, want the new function %s", result.Function, tc.want)
			}
			const fns = "/v1/tenants/acme/namespaces/payments/functions"
			var paths []string
			for _, r := range h.requests() {
				paths = append(paths, r.Method+" "+strings.TrimPrefix(r.Path, fns))
			}
			want := []string{"GET /" + tc.want, "POST ", "PUT /" + tc.want + "/draft", "POST /" + tc.want + "/versions"}
			if !reflect.DeepEqual(paths, want) {
				t.Errorf("requests %q, want %q", paths, want)
			}
		})
	}
}

// The base name of a directory is that of its absolute path: the function
// of "." is named after the working directory.
func TestDeployOfTheWorkingDirectoryTakesItsName(t *testing.T) {
	p := &controlPlane{functions: map[string]api.Function{}}
	h := newHarness(t, p.answer)
	t.Chdir(functionDir(t, "here", map[string]string{"manifest.json": `{}`, "function.js": "x"}))
	result, err := h.c.Functions.Deploy(context.Background(), ".", DeployOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if result.Function.Name != "here" {
		t.Errorf("deployed %+v, want the function here", result.Function)
	}
}

// A directory without a base name, the root, names no function.
func TestTheRootDirectoryNamesNoFunction(t *testing.T) {
	root := string(filepath.Separator)
	if name, err := functionName(DeployOptions{}, manifest{}, root); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("named %q (%v)", name, err)
	}
	if name, err := functionName(DeployOptions{}, manifest{Name: "hello"}, root); err != nil || name != "hello" {
		t.Fatalf("with a name in the manifest: %q (%v)", name, err)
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
			name: "a name that is not a string", files: map[string]string{"manifest.json": `{"name":5}`, "function.js": "x"},
			check: func(err error) bool { var kind *json.UnmarshalTypeError; return errors.As(err, &kind) },
		},
		{
			name: "a null in a list", files: map[string]string{"manifest.json": `{"capabilities":{"kv":{"prefixes":["a/",null]}}}`, "function.js": "x"},
			check: func(err error) bool { return err != nil && strings.Contains(err.Error(), "null") },
		},
		{
			name: "a null among the Cadence domains", files: map[string]string{"manifest.json": `{"capabilities":{"cadence":{"domains":["orders",null]}}}`, "function.js": "x"},
			check: func(err error) bool { return err != nil && strings.Contains(err.Error(), "null") },
		},
		{
			name: "Cadence domains that are not a list", files: map[string]string{"manifest.json": `{"capabilities":{"cadence":{"domains":"orders"}}}`, "function.js": "x"},
			check: func(err error) bool { var kind *json.UnmarshalTypeError; return errors.As(err, &kind) },
		},
		{
			name: "a Cadence that is not an object", files: map[string]string{"manifest.json": `{"capabilities":{"cadence":["orders"]}}`, "function.js": "x"},
			check: func(err error) bool { var kind *json.UnmarshalTypeError; return errors.As(err, &kind) },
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

// No file of the bundle is read through a symbolic link that leads out of
// the directory: the function of a repository from somewhere else would send
// a file of this machine as its code.
func TestDeployReadsNoFileThroughALinkOutOfTheDirectory(t *testing.T) {
	const secret = "a file of this machine"
	for _, tc := range []struct {
		name  string
		files map[string]string
		// link is made in the directory, to target.
		link, target string
		// uploaded is the content of function.js when the deploy is not
		// refused.
		uploaded string
	}{
		{
			name:  "the entry file",
			files: map[string]string{"manifest.json": `{}`},
			link:  "function.js", target: filepath.Join("..", "secret.js"),
		},
		{
			name:  "the manifest",
			files: map[string]string{"function.js": "x"},
			link:  "manifest.json", target: filepath.Join("..", "manifest.json"),
		},
		{
			name:  "a directory on the way to an import",
			files: map[string]string{"manifest.json": `{"imports":{"x":{"path":"lib/secret.js"}}}`, "function.js": "x"},
			link:  "lib", target: filepath.Join("..", "lib"),
		},
		{
			name:  "a link that stays inside is followed",
			files: map[string]string{"manifest.json": `{}`, "src/function.js": "inside"},
			link:  "function.js", target: filepath.Join("src", "function.js"),
			uploaded: "inside",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}}
			h := newHarness(t, p.answer)
			dir := functionDir(t, "reconcile", tc.files)
			// What the links lead to, next to the directory.
			parent := filepath.Dir(dir)
			for file, data := range map[string]string{"secret.js": secret, "manifest.json": `{}`, "lib/secret.js": secret} {
				path := filepath.Join(parent, filepath.FromSlash(file))
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Symlink(tc.target, filepath.Join(dir, tc.link)); err != nil {
				t.Skipf("this system makes no symbolic link: %v", err)
			}
			_, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{})
			if tc.uploaded != "" {
				if err != nil || string(p.uploaded["function.js"]) != tc.uploaded {
					t.Fatalf("uploaded %q (%v), want %q", p.uploaded["function.js"], err, tc.uploaded)
				}
				return
			}
			var refused *fs.PathError
			if !errors.As(err, &refused) {
				t.Fatalf("error %v, want the refusal of the path", err)
			}
			if sent := h.requests(); len(sent) != 0 {
				t.Errorf("%d requests were sent", len(sent))
			}
		})
	}
}

// The server takes a file of a bundle only under a clean relative path, and
// reads an import by its path as the manifest writes it. An import whose
// path is no such name is refused before anything is sent, in the words the
// three SDKs share.
func TestDeployRefusesAnImportThatIsNoCleanRelativePath(t *testing.T) {
	for _, path := range []string{"./lib/x.js", "lib/../lib/x.js", "../secret.js", "/etc/hosts", "lib//x.js", "lib/./x.js", `lib\x.js`, "lib/"} {
		t.Run(path, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}}
			h := newHarness(t, p.answer)
			manifest, err := json.Marshal(map[string]any{"imports": map[string]any{"util": map[string]string{"path": path}}})
			if err != nil {
				t.Fatal(err)
			}
			dir := functionDir(t, "reconcile", map[string]string{"manifest.json": string(manifest), "function.js": "x", "lib/x.js": "x"})
			_, err = h.c.Functions.Deploy(context.Background(), dir, DeployOptions{})
			want := fmt.Sprintf("the import %q names %q, which is not a clean relative path inside the function directory: the server refuses such a file name", "util", path)
			if !errors.Is(err, ErrInvalidArgument) || !strings.HasSuffix(err.Error(), want) {
				t.Fatalf("error %v\nwant an invalid argument that ends in: %s", err, want)
			}
			if sent := h.requests(); len(sent) != 0 {
				t.Errorf("%d requests were sent", len(sent))
			}
		})
	}
}

// An import whose path is blank names no file, as on the server.
func TestDeployReadsNoFileForAnImportWithABlankPath(t *testing.T) {
	p := &controlPlane{functions: map[string]api.Function{}}
	h := newHarness(t, p.answer)
	dir := functionDir(t, "reconcile", map[string]string{
		"manifest.json": `{"imports":{"zod":{"path":"  ","url":"https://mirror.example.com/zod.js"}}}`,
		"function.js":   "x",
	})
	result, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{})
	if err != nil || !reflect.DeepEqual(result.Files, []string{"function.js", "manifest.json"}) {
		t.Fatalf("deployed %q (%v)", result.Files, err)
	}
}

// The paths an import may name are the names the server takes a file of a
// bundle under.
func TestTheCleanRelativePathsAreTheFileNamesOfTheServer(t *testing.T) {
	for _, name := range []string{
		"lib/x.js", "x.js", "a/b/c.d", "lib/..x.js", "lib/x..js", ".hidden", "lib/.hidden", "...", "a b/c",
		"", ".", "..", "./x.js", "../x.js", "lib/../x.js", "lib/./x.js", "lib//x.js", "/x.js", "lib/", `lib\x.js`, "lib/..",
	} {
		_, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": []byte(`{}`), "function.js": []byte("x"), name: []byte("x")})
		if got, want := cleanRelative(name), err == nil; got != want {
			t.Errorf("cleanRelative(%q) = %v, and the server takes the name: %v (%v)", name, got, want, err)
		}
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

// The signature covers the configuration the server stores the version with,
// which the server rebuilds from the request and the manifest: the client
// must sign exactly that, capabilities included.
func TestDeploySignsWhatTheServerVerifies(t *testing.T) {
	pair := signing.Generate()
	files := map[string]string{
		"manifest.json": `{"runtime":"cs-js","limits":{"timeoutMs":3000,"memoryMb":64},
			"capabilities":{"kv":{"prefixes":["ctr:"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1500}}}`,
		"function.js": "export default () => ({statusCode: 200})",
	}
	for _, tc := range []struct {
		name   string
		config api.VersionConfig
	}{
		{"the manifest's capabilities", api.VersionConfig{Authz: api.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}}}},
		{"the manifest's capabilities repeated by the options", api.VersionConfig{
			MaxConcurrency: 3, Env: map[string]string{"MODE": "olá"}, Secrets: []string{"DB=vault/db#url"},
			Capabilities: map[string]any{
				"kv":    map[string]any{"prefixes": []any{"ctr:"}, "ops": nil},
				"codeq": map[string]any{"publish_topics": nil},
				"http":  map[string]any{"allow_hosts": []any{"api.example.com"}, "timeout_ms": 1500.0},
			},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}, publicKey: pair.Public}
			h := newHarness(t, p.answer)
			var signed SignRequest
			sign := Ed25519Signer("kid_test", pair.Private)
			result, err := h.c.Functions.Deploy(context.Background(), functionDir(t, "reconcile", files), DeployOptions{
				Config: tc.config,
				Sign: func(ctx context.Context, req SignRequest) (string, error) {
					signed = req
					return sign(ctx, req)
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if signed.Tenant != "acme" || signed.Namespace != "payments" || signed.Function != "reconcile" || signed.Draft != result.Draft {
				t.Errorf("signed %+v", signed)
			}
			if len(p.published) != 1 || !sameJSON(t, p.published[0].Config, signed.Config) {
				t.Errorf("the publish sent %+v, and the signer signed %+v", p.published, signed.Config)
			}
		})
	}

	// The server refuses a signature of another key, so the check above is
	// one.
	p := &controlPlane{functions: map[string]api.Function{}, publicKey: pair.Public}
	h := newHarness(t, p.answer)
	_, err := h.c.Functions.Deploy(context.Background(), functionDir(t, "reconcile", files), DeployOptions{
		Sign: Ed25519Signer("kid_test", signing.Generate().Private),
	})
	if ErrorCodeOf(err) != api.CodeSignatureInvalid {
		t.Fatalf("a signature of another key: %v", err)
	}
}

// The functions a manifest lets its function call are in the capabilities
// the publish takes from it, and so in what a signature covers: what Deploy
// signs is what the server verifies, with them and without them.
func TestDeploySignsTheFunctionsAManifestMayCall(t *testing.T) {
	pair := signing.Generate()
	manifest := func(invoke string) string {
		return `{"runtime":"cs-js","limits":{"timeoutMs":3000,"memoryMb":64},` +
			`"capabilities":{"kv":{"prefixes":["ctr:"]},"http":{"allowHosts":[],"timeoutMs":1500}` + invoke + `}}`
	}
	for _, tc := range []struct {
		name, invoke string
		want         any
	}{
		{"none", ``, nil},
		{"an empty list", `,"invoke":{"functions":[]}`, nil},
		{"two functions", `,"invoke":{"functions":["notify","billing/charge"]}`, map[string]any{"functions": []any{"notify", "billing/charge"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}, publicKey: pair.Public}
			h := newHarness(t, p.answer)
			files := map[string]string{"manifest.json": manifest(tc.invoke), "function.js": "export default () => ({statusCode: 200})"}
			_, err := h.c.Functions.Deploy(context.Background(), functionDir(t, "reconcile", files), DeployOptions{Sign: Ed25519Signer("kid_test", pair.Private)})
			if err != nil {
				t.Fatal(err)
			}
			var sent map[string]any
			raw, _ := json.Marshal(p.published[0].Config.Capabilities)
			_ = json.Unmarshal(raw, &sent)
			if got := sent["invoke"]; !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("published capabilities.invoke %#v, want %#v", got, tc.want)
			}
		})
	}
}

// A signature covers a durability of async, which the publish takes from the
// manifest when the options name none: what Deploy signs is what the server
// verifies, wherever the durability comes from.
func TestDeploySignsTheDurability(t *testing.T) {
	pair := signing.Generate()
	manifest := func(durability string) string {
		return `{"runtime":"cs-js","limits":{"timeoutMs":3000,"memoryMb":64},` + durability +
			`"capabilities":{"kv":{"prefixes":["ctr:"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1500}}}`
	}
	for _, tc := range []struct {
		name, manifest, given, want string
	}{
		{"named nowhere", manifest(""), "", ""},
		{"named by the manifest", manifest(`"durability":"async",`), "", api.DurabilityAsync},
		{"named by the options", manifest(""), api.DurabilityAsync, api.DurabilityAsync},
		{"the options have the say", manifest(`"durability":"async",`), api.DurabilitySync, api.DurabilitySync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}, publicKey: pair.Public}
			h := newHarness(t, p.answer)
			files := map[string]string{"manifest.json": tc.manifest, "function.js": "export default () => ({statusCode: 200})"}
			_, err := h.c.Functions.Deploy(context.Background(), functionDir(t, "reconcile", files), DeployOptions{
				Config: api.VersionConfig{Durability: tc.given},
				Sign:   Ed25519Signer("kid_test", pair.Private),
			})
			if err != nil {
				t.Fatal(err)
			}
			if got := p.published[0].Config.Durability; got != tc.want {
				t.Fatalf("published the durability %q, want %q", got, tc.want)
			}
		})
	}
}

// A signature covers a sampling policy, which the publish takes from the
// manifest when the options name none: what Deploy signs is what the server
// verifies, wherever the policy comes from.
func TestDeploySignsTheSampling(t *testing.T) {
	pair := signing.Generate()
	manifest := func(sampling string) string {
		return `{"runtime":"cs-js","limits":{"timeoutMs":3000,"memoryMb":64},` + sampling +
			`"capabilities":{"kv":{"prefixes":["ctr:"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1500}}}`
	}
	tail := &api.SamplingPolicy{Mode: api.SamplingTail, TailOnError: true, TailOnSlowMs: 250}
	head := &api.SamplingPolicy{Mode: api.SamplingHead, HeadPerMinute: 10}
	for _, tc := range []struct {
		name, manifest string
		given, want    *api.SamplingPolicy
	}{
		{"named nowhere", manifest(""), nil, nil},
		{"named by the manifest", manifest(`"sampling":{"mode":"tail","tailOnError":true,"tailOnSlowMs":250},`), nil, tail},
		{"named by the options", manifest(""), head, head},
		{"the options have the say", manifest(`"sampling":{"mode":"tail","tailOnError":true},`), head, head},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}, publicKey: pair.Public}
			h := newHarness(t, p.answer)
			files := map[string]string{"manifest.json": tc.manifest, "function.js": "export default () => ({statusCode: 200})"}
			_, err := h.c.Functions.Deploy(context.Background(), functionDir(t, "reconcile", files), DeployOptions{
				Config: api.VersionConfig{Sampling: tc.given},
				Sign:   Ed25519Signer("kid_test", pair.Private),
			})
			if err != nil {
				t.Fatal(err)
			}
			if got := p.published[0].Config.Sampling; !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("published the sampling %+v, want %+v", got, tc.want)
			}
		})
	}
}

// A signature covers live logs, which the publish takes from the manifest
// when the options name none: what Deploy signs is what the server verifies,
// wherever the logs come from.
func TestDeploySignsTheLogs(t *testing.T) {
	pair := signing.Generate()
	manifest := func(logs string) string {
		return `{"runtime":"cs-js","limits":{"timeoutMs":3000,"memoryMb":64},` + logs +
			`"capabilities":{"kv":{"prefixes":["ctr:"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1500}}}`
	}
	for _, tc := range []struct {
		name, manifest, given, want string
	}{
		{"named nowhere", manifest(""), "", ""},
		{"named by the manifest", manifest(`"logs":"live",`), "", api.LogsLive},
		{"named by the options", manifest(""), api.LogsLive, api.LogsLive},
		{"the options have the say", manifest(`"logs":"live",`), api.LogsEnd, api.LogsEnd},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}, publicKey: pair.Public}
			h := newHarness(t, p.answer)
			files := map[string]string{"manifest.json": tc.manifest, "function.js": "export default () => ({statusCode: 200})"}
			_, err := h.c.Functions.Deploy(context.Background(), functionDir(t, "reconcile", files), DeployOptions{
				Config: api.VersionConfig{Logs: tc.given},
				Sign:   Ed25519Signer("kid_test", pair.Private),
			})
			if err != nil {
				t.Fatal(err)
			}
			if got := p.published[0].Config.Logs; got != tc.want {
				t.Fatalf("published the logs %q, want %q", got, tc.want)
			}
		})
	}
}

// The publish adds the imports to the bundle, so no client can sign it
// before: Deploy refuses before it sends anything.
func TestDeployRefusesToSignImports(t *testing.T) {
	p := &controlPlane{functions: map[string]api.Function{}}
	h := newHarness(t, p.answer)
	dir := functionDir(t, "reconcile", map[string]string{
		"manifest.json": `{"imports":{"util":{"path":"lib/util.js"}}}`, "function.js": "x", "lib/util.js": "y",
	})
	_, err := h.c.Functions.Deploy(context.Background(), dir, DeployOptions{Sign: Ed25519Signer("kid_test", wikiSeed())})
	if !errors.Is(err, ErrNotSignable) || !strings.Contains(err.Error(), "imports") {
		t.Fatalf("error %v", err)
	}
	if len(h.requests()) != 0 {
		t.Errorf("%d requests were sent", len(h.requests()))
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

// The Cadence domains a manifest lets its function use are in the
// capabilities the publish takes from it, and so in what a signature covers:
// what Deploy signs is what the server verifies, with them and without them.
// A manifest that lists none publishes the capabilities it published before.
func TestDeploySignsTheCadenceDomainsOfAManifest(t *testing.T) {
	pair := signing.Generate()
	manifest := func(cadence string) string {
		return `{"runtime":"cs-js","limits":{"timeoutMs":3000,"memoryMb":64},` +
			`"capabilities":{"kv":{"prefixes":["ctr:"]},"http":{"allowHosts":[],"timeoutMs":1500}` + cadence + `}}`
	}
	for _, tc := range []struct {
		name, cadence string
		want          any
	}{
		{"none", ``, nil},
		{"null", `,"cadence":null`, nil},
		{"null domains", `,"cadence":{"domains":null}`, nil},
		{"an empty list", `,"cadence":{"domains":[]}`, nil},
		{"two domains", `,"cadence":{"domains":["orders","billing"]}`, map[string]any{"domains": []any{"orders", "billing"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &controlPlane{functions: map[string]api.Function{}, publicKey: pair.Public}
			h := newHarness(t, p.answer)
			files := map[string]string{"manifest.json": manifest(tc.cadence), "function.js": "export default () => ({statusCode: 200})"}
			_, err := h.c.Functions.Deploy(context.Background(), functionDir(t, "reconcile", files), DeployOptions{Sign: Ed25519Signer("kid_test", pair.Private)})
			if err != nil {
				t.Fatal(err)
			}
			var sent map[string]any
			raw, _ := json.Marshal(p.published[0].Config.Capabilities)
			_ = json.Unmarshal(raw, &sent)
			if got, named := sent["cadence"]; !reflect.DeepEqual(got, tc.want) || named != (tc.want != nil) {
				t.Fatalf("published capabilities.cadence %#v, want %#v", got, tc.want)
			}
		})
	}
}
