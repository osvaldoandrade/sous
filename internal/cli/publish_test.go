package cli

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/signing"
)

const helloManifest = `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
"limits":{"timeoutMs":3000,"memoryMb":64,"maxConcurrency":1},
"capabilities":{"kv":{"prefixes":["k:"],"ops":["get"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}}}`

// helloDir writes the function hello into a directory of the test.
func helloDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "hello")
	writeFile(t, filepath.Join(dir, "manifest.json"), helloManifest)
	writeFile(t, filepath.Join(dir, "function.js"), `export default async function() { return {statusCode: 200} }`)
	writeFile(t, filepath.Join(dir, "README.md"), "not sent")
	return dir
}

// keyPair writes a key file as cs signing-key rotate --out does, and
// returns it with its public key.
func keyPair(t *testing.T) (string, []byte) {
	t.Helper()
	pair := signing.Generate()
	raw, err := json.Marshal(api.RotatedSigningKey{KID: "kid_0123456789ab", Algorithm: "ed25519", PublicKey: pair.Public, PrivateKey: pair.Private})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "acme.key")
	writeFile(t, path, string(raw))
	return path, pair.Public
}

// verify checks the X-CS-Signature of a publish as the control plane does:
// over the sha256 of the draft, the function and the configuration of the
// publish with the manifest's limits and capabilities filled in.
func verify(t *testing.T, header, sha, function, body string, public []byte) {
	t.Helper()
	kid, sig, err := signing.ParseHeader(header)
	if err != nil || kid != "kid_0123456789ab" {
		t.Fatalf("header %q: %v", header, err)
	}
	var req struct {
		Config domain.VersionConfig `json:"config"`
	}
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatal(err)
	}
	m, err := domain.ParseManifest([]byte(helloManifest))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := signing.VersionPayload(kid, sha, "acme", "default", function, req.Config.WithManifestDefaults(m))
	if err != nil {
		t.Fatal(err)
	}
	if !signing.Verify(payload, sig, public) {
		t.Fatal("the signature does not verify")
	}
}

const sha = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestPublishUploadsAndPublishesSigned(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	fake.on("GET", nsPath+"/functions/hello", 200, `{"function":{"name":"hello","runtime":"cs-js"}}`)
	fake.on("PUT", nsPath+"/functions/hello/draft", 200, `{"draft_id":"d1","sha256":"`+sha+`","size_bytes":10,"expires_at_ms":1}`)
	fake.on("POST", nsPath+"/functions/hello/versions", 201, `{"version":4,"sha256":"`+sha+`","published_at_ms":1}`)
	key, public := keyPair(t)
	out := h.ok("publish", "hello", helloDir(t), "--alias", "prod", "--invoke-http-roles", "cs:function:invoke:api,cs:function:invoke:http",
		"--env", "MODE=prod", "--memory-mb", "128", "--sign-key", key, "-o", "json")
	var got published
	if err := json.Unmarshal([]byte(out), &got); err != nil || got.Version != 4 || got.DraftID != "d1" || got.Alias != "prod" {
		t.Fatalf("printed %q (%v)", out, err)
	}
	var draft api.UploadDraftRequest
	if err := json.Unmarshal([]byte(fake.only("PUT", nsPath+"/functions/hello/draft").Body), &draft); err != nil || len(draft.Files) != 2 || draft.Files["README.md"] != "" {
		t.Fatalf("uploaded %v (%v)", draft.Files, err)
	}
	req := fake.only("POST", nsPath+"/functions/hello/versions")
	var body api.PublishVersionRequest
	if err := json.Unmarshal([]byte(req.Body), &body); err != nil {
		t.Fatal(err)
	}
	if body.DraftID != "d1" || body.Alias != "prod" || body.Config.MemoryMB != 128 || body.Config.TimeoutMS != 3000 || body.Config.Env["MODE"] != "prod" ||
		len(body.Config.Authz.InvokeHTTPRoles) != 2 || body.Config.Capabilities == nil || req.Header.Get("Idempotency-Key") == "" {
		t.Fatalf("published %+v", body)
	}
	// The function exists, so the publish made none.
	if len(fake.requests("POST", nsPath+"/functions")) != 0 {
		t.Fatal("cs publish created the function")
	}
	verify(t, req.Header.Get("X-CS-Signature"), sha, "hello", req.Body, public)
}

func TestDeploy(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	fake.on("POST", nsPath+"/functions", 201, `{"tenant":"acme","namespace":"default","name":"hello","runtime":"cs-js"}`)
	fake.on("PUT", nsPath+"/functions/hello/draft", 200, `{"draft_id":"d1","sha256":"`+sha+`"}`)
	fake.on("POST", nsPath+"/functions/hello/versions", 201, `{"version":1,"sha256":"`+sha+`"}`)
	key, public := keyPair(t)
	out := h.ok("fn", "deploy", helloDir(t), "--alias", "prod", "--sign-key", key, "-o", "json")
	var got deployed
	if err := json.Unmarshal([]byte(out), &got); err != nil || !got.Created || got.Version != 1 || got.Alias != "prod" || list(got.Files) != "function.js,manifest.json" {
		t.Fatalf("printed %q (%v)", out, err)
	}
	if body := fake.only("POST", nsPath+"/functions").Body; !strings.Contains(body, `"name":"hello","runtime":"cs-js"`) {
		t.Fatalf("created %s", body)
	}
	req := fake.only("POST", nsPath+"/functions/hello/versions")
	verify(t, req.Header.Get("X-CS-Signature"), sha, "hello", req.Body, public)
	// Another name, and the namespace of the flag.
	fake.on("GET", tenantPath+"/namespaces/pay/functions/greeter", 200, `{"function":{"name":"greeter","runtime":"cs-js"}}`)
	fake.on("PUT", tenantPath+"/namespaces/pay/functions/greeter/draft", 200, `{"draft_id":"d2","sha256":"`+sha+`"}`)
	fake.on("POST", tenantPath+"/namespaces/pay/functions/greeter/versions", 201, `{"version":7}`)
	if out := h.ok("fn", "deploy", helloDir(t), "--name", "greeter", "-n", "pay"); !strings.Contains(out, "7") {
		t.Fatalf("printed %q", out)
	}
}

// cs fn deploy names the function as its manifest does, before the name of
// the directory, and as --name does before both.
func TestDeployNamesTheFunctionAsItsManifestDoes(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	// A copy of the function greeter, in a directory of another name.
	dir := filepath.Join(t.TempDir(), "copy")
	writeFile(t, filepath.Join(dir, "manifest.json"), strings.Replace(helloManifest, `{"schema"`, `{"name":"greeter","schema"`, 1))
	writeFile(t, filepath.Join(dir, "function.js"), `export default async function() { return {statusCode: 200} }`)
	for _, tt := range []struct {
		args []string
		want string
	}{
		{[]string{"fn", "deploy", dir}, "greeter"},
		{[]string{"fn", "deploy", dir, "--name", "other"}, "other"},
	} {
		fake.on("GET", nsPath+"/functions/"+tt.want, 200, `{"function":{"name":"`+tt.want+`","runtime":"cs-js"}}`)
		fake.on("PUT", nsPath+"/functions/"+tt.want+"/draft", 200, `{"draft_id":"d1","sha256":"`+sha+`"}`)
		fake.on("POST", nsPath+"/functions/"+tt.want+"/versions", 201, `{"version":3}`)
		var got deployed
		if err := json.Unmarshal([]byte(h.ok(append(tt.args, "-o", "json")...)), &got); err != nil || got.Function != tt.want || got.Version != 3 {
			t.Fatalf("cs %s printed %+v (%v), want the function %s", strings.Join(tt.args, " "), got, err, tt.want)
		}
	}
	if sent := len(fake.requests("GET", nsPath+"/functions/copy")); sent != 0 {
		t.Fatalf("cs fn deploy asked for the function of the name of the directory %d times", sent)
	}
}

// A publish makes a version of a function that is there.
func TestPublishOfAFunctionThatIsNotThere(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	r := h.run("publish", "helo", helloDir(t))
	if r.code != failure.ExitUsage || !strings.Contains(r.stderr, `error: no function "helo" in namespace default`) || !strings.Contains(r.stderr, "cs fn deploy") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
	if len(fake.requests("POST", nsPath+"/functions"))+len(fake.requests("PUT", nsPath+"/functions/helo/draft")) != 0 {
		t.Fatal("cs publish sent the function")
	}
}

func TestSigningRefusesWhatItCannotSign(t *testing.T) {
	h := newHarness(t)
	fake := newFakeAPI(t)
	h.login(fake)
	fake.on("GET", nsPath+"/functions/hello", 200, `{"function":{"name":"hello","runtime":"cs-js"}}`)
	notAKey := filepath.Join(t.TempDir(), "k")
	writeFile(t, notAKey, `{"kid":"x"}`)
	if r := h.run("publish", "hello", helloDir(t), "--sign-key", notAKey); r.code != 1 || !strings.Contains(r.stderr, "is not a signing key") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
	key, _ := keyPair(t)
	dir := helloDir(t)
	writeFile(t, filepath.Join(dir, "manifest.json"), strings.Replace(helloManifest, `"handler":"default",`, `"handler":"default","imports":{"lib":{"path":"function.js"}},`, 1))
	fake.on("PUT", nsPath+"/functions/hello/draft", 200, `{"draft_id":"d1","sha256":"`+sha+`"}`)
	for _, args := range [][]string{{"publish", "hello", dir}, {"fn", "deploy", dir, "--name", "hello"}} {
		r := h.run(append(args, "--sign-key", key)...)
		if r.code != failure.ExitUsage || !strings.Contains(r.stderr, "error: the publish cannot be signed") || !strings.Contains(r.stderr, "declares imports") {
			t.Fatalf("cs %s: exit %d: %q", strings.Join(args, " "), r.code, r.stderr)
		}
	}
	// Nothing was sent: not the draft, not the version.
	if len(fake.requests("PUT", nsPath+"/functions/hello/draft"))+len(fake.requests("POST", nsPath+"/functions/hello/versions")) != 0 {
		t.Fatal("sent what it could not sign")
	}
	// A key file whose key has a size of no Ed25519 key.
	badSize := filepath.Join(t.TempDir(), "k")
	writeFile(t, badSize, `{"kid":"kid_0123456789ab","private_key":"`+base64.StdEncoding.EncodeToString([]byte("short"))+`"}`)
	fake.on("POST", nsPath+"/functions/hello/versions", 201, `{"version":2}`)
	if r := h.run("publish", "hello", helloDir(t), "--sign-key", badSize); r.code != failure.ExitUsage || !strings.Contains(r.stderr, "error: the publish cannot be signed") {
		t.Fatalf("a key of the wrong size: exit %d: %q", r.code, r.stderr)
	}
	if len(fake.requests("POST", nsPath+"/functions/hello/versions")) != 0 {
		t.Fatal("published what it could not sign")
	}
}

func TestRollback(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantTo   string
		wantCode int
	}{
		{"to the version before", []string{"fn", "rollback", "hello"}, `{"version":3}`, 0},
		{"to a version named", []string{"fn", "rollback", "hello", "--to", "1"}, `{"version":1}`, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			h.login(fake)
			fake.on("GET", nsPath+"/functions/hello/aliases/prod", 200, `{"alias":"prod","version":5}`)
			fake.on("GET", nsPath+"/functions/hello/versions", 200, `{"items":[{"version":6},{"version":5},{"version":3},{"version":1}],"next_cursor":""}`)
			fake.on("PUT", nsPath+"/functions/hello/aliases/prod", 200, `{"alias":"prod","version":3}`)
			r := h.run(tt.args...)
			if r.code != tt.wantCode || fake.only("PUT", nsPath+"/functions/hello/aliases/prod").Body != tt.wantTo {
				t.Fatalf("exit %d: %s%s", r.code, r.stdout, r.stderr)
			}
		})
	}
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	fake.on("GET", nsPath+"/functions/hello/aliases/prod", 200, `{"alias":"prod","version":1}`)
	fake.on("GET", nsPath+"/functions/hello/versions", 200, `{"items":[{"version":1}],"next_cursor":""}`)
	if r := h.run("fn", "rollback", "hello"); r.code != failure.ExitUsage || !strings.Contains(r.stderr, "hello@prod points at version 1, and no version is older") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
}

func TestRotateWritesTheKeyToAFileOfItsOwn(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	private := base64.StdEncoding.EncodeToString([]byte("private"))
	fake.on("POST", tenantPath+"/signing-keys/rotate", 200, `{"kid":"kid_1","algorithm":"ed25519","public_key":"AAAA","private_key":"`+private+`","created_at_ms":1}`)
	out := filepath.Join(t.TempDir(), "keys", "acme.key")
	printed := h.ok("signing-key", "rotate", "--out", out)
	if strings.Contains(printed, private) || !strings.Contains(printed, "kid_1") {
		t.Fatalf("printed %q", printed)
	}
	info, err := os.Stat(out)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("%v %v", info, err)
	}
	raw, _ := os.ReadFile(out)
	var key api.RotatedSigningKey
	if err := json.Unmarshal(raw, &key); err != nil || key.KID != "kid_1" || string(key.PrivateKey) != "private" {
		t.Fatalf("wrote %s", raw)
	}
	// An existing file is not replaced, and the rotation is not made.
	if r := h.run("signing-key", "rotate", "--out", out); r.code != 1 || !strings.Contains(r.stderr, "could not create") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
	if n := len(fake.requests("POST", tenantPath+"/signing-keys/rotate")); n != 1 {
		t.Fatalf("%d rotations", n)
	}
	// Without --out the private key is printed: it is nowhere else.
	if printed := h.ok("signing-key", "rotate"); !strings.Contains(printed, private) {
		t.Fatalf("printed %q", printed)
	}
}

func TestDoctorChecksTheServer(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	token := h.login(fake)
	fake.on("GET", "/healthz", 200, `{"status":"ok"}`)
	fake.on("GET", "/readyz", 503, `{"error":{"code":"CS_STORAGE_UNAVAILABLE","message":"cefasdb is down"}}`)
	fake.on("GET", "/v1/info", 200, `{"version":"v1.2.3","api_version":"v1"}`)
	fake.whoami(token)
	fake.tikti(jwt("apikey:1", h.now.Add(time.Hour)))
	h.path["python3"] = "/usr/bin/python3"
	r := h.run("doctor", "-o", "json")
	var checks []check
	if err := json.Unmarshal([]byte(r.stdout), &checks); err != nil {
		t.Fatalf("%v: %q", err, r.stdout)
	}
	status := map[string]string{}
	for _, c := range checks {
		status[c.Name] = c.Status
	}
	want := map[string]string{"profile": "pass", "control-plane": "pass", "ready": "fail", "session": "pass", "tikti": "pass", "python3": "pass", "runtime": "pass", "config-dir": "pass"}
	for name, s := range want {
		if status[name] != s {
			t.Errorf("%s: %s, want %s (%+v)", name, status[name], s, checks)
		}
	}
	if r.code != failure.ExitRetry || !strings.Contains(r.stderr, "the check ready failed") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
}
