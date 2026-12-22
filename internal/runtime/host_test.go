package runtime

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// testHost is the host of an invocation of tenant t_abc123 with caps.
func testHost(ctx context.Context, caps domain.ManifestCapabilities, s Services) *Host {
	if s.KV == nil {
		s.KV = NewMemoryKV()
	}
	if s.CodeQ == nil {
		s.CodeQ = NopCodeQ{}
	}
	if s.MaxLogBytes == 0 {
		s.MaxLogBytes = DefaultMaxLogBytes
	}
	return NewHost(ctx, s, caps, invocationReq("api", nil, time.Now().Add(time.Second)))
}

// code is the code of the platform err carries, or "".
func code(err error) cserrors.Code {
	var coded *cserrors.CSError
	if errors.As(err, &coded) {
		return coded.Code
	}
	return ""
}

// The host refuses a call on a key unless the manifest grants its op on a
// prefix of the key.
func TestTheHostChecksKVCalls(t *testing.T) {
	h := testHost(t.Context(), domain.ManifestCapabilities{KV: domain.ManifestKVCaps{
		Prefixes: []string{"ctr:", "ledger:"},
		Ops:      []string{"get", "set"},
	}}, Services{})
	ctx := t.Context()
	for _, tc := range []struct {
		name string
		call func() error
		want bool
	}{
		{"get", func() error { _, _, err := h.KVGet(ctx, "ctr:hits"); return err }, true},
		{"set", func() error { return h.KVSet(ctx, "ledger:audit", "1", 0) }, true},
		{"del, an op not granted", func() error { return h.KVDel(ctx, "ctr:hits") }, false},
		{"get, a prefix not granted", func() error { _, _, err := h.KVGet(ctx, "denied:key"); return err }, false},
		{"set, the prefix itself", func() error { return h.KVSet(ctx, "ctr:", "1", 0) }, true},
	} {
		err := tc.call()
		if (err == nil) != tc.want || err != nil && code(err) != cserrors.CSRuntimeCapDenied {
			t.Errorf("%s: %v, want allowed=%v", tc.name, err, tc.want)
		}
	}
}

// The keys of the host are the tenant's, and a value read back is the
// JSON text it was stored as.
func TestTheHostConfinesKeysToTheTenant(t *testing.T) {
	kv := NewMemoryKV()
	caps := domain.ManifestCapabilities{KV: domain.ManifestKVCaps{Prefixes: []string{"ctr:"}, Ops: domain.KVOps}}
	h := testHost(t.Context(), caps, Services{KV: kv})
	if err := h.KVSet(t.Context(), "ctr:a", `{"n":1}`, 0); err != nil {
		t.Fatal(err)
	}
	if v, _ := kv.Get(t.Context(), "t_abc123", "ctr:a"); v != `{"n":1}` {
		t.Fatalf("stored %q under the tenant", v)
	}
	if v, found, err := h.KVGet(t.Context(), "ctr:a"); err != nil || !found || v != `{"n":1}` {
		t.Fatalf("read %q %v %v", v, found, err)
	}
	if err := h.KVDel(t.Context(), "ctr:a"); err != nil {
		t.Fatal(err)
	}
	if _, found, err := h.KVGet(t.Context(), "ctr:a"); err != nil || found {
		t.Fatalf("a deleted key: %v %v", found, err)
	}
}

// The host publishes on the topics the manifest lists, never on the
// platform's own, and always for the tenant of the invocation.
func TestTheHostChecksTopics(t *testing.T) {
	codeq := &recordingCodeQ{}
	h := testHost(t.Context(), domain.ManifestCapabilities{CodeQ: domain.ManifestCodeQCaps{
		PublishTopics: []string{"jobs.*", "exact.topic", "cs.*"},
	}}, Services{CodeQ: codeq})
	for _, tc := range []struct {
		topic string
		want  bool
	}{
		{"jobs.foo", true},
		{"jobs.", true},
		{"exact.topic", true},
		{"exact.topic.suffix", false},
		{"other.topic", false},
		{"cs.invoke", false},
	} {
		err := h.Publish(t.Context(), tc.topic, map[string]any{"n": 1})
		if (err == nil) != tc.want || err != nil && code(err) != cserrors.CSRuntimeCapDenied {
			t.Errorf("topic=%s: %v, want allowed=%v", tc.topic, err, tc.want)
		}
	}
	if len(codeq.calls) != 3 || codeq.calls[0].tenant != "t_abc123" {
		t.Fatalf("published %+v", codeq.calls)
	}
}

// Every runtime logs in one format: a string as it is, any other value as
// JSON, at one of three levels.
func TestTheHostLogsInOneFormat(t *testing.T) {
	var seen []string
	ctx := WithLogSink(WithEnv(t.Context(), map[string]string{"TOKEN": "s3cr3t-value"}), func(line string) { seen = append(seen, line) })
	h := testHost(ctx, domain.ManifestCapabilities{}, Services{})
	h.Log(LogInfo, "plain text")
	h.Log(LogWarn, map[string]any{"n": 1, "ok": true})
	h.Log(LogError, nil)
	h.Log("debug", "an unknown level")
	h.Log(LogInfo, "token s3cr3t-value")
	want := []string{`[info] plain text`, `[warn] {"n":1,"ok":true}`, `[error] null`, `[info] an unknown level`, `[info] token [redacted]`}
	lines, truncated := h.Logs()
	if !slices.Equal(lines, want) || !slices.Equal(seen, want) || truncated {
		t.Fatalf("logged %q, the sink saw %q, want %q", lines, seen, want)
	}
}

// A line past the limit is cut, and the log says so.
func TestTheHostCutsTheLogAtItsLimit(t *testing.T) {
	h := testHost(t.Context(), domain.ManifestCapabilities{}, Services{MaxLogBytes: 16})
	h.Log(LogInfo, "hello world")         // 18 bytes formatted; cut
	h.Log(LogInfo, "ignored after a cut") // nothing is left
	lines, truncated := h.Logs()
	if !truncated || len(lines) != 1 || lines[0] != "[info] hello wor" {
		t.Fatalf("lines %q, truncated %v", lines, truncated)
	}
}

func TestTheHostReadsTheSecretsOfTheVersion(t *testing.T) {
	h := testHost(WithEnv(t.Context(), map[string]string{"B": "2", "A": "1"}), domain.ManifestCapabilities{}, Services{})
	if v, ok := h.EnvGet("A"); !ok || v != "1" {
		t.Fatalf("A = %q %v", v, ok)
	}
	if _, ok := h.EnvGet("C"); ok {
		t.Fatal("C is not a secret of the version")
	}
	if _, ok := h.EnvGet(""); ok {
		t.Fatal("an empty name is a secret")
	}
	if names := h.EnvList(); !slices.Equal(names, []string{"A", "B"}) {
		t.Fatalf("names %v", names)
	}
}

// A request that cannot be completed fails with a code of its own; one
// refused by the platform, before it is sent or when it is dialed, with the
// code of the refusal.
func TestTheHostTypesTheFailuresOfARequest(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	addr := closed.Listener.Addr().String()
	closed.Close()
	host, _, _ := net.SplitHostPort(addr)
	caps := domain.ManifestCapabilities{HTTP: domain.ManifestHTTPCaps{AllowHosts: []string{host, "localhost"}, TimeoutMS: 1000}}

	open := testHost(t.Context(), caps, Services{HTTP: egress.NewHTTPClient(func() bool { return false })})
	if _, err := open.Fetch(t.Context(), FetchRequest{URL: "http://" + addr + "/"}); code(err) != cserrors.CSHTTPFetchFailed {
		t.Fatalf("a host that does not answer: %v", err)
	}
	if _, err := open.Fetch(t.Context(), FetchRequest{URL: "ftp://" + addr + "/"}); code(err) != cserrors.CSRuntimeCapDenied {
		t.Fatalf("a scheme that is not http: %v", err)
	}
	if _, err := open.Fetch(t.Context(), FetchRequest{URL: "http://" + addr + "/", Body: "not base64!", IsBase64Encoded: true}); code(err) != cserrors.CSValidationFailed {
		t.Fatalf("a body that is not base64: %v", err)
	}
	if _, err := open.Fetch(t.Context(), FetchRequest{URL: "http://unlisted.example/"}); code(err) != cserrors.CSRuntimeCapDenied {
		t.Fatalf("a host the manifest does not list: %v", err)
	}

	// With the private addresses refused at dial time only, the refusal
	// keeps its class.
	guarded := testHost(t.Context(), caps, Services{HTTP: egress.NewHTTPClient(func() bool { return true })})
	if _, err := guarded.Fetch(t.Context(), FetchRequest{URL: "http://" + addr + "/"}); code(err) != cserrors.CSRuntimeCapDenied || !strings.Contains(err.Error(), "private ip denied") {
		t.Fatalf("a private address at dial time: %v", err)
	}
}
