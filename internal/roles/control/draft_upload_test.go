package control

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// entry is a member of a test archive.
type entry struct {
	name     string
	typeflag byte
	body     []byte
}

// bundleEntries are the files of makeBundleFiles as `tar -C dir .` packs
// them: under "./", after the directory itself.
func bundleEntries(t *testing.T) []entry {
	t.Helper()
	out := []entry{{name: "./", typeflag: tar.TypeDir}}
	for name, b64 := range makeBundleFiles() {
		raw, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, entry{name: "./" + name, typeflag: tar.TypeReg, body: raw})
	}
	return out
}

func tarOf(t *testing.T, entries []entry) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		hdr := &tar.Header{Name: e.name, Typeflag: e.typeflag, Mode: 0o644, Size: int64(len(e.body))}
		if e.typeflag == tar.TypeSymlink {
			hdr.Linkname, hdr.Size = "/etc/passwd", 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(e.body); err != nil && hdr.Size > 0 {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func gzipOf(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// uploads is a control plane with the function fn1, behind a read timeout
// shorter than a slow upload takes. Its bundle cap is 1 MiB.
type uploads struct {
	t   *testing.T
	url string
}

func newUploads(t *testing.T) *uploads {
	t.Helper()
	store := newStorage(t)
	if err := store.CreateFunction(t.Context(), domain.Function{Tenant: "t_abc123", Namespace: "ns1", Name: "fn1", Runtime: "cs-js"}); err != nil {
		t.Fatal(err)
	}
	s := newControlServer(store, &testutil.FakeMessaging{})
	admin := authz.Principal{Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}}
	ts := httptest.NewUnstartedServer(s.router(oneToken{token: "t", principal: admin}))
	ts.Config.ReadTimeout = 300 * time.Millisecond
	ts.Config.WriteTimeout = 300 * time.Millisecond
	ts.Start()
	t.Cleanup(ts.Close)
	return &uploads{t: t, url: ts.URL + nsPath + "functions/fn1/draft"}
}

// put uploads body with contentType, and returns the status, the sha256 of
// an upload that was stored and the code of one that was refused.
func (u *uploads) put(contentType string, body io.Reader) (int, string, string) {
	u.t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPut, u.url, body)
	if err != nil {
		u.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer t")
	req.Header.Set("Content-Type", contentType)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		u.t.Fatalf("PUT %s: %v", contentType, err)
	}
	defer resp.Body.Close()
	var answer struct {
		SHA256 string `json:"sha256"`
		Error  struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&answer)
	return resp.StatusCode, answer.SHA256, answer.Error.Code
}

// A bundle sent as a .tar.gz or a .tar is the same draft as its files sent
// as base64 in JSON: the canonical bundle has the same digest.
func TestADraftCanBeUploadedAsAnArchive(t *testing.T) {
	u := newUploads(t)
	files, _ := json.Marshal(map[string]any{"files": makeBundleFiles()})
	status, want, code := u.put("application/json", bytes.NewReader(files))
	if status != http.StatusOK || want == "" {
		t.Fatalf("JSON: %d %s", status, code)
	}
	archive := tarOf(t, bundleEntries(t))
	for contentType, body := range map[string][]byte{
		"application/gzip":   gzipOf(t, archive),
		"application/x-gzip": gzipOf(t, archive),
		"application/x-tar":  archive,
	} {
		if status, sha, code := u.put(contentType, bytes.NewReader(body)); status != http.StatusOK || sha != want {
			t.Errorf("%s: %d sha %s code %s, want the sha %s", contentType, status, sha, code, want)
		}
	}
}

// A body larger than the bundle cap is 413, whatever its format, and so is
// an archive whose files are larger than the cap however well they pack.
func TestADraftLargerThanTheCapIsRefused(t *testing.T) {
	u := newUploads(t)
	big := make([]byte, 1<<20+1)
	for i := range big {
		big[i] = byte(i*7919 + i/251) // packs poorly
	}
	withBig := append(bundleEntries(t), entry{name: "big.bin", typeflag: tar.TypeReg, body: big})
	zeros := append(bundleEntries(t), entry{name: "zeros.bin", typeflag: tar.TypeReg, body: make([]byte, 2<<20)})
	huge, _ := json.Marshal(map[string]any{"files": map[string]string{"big.bin": base64.StdEncoding.EncodeToString(append(big, big...))}})
	for name, c := range map[string]struct {
		contentType string
		body        []byte
	}{
		"a large .tar":                 {"application/x-tar", tarOf(t, withBig)},
		"a large .tar.gz":              {"application/gzip", gzipOf(t, tarOf(t, withBig))},
		"a small .tar.gz of much data": {"application/gzip", gzipOf(t, tarOf(t, zeros))},
		"a large JSON body":            {"application/json", huge},
	} {
		if status, _, code := u.put(c.contentType, bytes.NewReader(c.body)); status != http.StatusRequestEntityTooLarge || code != string(cserrors.CSBundleTooLarge) {
			t.Errorf("%s: %d %s", name, status, code)
		}
	}
}

// An archive that is not one, or holds what a bundle cannot, is 400.
func TestADraftArchiveMustBeABundle(t *testing.T) {
	u := newUploads(t)
	twice := append(bundleEntries(t), entry{name: "function.js", typeflag: tar.TypeReg, body: []byte("again")})
	link := append(bundleEntries(t), entry{name: "passwd", typeflag: tar.TypeSymlink})
	climbs := append(bundleEntries(t), entry{name: "../outside.js", typeflag: tar.TypeReg, body: []byte("x")})
	for name, c := range map[string]struct {
		contentType string
		body        []byte
	}{
		"not gzip":           {"application/gzip", []byte("plain text")},
		"not tar":            {"application/x-tar", bytes.Repeat([]byte("not a tar "), 100)},
		"a path twice":       {"application/x-tar", tarOf(t, twice)},
		"a symbolic link":    {"application/x-tar", tarOf(t, link)},
		"a path that climbs": {"application/gzip", gzipOf(t, tarOf(t, climbs))},
		"no manifest":        {"application/x-tar", tarOf(t, []entry{{name: "function.js", typeflag: tar.TypeReg, body: []byte("x")}})},
		"nothing":            {"application/x-tar", tarOf(t, nil)},
	} {
		if status, _, code := u.put(c.contentType, bytes.NewReader(c.body)); status != http.StatusBadRequest || code != string(cserrors.CSValidationFailed) {
			t.Errorf("%s: %d %s", name, status, code)
		}
	}
}

// slowly sends raw in pieces over about the time given.
type slowly struct {
	raw   []byte
	pause time.Duration
}

func (s *slowly) Read(p []byte) (int, error) {
	if len(s.raw) == 0 {
		return 0, io.EOF
	}
	time.Sleep(s.pause)
	n := copy(p[:min(len(p), 512)], s.raw)
	s.raw = s.raw[n:]
	return n, nil
}

// An upload may take longer than the server's read and write timeouts: the
// route gives the body the time its size takes at a slow rate.
func TestASlowUploadIsNotCutAtTheReadTimeout(t *testing.T) {
	u := newUploads(t)
	files, _ := json.Marshal(map[string]any{"files": makeBundleFiles()})
	pieces := (len(files) + 511) / 512
	start := time.Now()
	status, sha, code := u.put("application/json", &slowly{raw: files, pause: 700 * time.Millisecond / time.Duration(pieces)})
	if status != http.StatusOK || sha == "" || time.Since(start) < 500*time.Millisecond {
		t.Fatalf("%d %s after %v", status, code, time.Since(start))
	}
}

// A .tar.gz whose checksum does not match its content is refused, even when
// its files read whole.
func TestADraftArchiveWithABadChecksumIsRefused(t *testing.T) {
	u := newUploads(t)
	body := gzipOf(t, tarOf(t, bundleEntries(t)))
	body[len(body)-8] ^= 0xff // the CRC-32 of the gzip trailer
	if status, _, code := u.put("application/gzip", bytes.NewReader(body)); status != http.StatusBadRequest || code != string(cserrors.CSValidationFailed) {
		t.Fatalf("%d %s", status, code)
	}
}
