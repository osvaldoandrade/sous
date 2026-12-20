package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The usage texts put the name first and the flags after it. A flag in that
// position must take effect: ignored, `--namespace payments` would act on the
// default namespace without a word.
func TestFlagsAfterTheNameTakeEffect(t *testing.T) {
	setupConfigHome(t)
	var method, path, body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		method, path, body = r.Method, r.URL.Path, string(raw)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	if err := saveAuthConfig(authConfig{APIURL: srv.URL, Tenant: "acme-dev", Token: "tok"}); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "fn")
	if err := fnInit([]string{dir}); err != nil {
		t.Fatal(err)
	}
	null, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer null.Close()
	stdout := os.Stdout
	os.Stdout = null
	defer func() { os.Stdout = stdout }()

	base := "/v1/tenants/acme-dev/namespaces/payments"
	cases := []struct {
		run       func() error
		method    string
		path      string
		bodyHolds []string
		name      string
	}{
		{
			func() error {
				return handleFunction([]string{"create", "reconcile", "--namespace", "payments", "--runtime", "cs-wasm"})
			},
			http.MethodPost, base + "/functions",
			[]string{`"runtime":"cs-wasm"`},
			"fn create",
		},
		{
			func() error {
				return handleFunction([]string{"draft", "upload", "reconcile", "--path", dir, "--namespace", "payments"})
			},
			http.MethodPut, base + "/functions/reconcile/draft",
			[]string{`"function.js"`},
			"fn draft upload",
		},
		{func() error {
			return handleFunction([]string{"publish", "reconcile", "--draft", "drf_1", "--alias", "prod", "--namespace=payments", "--timeout-ms", "900"})
		}, http.MethodPost, base + "/functions/reconcile/versions", []string{`"draft_id":"drf_1"`, `"alias":"prod"`, `"timeout_ms":900`}, "fn publish"},
		{
			func() error {
				return handleFunction([]string{"alias", "set", "reconcile", "prod", "--version", "3", "--namespace", "payments"})
			},
			http.MethodPut, base + "/functions/reconcile/aliases/prod",
			[]string{`"version":3`},
			"fn alias set",
		},
		{
			func() error {
				return handleFunction([]string{"invoke", "reconcile@prod", "--mode", "async", "--namespace", "payments"})
			},
			http.MethodPost, base + "/functions/reconcile:invoke",
			[]string{`"mode":"async"`, `"alias":"prod"`},
			"fn invoke",
		},
		{func() error {
			return handleSchedule([]string{"create", "nightly", "--every", "60", "--fn", "reconcile@prod", "--namespace", "payments"})
		}, http.MethodPost, base + "/schedules", []string{`"every_seconds":60`, `"name":"nightly"`}, "schedule create"},
		{
			func() error { return handleSchedule([]string{"delete", "nightly", "--namespace", "payments"}) },
			http.MethodDelete, base + "/schedules/nightly", nil, "schedule delete",
		},
		{func() error {
			return handleCadence([]string{"worker", "create", "w1", "--domain", "d", "--tasklist", "t", "--worker-id", "w", "--activity", "Pay=reconcile@prod", "--namespace", "payments"})
		}, http.MethodPost, base + "/cadence/workers", []string{`"domain":"d"`, `"tasklist":"t"`}, "cadence worker create"},
		{
			func() error { return handleHTTP([]string{"invoke", "/v1/web/x", "-X", "PATCH", "-d", `{"a":1}`}) },
			http.MethodPatch, "/v1/web/x",
			[]string{`{"a":1}`},
			"http invoke",
		},
		// What follows "--" is not a flag, even if it looks like one.
		{
			func() error { return handleHTTP([]string{"invoke", "-X", "PUT", "--", "/-d"}) },
			http.MethodPut, "/-d", nil, "http invoke after --",
		},
	}
	for _, tc := range cases {
		method, path, body = "", "", ""
		if err := tc.run(); err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if method != tc.method || path != tc.path {
			t.Errorf("%s: sent %s %s, want %s %s", tc.name, method, path, tc.method, tc.path)
		}
		for _, want := range tc.bodyHolds {
			if !strings.Contains(body, want) {
				t.Errorf("%s: the body %s lacks %s", tc.name, body, want)
			}
		}
	}
}
