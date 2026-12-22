package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// executor is a runtime adapter that runs nothing.
type executor struct{ name string }

func (e executor) Name() string { return e.name }

func (executor) Execute(context.Context, []byte, domain.InvocationRequest) runtime.ExecutionOutput {
	return runtime.ExecutionOutput{}
}

// GET /v1/info needs no token and tells the release, the version of the API,
// the limits of the configuration and the runtimes the program wires.
func TestInfoTellsWhatAClientNegotiatesWith(t *testing.T) {
	s := newControlServer(&testutil.FakePersistence{}, &testutil.FakeMessaging{})
	s.cfg.CSControl.Limits.MaxBundleBytes = 2048
	s.cfg.CSHTTPGateway.Limits.MaxBodyBytes = 4096
	s.cfg.CSCadencePoller.Cadence.Addr = "cadence:7833"
	s.cfg.Plugins.Signing.Required = true
	s.runtimes = wiredRuntimes(func(runtime.Wiring) *runtime.Registry {
		return runtime.NewRegistry(append(runtime.Placeholders(), executor{domain.RuntimeCSWASM})...)
	})
	rec := httptest.NewRecorder()
	s.router(oneToken{token: "t"}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/info", nil))
	var info api.Info
	if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/info = %d %s (%v)", rec.Code, rec.Body, err)
	}
	want := api.InfoLimits{
		MaxBundleBytes: 2048, MaxRequestBodyBytes: httpx.MaxJSONBytes, MaxWebBodyBytes: 4096,
		MaxTimeoutMS: 900000, MaxMemoryMB: 4096, MaxConcurrency: 100, DraftTTLSeconds: 120,
	}
	if info.Version == "" || info.APIVersion != "v1" || info.Limits != want {
		t.Fatalf("info = %+v", info)
	}
	if !slices.Equal(info.Features.Runtimes, []string{domain.RuntimeCSJS, domain.RuntimeCSWASM}) || !info.Features.Cadence || !info.Features.SigningRequired {
		t.Fatalf("features = %+v", info.Features)
	}
}

// A program that wires no adapter runs cs-js alone.
func TestAProgramWithoutAdaptersRunsCSJSAlone(t *testing.T) {
	if got := wiredRuntimes(nil); !slices.Equal(got, []string{domain.RuntimeCSJS}) {
		t.Fatalf("wiredRuntimes(nil) = %v", got)
	}
}
