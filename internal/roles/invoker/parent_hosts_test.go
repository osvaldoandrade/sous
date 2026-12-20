package invoker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// A function that runs in the invoker sends its activation to the hosts of
// the gateway that cs_invoker_pool.parent_activation_hosts names, and to no
// other.
func TestTheInvokerSendsTheParentActivationToTheGatewayOnly(t *testing.T) {
	seen := make(chan string, 1)
	target := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get(observability.ParentActivationHeader)
	}))
	defer target.Close()

	manifest := defaultInvokerManifest()
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	manifest.Capabilities.HTTP.TimeoutMS = 1000
	bundleBytes, sha := buildInvokerBundleWithManifest(t, manifest, `export default function(event) {
  cs.http.fetch(event.url)
  return { statusCode: 200 }
}`)
	store := &testutil.FakePersistence{
		IsActivationTerminalFn: func(context.Context, string, string) (bool, api.ActivationRecord, error) {
			return false, api.ActivationRecord{}, nil
		},
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (api.VersionRecord, error) {
			return api.VersionRecord{SHA256: sha, Config: api.VersionConfig{TimeoutMS: 2000, MaxConcurrency: 1}}, nil
		},
		GetBundleFn:          func(context.Context, string, string, string, string) ([]byte, error) { return bundleBytes, nil },
		StartActivationFn:    func(context.Context, api.ActivationRecord, time.Duration) (bool, error) { return true, nil },
		CompleteActivationFn: func(context.Context, api.ActivationRecord, time.Duration) (bool, error) { return true, nil },
	}
	for hosts, want := range map[string]string{"127.0.0.1": "act-parent", "": ""} {
		i := newTestInvoker(store, &testutil.FakeMessaging{})
		if hosts != "" {
			i.cfg.CSInvokerPool.ParentActivationHosts = []string{hosts}
		}
		i.runner.SetAllowPrivateIPCheck(false) // the test server listens on loopback
		result, err := i.executeOnce(context.Background(), messaging.Envelope{}, api.InvocationRequest{
			ActivationID: "act-parent", RequestID: "req-parent", Tenant: "t_abc123", Namespace: "ns",
			Ref:        api.FunctionRef{Function: "fn", Version: 1},
			Trigger:    api.Trigger{Type: "api", Source: map[string]any{}},
			DeadlineMS: time.Now().Add(2 * time.Second).UnixMilli(),
			Event:      map[string]any{"url": target.URL},
		})
		if err != nil || result.Status != "success" {
			t.Fatalf("outcome = %+v, %v", result, err)
		}
		if got := <-seen; got != want {
			t.Fatalf("with gateway hosts %q the request carried %q, want %q", hosts, got, want)
		}
	}
}
