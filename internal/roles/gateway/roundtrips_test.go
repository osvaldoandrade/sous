package gateway

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The gateway reads the alias and the version, once each, and hands the
// version to an invoker in its process along with the invocation: resolving
// the invocation there reads only the function, which may have been deleted
// since.
func TestTheGatewayReadsTheVersionOnce(t *testing.T) {
	store := testutil.NewCountingPersistence(&testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 3, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{Config: domain.VersionConfig{TimeoutMS: 1000, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}}}, nil
		},
	})
	var atGateway map[string]int
	inv := invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		atGateway = store.Calls()
		if _, err := invocation.NewResolver(store, nil).Resolve(ctx, req); err != nil {
			return domain.InvocationResult{}, err
		}
		return domain.InvocationResult{ActivationID: req.ActivationID, Status: "success", Result: &domain.FunctionResponse{StatusCode: http.StatusOK}}, nil
	})
	s := &server{store: store, broker: &testutil.FakeMessaging{}, invoker: inv}
	w := httptest.NewRecorder()
	s.invokeHTTP(w, gatewayRequest(http.MethodPost, "/v1/web/acme/shop/pay/prod", `{}`, map[string]string{
		"tenant": "acme", "namespace": "shop", "function": "pay", "ref": "prod",
	}, &authz.Principal{Sub: "ana", Tenant: "acme", Roles: []string{"cs:function:invoke:http", "payer"}}))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	if want := map[string]int{"ResolveVersion": 1, "GetVersion": 1}; !maps.Equal(atGateway, want) {
		t.Fatalf("the gateway went to the storage %v, want %v", atGateway, want)
	}
	if want := map[string]int{"ResolveVersion": 1, "GetVersion": 1, "GetFunction": 1}; !maps.Equal(store.Calls(), want) {
		t.Fatalf("with the invocation resolved: %v, want %v", store.Calls(), want)
	}
}
