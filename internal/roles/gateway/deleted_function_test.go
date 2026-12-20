package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
)

// While a delete is under way the invoker refuses the function, as
// persistence.RequireLiveFunction makes it, and the gateway passes the 404
// on. Once the delete is done the gateway finds neither the alias nor the
// versions of the function, and answers 404 without calling an invoker.
func TestTheGatewayAnswersNotFoundForADeletedFunction(t *testing.T) {
	ctx := context.Background()
	cfg := cefastest.Start(t).Config()
	store := openStorage(t, cfg)
	code := []byte("code")
	if err := store.CreateFunction(ctx, domain.Function{Tenant: "acme", Namespace: "shop", Name: "pay"}); err != nil {
		t.Fatal(err)
	}
	if err := store.PublishVersion(ctx, persistence.Publication{
		Tenant: "acme", Namespace: "shop", Function: "pay", DraftID: "d", Alias: "prod", Bundle: code,
		Version: domain.Version{Version: 1, SHA256: sha(code), Config: domain.VersionConfig{TimeoutMS: 2000, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}}},
	}); err != nil {
		t.Fatal(err)
	}
	invoked := 0
	inv := invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		invoked++
		return domain.InvocationResult{}, persistence.RequireLiveFunction(ctx, store, req.Tenant, req.Namespace, req.Ref.Function)
	})
	s := &server{cfg: cfg, store: store, broker: &testutil.FakeMessaging{}, invoker: inv, idemStore: store.Idempotency()}
	router := s.router(caller{})
	call := func(ref string) (int, cserrors.Code) {
		req := httptest.NewRequest(http.MethodPost, "/v1/web/acme/shop/pay/"+ref, strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer acme/ana/cs:function:invoke:http+payer")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		var env httpx.ErrorEnvelope
		_ = json.Unmarshal(rec.Body.Bytes(), &env)
		return rec.Code, env.Error.Code
	}

	if err := store.SoftDeleteFunction(ctx, "acme", "shop", "pay", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if status, code := call("prod"); status != http.StatusNotFound || code != cserrors.CSNotFound || invoked != 1 {
		t.Fatalf("during the delete: %d %s after %d invocations, want 404 %s from the invoker", status, code, invoked, cserrors.CSNotFound)
	}
	if err := store.PurgeFunction(ctx, "acme", "shop", "pay"); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{"prod", "1"} {
		if status, code := call(ref); status != http.StatusNotFound || code != cserrors.CSNotFound {
			t.Fatalf("after the delete, %s: %d %s, want 404 %s", ref, status, code, cserrors.CSNotFound)
		}
	}
	if invoked != 1 {
		t.Fatalf("the invoker was called %d times, want once", invoked)
	}
}
