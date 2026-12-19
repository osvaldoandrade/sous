//go:build stack

// Package stack holds tests that run against the real services Sous depends
// on. They need the local stack (`make stack-up`) and are run with
// `make test-stack`; the default `go test ./...` does not compile them.
package stack

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	_ "github.com/osvaldoandrade/sous/internal/plugins/drivers"
	"github.com/osvaldoandrade/sous/internal/plugins/registry"
)

func stackEnv(t *testing.T, name string) string {
	t.Helper()
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		t.Fatalf("%s is not set: start the stack with `make stack-up` and run `make test-stack`", name)
	}
	return v
}

// An access token issued by the real Tikti is accepted by the Sous driver,
// which is built exactly as the services build it, and yields a principal
// bound to the token's tenant with the client's scopes as actions.
func TestTiktiAccessTokenIsAccepted(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.AuthN.Driver = "tikti"
	cfg.Plugins.AuthN.Tikti.IssuerURL = stackEnv(t, "SOUS_STACK_TIKTI_URL")
	cfg.Plugins.AuthN.Tikti.Audience = stackEnv(t, "SOUS_STACK_AUDIENCE")
	tenant := stackEnv(t, "SOUS_STACK_TENANT")
	provider, err := registry.NewAuthN(cfg)
	if err != nil {
		t.Fatalf("registry.NewAuthN: %v", err)
	}

	principal, err := provider.Introspect(context.Background(), stackEnv(t, "SOUS_STACK_ACCESS_TOKEN"))
	if err != nil {
		t.Fatalf("the access token issued by Tikti was refused: %v", err)
	}
	if !authz.TenantMatches(principal, tenant) {
		t.Fatalf("principal tenant = %q, want %q", principal.Tenant, tenant)
	}
	if authz.TenantMatches(principal, "another-tenant") {
		t.Fatal("the principal matches a tenant it does not belong to")
	}
	for _, action := range []string{"cs:function:create", "cs:function:draft:upload", "cs:function:publish", "cs:function:alias:set", "cs:function:invoke:http"} {
		if !authz.CheckAction(principal, action) {
			t.Errorf("scope %s of the sous client was not granted as an action; roles=%v", action, principal.Roles)
		}
	}
	// The bootstrap user is ADMIN inside Tikti. That must not make it an
	// administrator of Sous: only the scopes count.
	if authz.CheckAction(principal, "cs:tenant:signing-key:rotate") {
		t.Errorf("an action outside the client's scopes was granted; roles=%v", principal.Roles)
	}

	// The HS256 identity token from sign-in is not an access token.
	_, err = provider.Introspect(context.Background(), stackEnv(t, "SOUS_STACK_IDENTITY_TOKEN"))
	var cserr *cserrors.CSError
	if !errors.As(err, &cserr) || cserr.Code != cserrors.CSAuthnInvalidToken {
		t.Fatalf("the identity token must be refused as invalid, got %v", err)
	}

	// A token for another audience of the same Tikti is refused.
	cfg.Plugins.AuthN.Tikti.Audience = "not-sous"
	other, err := registry.NewAuthN(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Introspect(context.Background(), stackEnv(t, "SOUS_STACK_ACCESS_TOKEN")); err == nil {
		t.Fatal("a token issued for the sous audience was accepted by another audience")
	}
}
