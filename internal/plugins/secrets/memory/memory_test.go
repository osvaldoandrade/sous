package memory_test

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
)

func TestMemoryRoundTrip(t *testing.T) {
	p := memory.New(map[string]string{
		"t_acme/payments/stripe_key": "sk_live_abc",
		"t_acme/payments/json":       `{"api_key":"sk_live_xyz","tier":42}`,
	})
	t.Cleanup(func() { _ = p.Close() })

	got, err := p.Get(context.Background(), "t_acme", secrets.SecretRef{
		Name: "STRIPE_KEY",
		Path: "payments/stripe_key",
	})
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got != "sk_live_abc" {
		t.Fatalf("want sk_live_abc, got %q", got)
	}
}

func TestMemoryJSONField(t *testing.T) {
	p := memory.New(map[string]string{
		"t_acme/payments/json": `{"api_key":"sk_live_xyz","tier":42}`,
	})
	got, err := p.Get(context.Background(), "t_acme", secrets.SecretRef{
		Name:   "TIER",
		Path:   "payments/json",
		Format: "json-field:tier",
	})
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got != "42" {
		t.Fatalf("want 42, got %q", got)
	}
}

func TestMemoryMissingPath(t *testing.T) {
	p := memory.New(nil)
	_, err := p.Get(context.Background(), "t_acme", secrets.SecretRef{
		Name: "MISSING",
		Path: "nope/nada",
	})
	if err == nil {
		t.Fatal("expected error for missing path")
	}
	var cserr *cserrors.CSError
	if !errors.As(err, &cserr) {
		t.Fatalf("expected *CSError, got %T (%v)", err, err)
	}
	if cserr.Code != cserrors.CSSecretNotFound {
		t.Fatalf("expected CS_SECRET_NOT_FOUND, got %s", cserr.Code)
	}
}

func TestMemoryFactoryFromConfig(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.Secrets.Memory.Seed = map[string]string{"t_x/k": "v"}
	p, err := memory.NewFromConfig(cfg)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	got, err := p.Get(context.Background(), "t_x", secrets.SecretRef{Name: "K", Path: "k"})
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got != "v" {
		t.Fatalf("got %q", got)
	}
}

func TestMemorySetUpdatesEntry(t *testing.T) {
	p := memory.New(nil)
	p.Set("t_acme/api/token", "v1")
	got, err := p.Get(context.Background(), "t_acme", secrets.SecretRef{Name: "API", Path: "api/token"})
	if err != nil || got != "v1" {
		t.Fatalf("v1 get: got=%q err=%v", got, err)
	}
	p.Set("t_acme/api/token", "v2")
	got, err = p.Get(context.Background(), "t_acme", secrets.SecretRef{Name: "API", Path: "api/token"})
	if err != nil || got != "v2" {
		t.Fatalf("v2 get: got=%q err=%v", got, err)
	}
}

// A secret seeded for one tenant is invisible to every other tenant,
// whatever path the other tenant's function declares.
func TestMemorySecretsAreTenantScoped(t *testing.T) {
	p := memory.New(map[string]string{"t_acme/api-key": "acme-secret"})
	ctx := context.Background()

	if got, err := p.Get(ctx, "t_acme", secrets.SecretRef{Name: "K", Path: "api-key"}); err != nil || got != "acme-secret" {
		t.Fatalf("owner read: got=%q err=%v", got, err)
	}
	for _, path := range []string{"api-key", "t_acme/api-key", "../t_acme/api-key", "/t_acme/api-key", "x/../../t_acme/api-key"} {
		if got, err := p.Get(ctx, "t_widgets", secrets.SecretRef{Name: "K", Path: path}); err == nil {
			t.Fatalf("tenant t_widgets read t_acme's secret through path %q: %q", path, got)
		}
	}
	if _, err := p.Get(ctx, "", secrets.SecretRef{Name: "K", Path: "api-key"}); err == nil {
		t.Fatal("a lookup without a tenant must fail")
	}
}
