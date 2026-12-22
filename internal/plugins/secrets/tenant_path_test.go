package secrets

import "testing"

func TestTenantPath(t *testing.T) {
	got, err := TenantPath("t_acme", SecretRef{Name: "K", Path: "/payments/stripe/"})
	if err != nil || got != "t_acme/payments/stripe" {
		t.Fatalf("got %q err=%v", got, err)
	}
	bad := []struct{ tenant, path string }{
		{"", "p"},
		{"t/a", "p"},
		{"..", "p"},
		{`t\a`, "p"},
		{"t_acme", ""},
		{"t_acme", "/"},
		{"t_acme", ".."},
		{"t_acme", "../x"},
		{"t_acme", "a/../b"},
		{"t_acme", "a/./b"},
		{"t_acme", "a//b"},
		{"t_acme", `a\..\b`},
	}
	for _, c := range bad {
		if got, err := TenantPath(c.tenant, SecretRef{Name: "K", Path: c.path}); err == nil {
			t.Errorf("TenantPath(%q, %q) = %q, want an error", c.tenant, c.path, got)
		}
	}
}
