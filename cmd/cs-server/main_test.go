package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/invoke"
)

func TestParseRoles(t *testing.T) {
	// A slice, not a map: the spaces and capitals of a flag are what is
	// tested.
	for _, tc := range []struct {
		flag string
		want []string
	}{
		{defaultRoles, []string{"control", "gateway", "invoker"}},
		{"invoker", []string{"invoker"}},
		{" Gateway , control ,", []string{"gateway", "control"}},
		{"control,control,gateway", []string{"control", "gateway"}},
		{"control,gateway,cadence", []string{"control", "gateway", "cadence"}},
		{"invoker,cadence,gateway,", []string{"invoker", "cadence", "gateway"}},
	} {
		got, err := parseRoles(tc.flag)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("parseRoles(%q) = %v, %v; want %v", tc.flag, got, err, tc.want)
		}
	}
	for _, flag := range []string{"", " , ", "scheduler", "control,all", "cs-control"} {
		if got, err := parseRoles(flag); err == nil || !strings.Contains(err.Error(), "control, gateway, invoker, cadence") {
			t.Errorf("parseRoles(%q) = %v, %v; want an error that names the roles", flag, got, err)
		}
	}
}

// A process that does not run functions itself has to be told where the
// ones that do are, and needs the installation's credential to reach them.
func TestWithoutTheInvokerRoleTheAddressOfOneIsRequired(t *testing.T) {
	cfg := config.Config{}
	if _, err := remoteInvoker(cfg, nil, nil); err == nil || !strings.Contains(err.Error(), "cs_invoker_pool.url") {
		t.Fatalf("remoteInvoker without an address = %v", err)
	}
	cfg.CSInvokerPool.URL = "http://invoker:8082"
	if _, err := invoke.NewInstallation(cfg, newAuthN); err == nil || !strings.Contains(err.Error(), "credential") {
		t.Fatalf("the installation without its credential = %v", err)
	}
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://tikti/v1/oauth2/token"
	installation, err := invoke.NewInstallation(cfg, newAuthN)
	if err != nil {
		t.Fatal(err)
	}
	if inv, err := remoteInvoker(cfg, installation, nil); err != nil || inv == nil {
		t.Fatalf("remoteInvoker = %v, %v", inv, err)
	}
}

// Nothing is started for a set of roles that is wrong.
func TestRunRefusesUnknownRolesBeforeReadingTheConfiguration(t *testing.T) {
	if err := run("/does/not/exist.yaml", "control,nonsense"); err == nil || !strings.Contains(err.Error(), "nonsense") {
		t.Fatalf("run with an unknown role = %v", err)
	}
	if err := run("/does/not/exist.yaml", defaultRoles); err == nil || strings.Contains(err.Error(), "role") {
		t.Fatalf("run without a configuration = %v", err)
	}
}
