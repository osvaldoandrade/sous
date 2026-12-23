package publish

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// consumedHarness is a harness whose draft an earlier publish consumed as
// version 7, which its publish dropped the files of.
func consumedHarness(t *testing.T) *harness {
	t.Helper()
	draft := draftOf(t, validManifest, code)
	draft.Consumed, draft.Files = true, nil
	h := newHarness(t, draft, resolver{})
	h.store.versions = map[int64]domain.Version{7: {
		Version: 7, SHA256: draft.SHA256, PublishedAtMS: 1_600_000_000_000,
		Config: domain.VersionConfig{
			TimeoutMS: 500, MemoryMB: 64, MaxConcurrency: 2, Env: map[string]string{},
			Capabilities: map[string]any{"kv": map[string]any{"prefixes": []any{"ctr:"}}},
			Authz:        domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}},
			Durability:   domain.DurabilityAsync,
			Logs:         domain.LogsLive,
		},
	}}
	return h
}

// A publish repeated after the answer of the first one was lost gets the
// version the first one made, and changes nothing.
func TestARepeatedPublishGetsTheVersionItMade(t *testing.T) {
	for name, cfg := range map[string]domain.VersionConfig{
		"the same configuration":          {TimeoutMS: 500, MemoryMB: 64, MaxConcurrency: 2, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}},
		"the limits left to the manifest": {TimeoutMS: 500, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}},
		"the same durability":             {TimeoutMS: 500, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}, Durability: domain.DurabilityAsync},
		"the same logs":                   {TimeoutMS: 500, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}, Logs: domain.LogsLive},
	} {
		t.Run(name, func(t *testing.T) {
			h := consumedHarness(t)
			res, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Alias: "prod", Config: cfg})
			if err != nil {
				t.Fatal(err)
			}
			if !res.Repeated || res.Version != 7 || res.SHA256 != h.store.draft.SHA256 || res.PublishedAtMS != 1_600_000_000_000 || res.DraftID != "drf_1" {
				t.Fatalf("Result = %+v", res)
			}
			if len(h.store.published)+len(h.store.consumed)+len(h.sigs.verified) != 0 {
				t.Fatalf("a repeated publish stored %d versions, consumed %v, verified %v", len(h.store.published), h.store.consumed, h.sigs.verified)
			}
		})
	}
}

// A publish of a consumed draft that asks for another configuration is a
// conflict.
func TestARepeatedPublishWithAnotherConfigurationIsAConflict(t *testing.T) {
	for name, cfg := range map[string]domain.VersionConfig{
		"another timeout": {TimeoutMS: 900, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}},
		"other roles":     {TimeoutMS: 500},
		"another durability": {
			TimeoutMS: 500, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}, Durability: domain.DurabilitySync,
		},
		"other logs": {
			TimeoutMS: 500, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}, Logs: domain.LogsEnd,
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := consumedHarness(t)
			if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Config: cfg}); codeOf(err) != cserrors.CSIdempotencyConflict {
				t.Fatalf("Publish = %v, want CS_IDEMPOTENCY_CONFLICT", err)
			}
			if len(h.store.published) != 0 {
				t.Fatal("a refused publish stored a version")
			}
		})
	}
}
