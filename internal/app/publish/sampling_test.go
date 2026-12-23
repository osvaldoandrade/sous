package publish

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A version takes the sampling policy of its manifest unless the publish
// names one, and is stored and signed with it.
func TestPublishTakesTheSamplingOfTheManifest(t *testing.T) {
	tail := strings.Replace(validManifest, `"handler":"default",`, `"handler":"default","sampling":{"mode":"tail","tailOnError":true,"tailOnSlowMs":250},`, 1)
	fromManifest := &domain.SamplingPolicy{Mode: domain.SamplingModeTail, TailOnError: true, TailOnSlowMs: 250}
	asked := &domain.SamplingPolicy{Mode: domain.SamplingModeProbabilistic, Probability: 0.25}
	for name, tt := range map[string]struct {
		manifest string
		asked    *domain.SamplingPolicy
		want     *domain.SamplingPolicy
	}{
		"named nowhere":           {validManifest, nil, nil},
		"named by the manifest":   {tail, nil, fromManifest},
		"named by the publish":    {validManifest, asked, asked},
		"the publish has the say": {tail, asked, asked},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, draftOf(t, tt.manifest, code), resolver{})
			if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Config: domain.VersionConfig{Sampling: tt.asked}}); err != nil {
				t.Fatal(err)
			}
			stored, signed := h.store.published[0].Version.Config.Sampling, h.sigs.verified[0].Config.Sampling
			if !reflect.DeepEqual(stored, tt.want) || !reflect.DeepEqual(signed, tt.want) {
				t.Fatalf("stored sampling %+v, signed %+v, want %+v", stored, signed, tt.want)
			}
		})
	}
}

// A sampling policy that Normalize refuses is refused for its field, and so
// is a manifest whose policy it refuses.
func TestPublishRefusesASamplingPolicyThatDoesNotNormalize(t *testing.T) {
	for name, policy := range map[string]domain.SamplingPolicy{
		"head without a rate":  {Mode: domain.SamplingModeHead},
		"tail without a rule":  {Mode: domain.SamplingModeTail},
		"probability over one": {Mode: domain.SamplingModeProbabilistic, Probability: 2},
		"an unknown mode":      {Mode: "sometimes"},
		"a mode in capitals":   {Mode: "TAIL", TailOnError: true},
	} {
		t.Run(name, func(t *testing.T) {
			err := validateRequest(Request{DraftID: "d", Config: domain.VersionConfig{Sampling: &policy}}, secretRefs{})
			var csErr *cserrors.CSError
			if !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationFailed || len(csErr.Details) != 1 || csErr.Details[0].Field != "config.sampling" {
				t.Fatalf("validateRequest = %#v, want CS_VALIDATION_FAILED for config.sampling", err)
			}
		})
	}
	for _, policy := range []domain.SamplingPolicy{
		{},
		{Mode: domain.SamplingModeAlways},
		{Mode: domain.SamplingModeHead, HeadPerMinute: 1},
		{Mode: domain.SamplingModeTail, TailOnSlowMs: 1},
		{Mode: domain.SamplingModeProbabilistic, Probability: 1},
	} {
		if err := ValidateConfig(domain.VersionConfig{Sampling: &policy}, secretRefs{}); err != nil {
			t.Errorf("ValidateConfig(sampling %+v) = %v", policy, err)
		}
	}
	bad := strings.Replace(validManifest, `"handler":"default",`, `"handler":"default","sampling":{"mode":"head"},`, 1)
	h := newHarness(t, draftOf(t, bad, code), resolver{})
	if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1"}); codeOf(err) != cserrors.CSValidationManifest {
		t.Fatalf("a manifest whose sampling does not normalize: %v, want CS_VALIDATION_MANIFEST_INVALID", err)
	}
}

// A repeated publish that names the sampling of the version gets it, and one
// that names another is a conflict.
func TestARepeatedPublishComparesTheSampling(t *testing.T) {
	stored := &domain.SamplingPolicy{Mode: domain.SamplingModeHead, HeadPerMinute: 10}
	base := domain.VersionConfig{TimeoutMS: 500, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}}
	for name, tt := range map[string]struct {
		asked    *domain.SamplingPolicy
		conflict bool
	}{
		"left to the manifest": {nil, false},
		"the same":             {&domain.SamplingPolicy{Mode: domain.SamplingModeHead, HeadPerMinute: 10}, false},
		"another":              {&domain.SamplingPolicy{Mode: domain.SamplingModeHead, HeadPerMinute: 11}, true},
	} {
		t.Run(name, func(t *testing.T) {
			h := consumedHarness(t)
			version := h.store.versions[7]
			version.Config.Sampling = stored
			h.store.versions[7] = version
			cfg := base
			cfg.Durability = domain.DurabilityAsync
			cfg.Sampling = tt.asked
			_, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1", Config: cfg})
			if conflict := codeOf(err) == cserrors.CSIdempotencyConflict; conflict != tt.conflict || (!conflict && err != nil) {
				t.Fatalf("Publish = %v, want a conflict: %v", err, tt.conflict)
			}
		})
	}
}
