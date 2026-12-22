package signing

import (
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// The sampling policy is in the canonical form when the configuration has
// one, with every member present, and not otherwise: a configuration without
// one has the form it had before versions had a sampling policy, so that the
// signatures made then still verify.
func TestConfigDigestNamesTheSamplingOnlyWhenThereIsOne(t *testing.T) {
	golden := goldenConfig()
	golden.Sampling = nil
	if mustDigest(t, golden) != mustDigest(t, goldenConfig()) {
		t.Fatal("no sampling changes the digest")
	}
	tail := goldenConfig()
	tail.Sampling = &domain.SamplingPolicy{Mode: domain.SamplingModeTail, TailOnError: true, TailOnSlowMs: 250}
	canonical, err := CanonicalConfigJSON(tail)
	if err != nil {
		t.Fatal(err)
	}
	const member = `,"sampling":{"head_per_minute":0,"mode":"tail","probability":0,"tail_on_error":true,"tail_on_slow_ms":250},"secrets":`
	if !strings.Contains(string(canonical), member) {
		t.Fatalf("canonical form %s has no sampling in its place", canonical)
	}
	// The SDKs pin the same digest.
	const wantDigest = "62a6123ad62829dd4d6d45ff5b7ea8cfd3fe72a94f7e9e711c64662523235220"
	if got := mustDigest(t, tail); hex.EncodeToString(got[:]) != wantDigest {
		t.Fatalf("digest %x, want %s", got, wantDigest)
	}
	always := goldenConfig()
	always.Sampling = &domain.SamplingPolicy{}
	if mustDigest(t, always) == mustDigest(t, goldenConfig()) {
		t.Fatal("a sampling policy of its own has the digest of none")
	}
	probabilistic := goldenConfig()
	probabilistic.Sampling = &domain.SamplingPolicy{Mode: domain.SamplingModeProbabilistic, Probability: 0.05}
	if canonical, err := CanonicalConfigJSON(probabilistic); err != nil || !strings.Contains(string(canonical), `"probability":0.05,`) {
		t.Fatalf("canonical form %s, %v", canonical, err)
	}
}

// The policy read back from storage has the digest of the one published.
func TestConfigDigestOfAStoredSampling(t *testing.T) {
	published := goldenConfig()
	published.Sampling = &domain.SamplingPolicy{Mode: domain.SamplingModeHead, HeadPerMinute: 30}
	raw, err := json.Marshal(published)
	if err != nil {
		t.Fatal(err)
	}
	var stored domain.VersionConfig
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatal(err)
	}
	if a, b := mustDigest(t, published), mustDigest(t, stored); a != b {
		t.Fatalf("published %x, stored %x", a, b)
	}
	for name, change := range map[string]func(*domain.SamplingPolicy){
		"mode":            func(p *domain.SamplingPolicy) { p.Mode = domain.SamplingModeTail },
		"head per minute": func(p *domain.SamplingPolicy) { p.HeadPerMinute++ },
		"tail on error":   func(p *domain.SamplingPolicy) { p.TailOnError = true },
		"tail on slow":    func(p *domain.SamplingPolicy) { p.TailOnSlowMs = 1 },
		"probability":     func(p *domain.SamplingPolicy) { p.Probability = 0.5 },
	} {
		changed := goldenConfig()
		policy := *published.Sampling
		change(&policy)
		changed.Sampling = &policy
		if mustDigest(t, changed) == mustDigest(t, published) {
			t.Errorf("the digest does not change with the %s of the sampling", name)
		}
	}
}
