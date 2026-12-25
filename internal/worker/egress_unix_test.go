//go:build unix

package worker

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// A process compiles the egress policy of its tenant once, for as long as
// its invocations come with the same policy, each decoded anew, and compiles
// the policy that takes its place.
func TestAProcessCompilesAnEgressPolicyOnce(t *testing.T) {
	policy := func() egress.Policy {
		return egress.Policy{DefaultDeny: true, AllowedHosts: []string{"api.example.com"}, DeniedHosts: []string{"bad.example.com"}, AllowedCIDRs: []string{"10.0.0.0/8"}}
	}
	c := &child{}
	first := c.egressMatcher(policy())
	if !first.Allowed("api.example.com") || first.Allowed("other.example.com") {
		t.Fatal("the matcher does not decide as its policy says")
	}
	for range 3 {
		if c.egressMatcher(policy()) != first {
			t.Fatal("the same policy was compiled again")
		}
	}
	for name, tc := range map[string]struct {
		change func(*egress.Policy)
		// host is allowed under the policy as changed, and not under the
		// one before, or the other way round.
		host    string
		allowed bool
	}{
		"another allowed host":    {func(p *egress.Policy) { p.AllowedHosts = []string{"other.example.com"} }, "other.example.com", true},
		"one more allowed host":   {func(p *egress.Policy) { p.AllowedHosts = append(p.AllowedHosts, "other.example.com") }, "other.example.com", true},
		"another denied host":     {func(p *egress.Policy) { p.DeniedHosts = []string{"api.example.com"} }, "api.example.com", false},
		"another network":         {func(p *egress.Policy) { p.AllowedCIDRs = []string{"192.0.2.0/24"} }, "192.0.2.7", true},
		"everything else let out": {func(p *egress.Policy) { p.DefaultDeny = false }, "other.example.com", true},
	} {
		t.Run(name, func(t *testing.T) {
			c := &child{}
			before := c.egressMatcher(policy())
			changed := policy()
			tc.change(&changed)
			after := c.egressMatcher(changed)
			if after == before || after.Allowed(tc.host) != tc.allowed || before.Allowed(tc.host) == tc.allowed {
				t.Fatalf("the policy that took the place of the first lets %s out: %t, and the first: %t", tc.host, after.Allowed(tc.host), before.Allowed(tc.host))
			}
			if c.egressMatcher(changed) != after {
				t.Fatal("the policy that took the place of the first was compiled again")
			}
			// The first again is compiled again: the process keeps one.
			if back := c.egressMatcher(policy()); back == after || back.Allowed(tc.host) == tc.allowed {
				t.Fatal("the first policy, back, decides as the one it replaces")
			}
		})
	}

	// A policy that cannot be read lets nothing out, also when it comes
	// after one that can.
	broken := egress.Policy{AllowedCIDRs: []string{"not a network"}}
	for range 2 {
		if m := c.egressMatcher(broken); m.Allowed("api.example.com") || m.Allowed("10.1.2.3") {
			t.Fatal("a policy that cannot be read let a request out")
		}
	}
	if !c.egressMatcher(policy()).Allowed("api.example.com") {
		t.Fatal("the policy that followed one that cannot be read lets nothing out")
	}
}

// A kept process holds each invocation to the policy it comes with: the one
// its tenant has now, and not the one the process compiled before.
func TestAKeptProcessFollowsThePolicyOfEachInvocation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("fetched")) }))
	defer server.Close()
	target, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	manifest := manifestFor(domain.RuntimeCSJS, 64)
	manifest.Capabilities.HTTP.AllowHosts = []string{target.Hostname()}
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	source := `export default function(event) {
  try { return { statusCode: 200, body: atob(cs.http.fetch(event.url).body) } } catch (e) { return { statusCode: 200, body: String(e) } }
}`
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(source), "manifest.json": manifestRaw})
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, func(c *Config) {
		c.Spare, c.Keep = 1, 2
		c.AllowPrivateHosts = true // the test server listens on loopback
	})
	open := &egress.Policy{DefaultDeny: true, AllowedHosts: []string{target.Hostname()}}
	closed := &egress.Policy{DefaultDeny: true}
	for i, policy := range []*egress.Policy{open, open, closed, closed, open, nil, closed} {
		job := named("acme/fn@1", jobFor("acme", raw, 64, 10*time.Second))
		job.Request.Event = map[string]any{"url": server.URL}
		job.Egress = policy
		out := h.run(t.Context(), t, job)
		if out.Status != "success" || out.Result == nil {
			t.Fatalf("invocation %d = %s %+v", i, out.Status, out.Error)
		}
		if denied := strings.Contains(out.Result.Body, string(cserrors.CSEgressDenied)); denied != (policy == closed) || (!denied && out.Result.Body != "fetched") {
			t.Fatalf("invocation %d, under the policy %+v, answered %q", i, policy, out.Result.Body)
		}
	}
	if starts := h.starts(); len(starts) != 7 || strings.Join(starts[1:], ",") != "kept,kept,kept,kept,kept,kept" {
		t.Fatalf("the invocations started as %v", starts)
	}
}
