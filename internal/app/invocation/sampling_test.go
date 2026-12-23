package invocation

import (
	"reflect"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// The policy that samples an activation is its trigger's, or else its
// version's; and none, which keeps the record in full, for an invocation
// whose record is read back as its outcome.
func TestWhichSamplingPolicyAnActivationHas(t *testing.T) {
	api := func(mode string) domain.Trigger {
		return domain.Trigger{Type: "api", Source: map[string]any{"mode": mode}}
	}
	ofVersion := &domain.SamplingPolicy{Mode: domain.SamplingModeHead, HeadPerMinute: 5}
	ofTrigger := &domain.SamplingPolicy{Mode: domain.SamplingModeTail, TailOnError: true}
	withPolicy := func(t domain.Trigger) domain.Trigger {
		t.Sampling = ofTrigger
		return t
	}
	for _, tt := range []struct {
		name    string
		trigger domain.Trigger
		keyed   bool
		want    *domain.SamplingPolicy
	}{
		{"a web call", domain.Trigger{Type: "http"}, false, ofVersion},
		{"a web call whose trigger has a policy", withPolicy(domain.Trigger{Type: "http"}), false, ofTrigger},
		{"a synchronous API call", api(domain.InvokeModeSync), false, ofVersion},
		{"a call of another function", domain.Trigger{Type: domain.TriggerInvoke}, false, ofVersion},
		{"a tick of a schedule", domain.Trigger{Type: "schedule"}, false, ofVersion},
		{"a message of a subscription", domain.Trigger{Type: "subscription"}, false, ofVersion},
		{"a web call with an Idempotency-Key", domain.Trigger{Type: "http"}, true, nil},
		{"a keyed call whose trigger has a policy", withPolicy(domain.Trigger{Type: "http"}), true, nil},
		{"a Cadence activity", domain.Trigger{Type: "cadence"}, false, nil},
		{"an asynchronous API call", api(domain.InvokeModeAsync), false, nil},
	} {
		req := domain.InvocationRequest{Trigger: tt.trigger, Keyed: tt.keyed}
		if got := SamplingPolicyOf(req, domain.VersionConfig{Sampling: ofVersion}); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: SamplingPolicyOf = %+v, want %+v", tt.name, got, tt.want)
		}
	}
	if got := SamplingPolicyOf(domain.InvocationRequest{Trigger: domain.Trigger{Type: "http"}}, domain.VersionConfig{}); got != nil {
		t.Errorf("a version without a policy: %+v", got)
	}
}
