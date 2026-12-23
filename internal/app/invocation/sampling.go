package invocation

import "github.com/osvaldoandrade/sous/internal/domain"

// SamplingPolicyOf is the sampling policy that decides what is kept of the
// activation of req, an invocation of a version whose configuration is cfg:
// the policy of its trigger, or, when the trigger carries none, the
// version's. Nil keeps the activation in full.
//
// The record of an invocation that is read back as its outcome is kept in
// full whatever the policies say, so the policy is nil for
//
//   - a call with an Idempotency-Key (req.Keyed), whose repeat is answered
//     with the outcome of the first run;
//   - a Cadence activity, which Cadence may deliver again;
//   - an asynchronous API call, whose caller reads its outcome from the
//     activation, recorded as queued when the call was accepted.
//
// Queued work whose retry policy allows more than one attempt is recorded in
// full as well: the invoker, which knows the policy, gives its trigger the
// policy always.
func SamplingPolicyOf(req domain.InvocationRequest, cfg domain.VersionConfig) *domain.SamplingPolicy {
	switch {
	case req.Keyed, req.Trigger.Type == "cadence":
		return nil
	case req.Trigger.Type == "api" && !req.CallerWaits():
		return nil
	case req.Trigger.Sampling != nil:
		return req.Trigger.Sampling
	}
	return cfg.Sampling
}
