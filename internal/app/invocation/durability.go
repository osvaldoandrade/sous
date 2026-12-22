package invocation

import "github.com/osvaldoandrade/sous/internal/domain"

// Deferrable reports whether the record of req, an invocation of a version
// whose configuration is cfg, may be written after its caller is answered:
// when the function's durability is async and nothing will ask for the same
// activation again before the record is written. So only a caller that waits
// is answered first, and not
//
//   - work from a queue, which is recorded when it starts, so that a second
//     delivery of the same work finds it (Record.Started);
//   - a Cadence activity, which Cadence may deliver again;
//   - a call with an Idempotency-Key (req.Keyed), whose repeat is answered
//     with the outcome of the first run.
func Deferrable(req domain.InvocationRequest, cfg domain.VersionConfig) bool {
	if cfg.Durability != domain.DurabilityAsync || req.Keyed || !req.CallerWaits() {
		return false
	}
	return req.Trigger.Type != "cadence"
}
