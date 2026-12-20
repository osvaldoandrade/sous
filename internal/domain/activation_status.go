package domain

// The states of an activation that is not over. A queued activation waits on
// the queue for an invoker, from the moment the caller who does not wait was
// answered; a running one runs. Every other status, such as success, error or
// timeout, is final.
const (
	ActivationQueued  = "queued"
	ActivationRunning = "running"
)

// Finished reports whether the activation reached its final state.
func (a Activation) Finished() bool {
	return a.Status != ActivationQueued && a.Status != ActivationRunning
}
