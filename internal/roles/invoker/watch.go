package invoker

import "github.com/osvaldoandrade/sous/internal/app/activations"

var _ activations.Watcher = (*Executor)(nil)

// Watch tells a reader in this process, such as the control plane waiting on
// GET .../activations/{id}?wait=, when this executor recorded the final state
// of an activation. An activation run by another process is not told of: the
// reader reads the record again for it.
func (e *Executor) Watch(tenant, activationID string) (<-chan struct{}, func()) {
	return e.watchers.Watch(tenant, activationID)
}

// finishedActivation tells the readers who watch an activation that its
// final state is on record.
func (e *Executor) finishedActivation(tenant, activationID string) {
	e.watchers.Finished(tenant, activationID)
}
