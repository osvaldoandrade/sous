package invocation

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Record is what an invocation leaves on record once its function ran.
type Record struct {
	// Activation is the final state of the activation.
	Activation domain.Activation
	// Logs is the log to keep with it; nil keeps none.
	Logs []string
	// TTL is how long the record lives.
	TTL time.Duration
	// Started says that Start recorded the activation when it began, as it
	// does for work that nobody waits for: the final state completes that
	// record. Otherwise the activation is recorded whole.
	Started bool
	// Deferred says that the record may be written after Finish returned,
	// as Deferrable decides. A recorder that writes every record before it
	// returns, as DurableRecorder does, writes this one too.
	Deferred bool
	// Written, when set, is called once the activation and its log are
	// stored, by whichever goroutine stored them: it must not wait. It is
	// not called for a record that could not be written.
	Written func()
}

// Stored calls Written, if the record has it.
func (r Record) Stored() {
	if r.Written != nil {
		r.Written()
	}
}

// Recorder makes the activations of an invoker durable.
//
// Start records that queued work runs, before it runs, so that a second
// delivery of the same work finds it; it returns false when the activation
// already reached its final state. Finish records the final state and the
// log. An invocation is answered once Finish returned, so what Finish
// accepted must be readable once it is durable; an implementation that
// writes after Finish returned, in batches, must say so to its callers and
// drain what it holds when it is closed. Package deferred has one, for the
// records that Deferrable lets wait.
type Recorder interface {
	Start(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error)
	Finish(ctx context.Context, rec Record) error
}

// ActivationWriter writes the records of activations.
type ActivationWriter interface {
	StartActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error)
	CompleteActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error)
	RecordActivation(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error
	SaveActivationLogs(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error
}

// finishTimeout bounds the writes of Finish. They run whether or not the
// caller of the invocation is still there: the function ran.
const finishTimeout = 10 * time.Second

// DurableRecorder writes each record before it returns: an activation that
// was not started in one write, and the final state and the log of one that
// was in two.
type DurableRecorder struct {
	store ActivationWriter
}

// NewDurableRecorder returns a recorder that writes to store.
func NewDurableRecorder(store ActivationWriter) DurableRecorder {
	return DurableRecorder{store: store}
}

// Start records that an activation runs.
func (r DurableRecorder) Start(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	return r.store.StartActivation(ctx, rec, ttl)
}

// Finish records the final state of an activation and its log. It fails
// with CS_STORAGE_CAS_FAILED when a started activation is no longer running:
// another run completed it.
func (r DurableRecorder) Finish(ctx context.Context, rec Record) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()
	final := rec.Activation
	if !rec.Started {
		if err := r.store.RecordActivation(ctx, final, rec.Logs, rec.TTL); err != nil {
			return err
		}
		rec.Stored()
		return nil
	}
	updated, err := r.store.CompleteActivation(ctx, final, rec.TTL)
	if err != nil {
		return err
	}
	if !updated {
		return cserrors.New(cserrors.CSStorageCASFailed, "activation state changed concurrently")
	}
	if err := r.store.SaveActivationLogs(ctx, final, rec.Logs, rec.TTL); err != nil {
		return err
	}
	rec.Stored()
	return nil
}
