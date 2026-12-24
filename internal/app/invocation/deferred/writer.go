package deferred

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// write is the writer: it takes the records of the queue a batch at a time
// and writes each batch, until Close, and then writes what is left.
func (r *Recorder) write() {
	defer close(r.done)
	for {
		select {
		case first := <-r.queue:
			r.flush(r.collect(first))
		case <-r.stop:
			for {
				select {
				case first := <-r.queue:
					r.flush(r.collect(first))
				default:
					return
				}
			}
		}
	}
}

// collect returns first and the records that follow it in the queue, as many
// as a batch takes. A write takes no more than what waited while the one
// before it ran: under load the batches grow, and alone a record is written
// at once.
func (r *Recorder) collect(first entry) []entry {
	r.batch = append(r.batch[:0], first)
	size := first.size
	for len(r.batch) < r.opts.Batch && size < r.opts.BatchBytes {
		select {
		case e := <-r.queue:
			r.batch = append(r.batch, e)
			size += e.size
			continue
		default:
		}
		break
	}
	r.bytes.Add(-int64(size))
	r.opts.Metrics.ActivationQueue(len(r.queue))
	return r.batch
}

// flush writes a batch. A batch that fails after its attempts may hold a
// record that cannot be written, and is written again a record at a time,
// unless the storage is unavailable or the recorder gives up.
func (r *Recorder) flush(batch []entry) {
	defer func() {
		clear(r.batch[:cap(r.batch)])
		clear(r.recs[:cap(r.recs)])
	}()
	err := r.writeAll(batch)
	if err == nil {
		return
	}
	if len(batch) == 1 || r.ctx.Err() != nil || unavailable(err) {
		r.fail(batch, err)
		return
	}
	for i := range batch {
		if err := r.writeAll(batch[i : i+1]); err != nil {
			r.fail(batch[i:i+1], err)
		}
	}
}

// writeAll writes the records of batch in one write of the storage, with the
// attempts the options give, and measures the write that succeeds.
func (r *Recorder) writeAll(batch []entry) error {
	r.recs = r.recs[:0]
	for _, e := range batch {
		r.recs = append(r.recs, e.rec)
	}
	recs := r.recs
	wait := r.opts.Backoff
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(r.ctx, r.opts.WriteTimeout)
		err := r.store.RecordActivations(ctx, recs)
		cancel()
		if err == nil {
			r.opts.Metrics.ActivationsWritten(len(batch), r.opts.Now().Sub(batch[0].queued))
			for _, e := range batch {
				e.written()
			}
			return nil
		}
		if attempt >= r.opts.Attempts || r.ctx.Err() != nil {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-r.ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
		wait *= 2
	}
}

// fail logs and counts the records of batch, which were not written.
func (r *Recorder) fail(batch []entry, err error) {
	r.opts.Metrics.ActivationsFailed(len(batch))
	if r.opts.Logger == nil {
		return
	}
	const named = 20
	activations := make([]string, 0, min(len(batch), named))
	for _, e := range batch[:min(len(batch), named)] {
		activations = append(activations, e.rec.Activation.Tenant+"/"+e.rec.Activation.ActivationID)
	}
	more := ""
	if len(batch) > named {
		more = fmt.Sprintf(" and %d more", len(batch)-named)
	}
	// The writes ended: the log line is not part of any of them.
	r.opts.Logger.Error(context.WithoutCancel(r.ctx), fmt.Sprintf("%d activations whose callers were answered were not written (%s%s): %v",
		len(batch), strings.Join(activations, ", "), more, err))
}

// unavailable reports whether err says that the storage cannot be reached,
// so that writing the records one at a time would fail as well.
func unavailable(err error) bool {
	var csErr *cserrors.CSError
	return errors.As(err, &csErr) && csErr.Code == cserrors.CSStorageUnavailable ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}
