package control

import (
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/activations"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/invoke"
)

// readOptions are how the reads of activations learn that one finished: from
// the invoker of this process, when there is one, and by reading the record
// again otherwise.
func (s *server) readOptions() []activations.Option {
	if watcher, ok := s.invoker.(activations.Watcher); ok {
		return []activations.Option{activations.WithWatcher(watcher)}
	}
	return nil
}

// waitOf reads the query parameter wait of GET .../activations/{id}: a
// duration such as 30s or 1m, or a number of seconds. A missing wait is none;
// one that is not a duration, or is below nothing, is CS_VALIDATION_FAILED.
// Await cuts it to activations.MaxWait.
func waitOf(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	if seconds, err := strconv.ParseInt(raw, 10, 64); err == nil && seconds >= 0 {
		// Cut before it is multiplied, so that it cannot overflow.
		return time.Duration(min(seconds, int64(activations.MaxWait/time.Second))) * time.Second, nil
	}
	wait, err := time.ParseDuration(raw)
	if err != nil || wait < 0 {
		return 0, cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf("wait must be a duration such as 30s, or a number of seconds, not %q", raw))
	}
	return wait, nil
}

// allowWait lets the answer to a request that waits for an activation be
// written after the wait, which may be longer than the server's write
// timeout.
func (s *server) allowWait(w http.ResponseWriter, r *http.Request, wait time.Duration) {
	if wait = activations.WaitOf(wait); wait == 0 {
		return
	}
	if err := invoke.ExtendWriteDeadline(w, time.Now().Add(wait), s.cfg.ControlTimeouts().Write); err != nil {
		s.logger.Warn(r.Context(), "the answer of a long wait for an activation may be cut at the write timeout: "+err.Error())
	}
}
