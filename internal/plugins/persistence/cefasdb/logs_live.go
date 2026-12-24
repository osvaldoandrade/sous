package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// The rows of a log written while its activation runs (domain.LogsLive).
// They are apart from those of the log stored at the end, logRow and
// logLinesRow, which a reader prefers once they are there: a write of a run
// that lands after the end changes nothing a reader sees.
const (
	// liveLogRow says which run wrote last and how many lines of its log
	// are stored. It is written after the lines it counts.
	liveLogRow = "log-live"
	// The lines of a run are in rows liveLogRow/<run>/<number of the
	// first line>, at most logLinesPerRow lines each. A part of the log is
	// written in rows from its first line on, so that the rows of a run
	// never overlap, whatever parts its writer gave.

	// liveRunRow says that a run of an activation that is not on record
	// writes its log live, and until when it may store its end.
	liveRunRow = "log-run"
	attrRun    = "run" // of the liveRunRow
)

// liveHead is what the liveLogRow of an activation holds.
type liveHead struct {
	Run   string `json:"run"`
	Lines int64  `json:"lines"`
}

// liveRun is what the liveRunRow of an activation holds.
type liveRun struct {
	Activation domain.Activation `json:"activation"`
	UntilMS    int64             `json:"until_ms"`
}

// StartLiveLog records that a run of an activation that is on record only
// once it ended starts and writes its log live. Until run.Until, or
// EndLiveLog, the activation reads as running; after it, the log ends where
// the lines of the run do, unless it was stored whole. The latest run of an
// activation takes the place of the one before.
func (s *Store) StartLiveLog(ctx context.Context, run domain.LiveLogRun) error {
	r, err := liveRunRowOf(run)
	if err != nil {
		return err
	}
	return writeFailure("live log", s.db.putAll(ctx, []row{r}))
}

// EndLiveLog says that a run StartLiveLog recorded is over and stores no
// end, instead of letting its readers wait until run.Until. It changes
// nothing when another run started since.
func (s *Store) EndLiveLog(ctx context.Context, run domain.LiveLogRun) error {
	run.Until = s.db.now()
	r, err := liveRunRowOf(run)
	if err != nil {
		return err
	}
	_, err = s.db.put(ctx, r, condition{expression: attrRun + " = :run", values: map[string]string{"run": run.Run}})
	return writeFailure("live log", err)
}

// liveRunRowOf returns the row of a run. It outlives run.Until by the TTL, so
// that whoever follows the log learns that it is over.
func liveRunRowOf(run domain.LiveLogRun) (row, error) {
	doc, err := json.Marshal(liveRun{Activation: run.Activation, UntilMS: run.Until.UnixMilli()})
	if err != nil {
		return row{}, err
	}
	return row{
		key:     activationPartition(run.Activation.Tenant, run.Activation.ActivationID).row(liveRunRow),
		doc:     doc,
		attrs:   map[string]string{attrRun: run.Run},
		expires: run.Until.Add(run.TTL),
	}, nil
}

// liveRunOf reads the run that StartLiveLog recorded last, if any.
func (s *Store) liveRunOf(ctx context.Context, p partition) (run liveRun, started bool, err error) {
	_, err = s.getJSON(ctx, "live log", p.row(liveRunRow), &run)
	if errors.Is(err, persistence.ErrNotFound) {
		return run, false, nil
	}
	return run, err == nil, err
}

// over reports whether a run can no longer store its end.
func (s *Store) over(run liveRun) bool { return s.db.now().UnixMilli() >= run.UntilMS }

// neverStored reports whether the log of an activation, which was not there
// a moment ago, will not come: the run that wrote it is over, and no other
// one, of queued work, is on record as going on. A reader that finds the log
// missing once more after that has read all there is.
func (s *Store) neverStored(ctx context.Context, p partition) (bool, error) {
	run, started, err := s.liveRunOf(ctx, p)
	if err != nil || !started || !s.over(run) {
		return false, err
	}
	var rec domain.Activation
	_, err = s.getJSON(ctx, "activation", p.row(recordRow), &rec)
	if errors.Is(err, persistence.ErrNotFound) {
		return true, nil
	}
	return err == nil && rec.Finished(), err
}

// DropLiveLog removes the lines of a run once the log of its activation is
// stored whole, which holds them too. A reader that finds them gone reads
// the whole log (errLinesGone). The row that counts them stays until it
// expires: another run may write it at any time.
func (s *Store) DropLiveLog(ctx context.Context, tenant, activationID, run string) error {
	p := activationPartition(tenant, activationID)
	low, high := p.under(liveLogRow, run)
	rows, err := s.db.list(ctx, p, low, high, 0)
	if err != nil {
		return readFailure("live log", err)
	}
	keys := make([]rowKey, len(rows))
	for i, r := range rows {
		keys[i] = r.key
	}
	return writeFailure("live log", s.db.removeAll(ctx, keys))
}

// AppendLiveLog stores, in one write, lines of the log of an activation that
// runs: rows of the lines of part, then the row that counts them. Lines
// given again, from the same first line, take the place of the ones stored.
// A part without lines writes nothing.
func (s *Store) AppendLiveLog(ctx context.Context, part domain.LiveLogPart) error {
	if len(part.Lines) == 0 {
		return nil
	}
	p := activationPartition(part.Tenant, part.ActivationID)
	expires := s.db.expiry(part.TTL)
	var rows []row
	for first := 0; first < len(part.Lines); first += logLinesPerRow {
		lines := part.Lines[first:min(len(part.Lines), first+logLinesPerRow)]
		key := p.row(liveLogRow, part.Run, number(part.First+int64(first)))
		rows = append(rows, row{key: key, doc: packLines(lines), expires: expires})
	}
	head, err := json.Marshal(liveHead{Run: part.Run, Lines: part.First + int64(len(part.Lines))})
	if err != nil {
		return err
	}
	rows = append(rows, row{key: p.row(liveLogRow), doc: head, expires: expires})
	return writeFailure("live log", s.db.putAll(ctx, rows))
}

// liveLogs reads up to limit lines from offset on of the log of the run that
// wrote last, into page, while its activation runs. Such a page never ends
// the log. An activation that has no such log reads as empty.
func (s *Store) liveLogs(ctx context.Context, p partition, offset, limit int64, page persistence.LogPage) (persistence.LogPage, error) {
	var head liveHead
	if _, err := s.getJSON(ctx, "live log", p.row(liveLogRow), &head); err != nil {
		if errors.Is(err, persistence.ErrNotFound) {
			return page, nil
		}
		return page, err
	}
	end := min(offset+limit, head.Lines)
	if offset >= end {
		return page, nil
	}
	// The row that holds the line at offset starts at most a row before it.
	from := max(0, offset-logLinesPerRow+1)
	rows, err := s.db.list(ctx, p, p.row(liveLogRow, head.Run, number(from)).sort, p.row(liveLogRow, head.Run, number(end)).sort, 0)
	if err != nil {
		return page, readFailure("live log", err)
	}
	lines, err := liveLines(rows, offset, end)
	if err != nil {
		return page, err
	}
	page.Lines = lines
	page.Next = offset + int64(len(lines))
	if page.Next < end {
		return page, errLinesGone
	}
	return page, nil
}

// errLinesGone comes with a page that lacks lines the run stored: they
// expired, or were removed once the log was stored whole (DropLiveLog).
var errLinesGone = errors.New("lines of the live log are gone")

// liveLines returns the lines from offset to end of rows of a run, in order.
// The rows of a run follow each other; a row that is not there yet ends what
// can be read.
func liveLines(rows []row, offset, end int64) ([]string, error) {
	lines := []string{}
	next := offset
	for _, r := range rows {
		first, err := firstLineOf(r.key.sort)
		if err != nil {
			return nil, err
		}
		part, err := unpackLines(r.doc)
		if err != nil {
			return nil, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode the log", err)
		}
		last := first + int64(len(part))
		if last <= next {
			continue
		}
		if first > next {
			break
		}
		lines = append(lines, part[next-first:min(last, end)-first]...)
		if next = min(last, end); next >= end {
			break
		}
	}
	return lines, nil
}

// firstLineOf reads the number of the first line of a row of a live log from
// its sort key, which ends with it.
func firstLineOf(sort string) (int64, error) {
	n, err := strconv.ParseInt(sort[strings.LastIndexByte(sort, '/')+1:], 10, 64)
	if err != nil {
		return 0, cserrors.Wrap(cserrors.CSStorageReadFailed, "a row of the log has no line number", err)
	}
	return n, nil
}
