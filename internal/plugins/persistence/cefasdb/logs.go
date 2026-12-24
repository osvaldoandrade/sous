package cefasdb

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

const (
	// logLinesPerRow keeps a log of many short lines to few rows, and lets
	// a reader find a line without reading the ones before it.
	logLinesPerRow = 256
	// defaultLogPage is how many lines ListLogs returns when asked for none.
	defaultLogPage = 100
)

// LogTruncationReason is the reason in the last line of a truncated log.
const LogTruncationReason = "log_limit_exceeded"

// logSummary is what the log row of an activation holds. The row is written
// after the lines, also for a log without any, so a log whose row is there is
// whole.
type logSummary struct {
	Lines     int64 `json:"lines"`
	Truncated bool  `json:"truncated"`
}

// SaveActivationLogs stores, in one write, the log of the activation rec,
// whose state StartActivation and CompleteActivation recorded, and the rows
// that list it.
func (s *Store) SaveActivationLogs(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
	listed, err := s.listedActivation(rec, ttl)
	if err != nil {
		return err
	}
	rows, err := s.logOf(activationPartition(rec.Tenant, rec.ActivationID), logs, ttl)
	if err != nil {
		return err
	}
	return writeFailure("activation log", s.db.putAll(ctx, append(listed, rows...)))
}

// logOf returns the rows of a log and the tombstone of its activation.
func (s *Store) logOf(p partition, logs []string, ttl time.Duration) ([]row, error) {
	rows, err := s.logRows(p, logs, s.db.expiry(ttl))
	if err != nil {
		return nil, err
	}
	return append(rows, row{key: p.row(tombstoneRow), expires: s.db.expiry(ttl * tombstoneFactor)}), nil
}

// logRows cuts a log at the size limit and packs its lines into rows, which
// its summary follows.
func (s *Store) logRows(p partition, lines []string, expires time.Time) ([]row, error) {
	lines, truncated := capLog(lines, s.limits.MaxLogBytes)
	var rows []row
	for first := 0; first < len(lines); first += logLinesPerRow {
		part := lines[first:min(len(lines), first+logLinesPerRow)]
		rows = append(rows, row{key: p.row(logLinesRow, number(int64(first))), doc: packLines(part), expires: expires})
	}
	summary, err := json.Marshal(logSummary{Lines: int64(len(lines)), Truncated: truncated})
	if err != nil {
		return nil, err
	}
	return append(rows, row{key: p.row(logRow), doc: summary, expires: expires}), nil
}

// ListLogs reads up to limit lines of an activation's log from offset on. A
// log that is not stored whole, because its activation has not finished,
// reads as the lines written while it runs, if its function writes them
// (liveLogs), and as empty otherwise; End tells a page that reaches the end
// of a whole log, or of the lines of a run that ended without storing its log
// (neverStored).
func (s *Store) ListLogs(ctx context.Context, tenant, activationID string, offset, limit int64) (persistence.LogPage, error) {
	p := activationPartition(tenant, activationID)
	offset = max(0, offset)
	if limit <= 0 {
		limit = defaultLogPage
	}
	page := persistence.LogPage{Lines: []string{}, Next: offset}
	summary, whole, err := s.logSummaryOf(ctx, p)
	if err != nil {
		return page, err
	}
	if !whole {
		live, err := s.liveLogs(ctx, p, offset, limit, page)
		if errors.Is(err, errLinesGone) {
			// They go once the log is stored whole.
			summary, whole, err = s.logSummaryOf(ctx, p)
		}
		if err != nil {
			return page, err
		}
		if !whole && len(live.Lines) > 0 {
			return live, nil
		}
		if !whole {
			over, err := s.neverStored(ctx, p)
			if err != nil || !over {
				return live, err
			}
			// The log may have been stored since the first read.
			if summary, whole, err = s.logSummaryOf(ctx, p); err != nil || !whole {
				live.End = err == nil
				return live, err
			}
		}
	}
	page.Truncated = summary.Truncated
	end := min(offset+limit, summary.Lines)
	page.End = end >= summary.Lines
	if offset >= end {
		return page, nil
	}
	first := offset - offset%logLinesPerRow
	lines, err := s.readLines(ctx, p, first, end)
	if err != nil {
		return page, err
	}
	page.Lines = lines[offset-first : end-first]
	page.Next = end
	return page, nil
}

// logSummaryOf reads the summary of a log that is stored whole; whole is
// false for one that is not.
func (s *Store) logSummaryOf(ctx context.Context, p partition) (summary logSummary, whole bool, err error) {
	_, err = s.getJSON(ctx, "log", p.row(logRow), &summary)
	if errors.Is(err, persistence.ErrNotFound) {
		return summary, false, nil
	}
	return summary, err == nil, err
}

// readLines reads the rows that hold the lines from first, which starts a
// row, to end.
func (s *Store) readLines(ctx context.Context, p partition, first, end int64) ([]string, error) {
	rows, err := s.db.list(ctx, p, p.row(logLinesRow, number(first)).sort, p.row(logLinesRow, number(end)).sort, 0)
	if err != nil {
		return nil, readFailure("log", err)
	}
	var lines []string
	for _, r := range rows {
		part, err := unpackLines(r.doc)
		if err != nil {
			return nil, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode the log", err)
		}
		lines = append(lines, part...)
	}
	if int64(len(lines)) < end-first {
		return nil, cserrors.New(cserrors.CSStorageReadFailed, "a part of the log is missing")
	}
	return lines, nil
}

// capLog returns the lines that fit maxBytes, followed by a line that says the
// log was cut if any did not.
func capLog(lines []string, maxBytes int) ([]string, bool) {
	used := 0
	for i, line := range lines {
		if used+len(line) <= maxBytes {
			used += len(line)
			continue
		}
		kept := append([]string(nil), lines[:i]...)
		if cut := truncateUTF8(line, maxBytes-used); cut != "" {
			kept = append(kept, cut)
		}
		notice, _ := json.Marshal(map[string]any{"truncated": true, "reason": LogTruncationReason, "limit_bytes": maxBytes})
		return append(kept, string(notice)), true
	}
	return lines, false
}

// packLines and unpackLines encode lines by length, so that their size is what
// the log limit counted and any byte is kept.
func packLines(lines []string) []byte {
	var out []byte
	for _, line := range lines {
		out = binary.AppendUvarint(out, uint64(len(line)))
		out = append(out, line...)
	}
	return out
}

// errMalformedLines is a row of log lines that packLines did not write.
var errMalformedLines = errors.New("malformed log lines")

func unpackLines(doc []byte) ([]string, error) {
	var lines []string
	for len(doc) > 0 {
		n, size := binary.Uvarint(doc)
		if size <= 0 {
			return nil, errMalformedLines
		}
		doc = doc[size:]
		if n > uint64(len(doc)) {
			return nil, errMalformedLines
		}
		lines = append(lines, string(doc[:n]))
		doc = doc[n:]
	}
	return lines, nil
}
