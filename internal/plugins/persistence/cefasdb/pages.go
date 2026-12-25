package cefasdb

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// scanChunk is how many rows a query of a list asks for at most, once the
// first query of a page, which asks for one row more than the page holds,
// did not fill it.
const scanChunk = 500

// errBadCursor is the after of a list that names no row of its range.
func errBadCursor() error {
	return cserrors.New(cserrors.CSValidationFailed, "cursor: not a cursor of this list")
}

// pageRange is the rows of a partition that a list walks, in the order of
// their sort keys: low <= sort key < high.
type pageRange struct {
	p         partition
	low, high string
	// named, when set, says whether a position has the shape of the
	// names of the rows, for a range whose bounds do not tell.
	named func(position string) bool
}

// span returns the range of the rows of p under parts.
func span(p partition, parts ...string) pageRange {
	low, high := p.under(parts...)
	return pageRange{p: p, low: low, high: high}
}

// timeSpan returns the range of the rows of p that are named by the time
// left until a distant date, as the lists that are read newest first are,
// and that fall at or after sinceMS and before untilMS. A bound of 0 or less
// is none.
func timeSpan(p partition, sinceMS, untilMS int64) pageRange {
	r := span(p)
	r.named = isNewestFirst
	if untilMS > 0 {
		r.low = max(r.low, p.name+separator+number(math.MaxInt64-untilMS+1))
	}
	if sinceMS > 0 {
		r.high = min(r.high, p.name+separator+number(math.MaxInt64-sinceMS+1))
	}
	return r
}

// newestFirst names a row of a list read newest first: the time left until
// a distant date, then id.
func newestFirst(atMS int64, id string) []string {
	return []string{number(math.MaxInt64 - atMS), id}
}

// isNewestFirst reports whether position is the name newestFirst gives a
// row.
func isNewestFirst(position string) bool {
	digits, _, ok := strings.Cut(position, "/")
	return ok && len(digits) == len(number(0)) && strings.Trim(digits, "0123456789") == ""
}

// start returns the sort key a page starts at: low for the first page, and
// right after the row that after names for the next ones. after is a
// position that next returned.
func (r pageRange) start(after string) (string, error) {
	if after == "" {
		return r.low, nil
	}
	key := r.p.name + separator + after
	if key < r.low || key >= r.high || r.named != nil && !r.named(after) {
		return "", errBadCursor()
	}
	return key + "\x00", nil
}

// next returns the position of the row with the sort key sort: what start
// takes to go on after it. It is the sort key without the name of the
// partition.
func (r pageRange) next(sort string) string {
	return strings.TrimPrefix(sort, r.p.name+separator)
}

// scanJSON reads the page of r after the position after: up to limit
// records that keep accepts, or all when keep is nil, and the position of
// the page after it, "" when r has no more rows. It looks at no more than
// budget rows, or limit+1 when budget is smaller, and stops early with the
// records it found. A row only staged is not a record yet, and is left out.
// A row that cannot be decoded is reported and left out, so that it does not
// take the others down.
func scanJSON[T any](ctx context.Context, s *Store, what string, r pageRange, after string, limit, budget int, keep func(T) bool) ([]T, string, error) {
	from, err := r.start(after)
	if err != nil || limit <= 0 || from >= r.high {
		return nil, "", err
	}
	budget = max(budget, limit+1)
	out := make([]T, 0, min(limit, scanChunk))
	var lastKept, lastSeen string
	for seen, chunk := 0, limit+1; seen < budget; chunk = scanChunk {
		chunk = min(chunk, budget-seen)
		rows, err := s.db.list(ctx, r.p, from, r.high, chunk)
		if err != nil {
			return nil, "", readFailure(what, err)
		}
		for _, row := range rows {
			seen++
			lastSeen = row.key.sort
			if row.staged() {
				continue
			}
			var value T
			if err := json.Unmarshal(row.doc, &value); err != nil {
				s.logger.Warn(ctx, fmt.Sprintf("skipped an unreadable record of %s at %s: %v", what, row.key.sort, err))
				continue
			}
			if keep != nil && !keep(value) {
				continue
			}
			if len(out) == limit {
				return out, r.next(lastKept), nil
			}
			out, lastKept = append(out, value), row.key.sort
		}
		if len(rows) < chunk {
			return out, "", nil
		}
		from = lastSeen + "\x00"
	}
	return out, r.next(lastSeen), nil
}
