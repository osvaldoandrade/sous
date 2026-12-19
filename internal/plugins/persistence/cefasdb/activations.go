package cefasdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// Rows of an activation's partition.
const (
	recordRow = "record"
	// tombstoneRow outlives the record and tells an expired activation from
	// one that never existed.
	tombstoneRow = "tombstone"
	logRow       = "log"       // what the log holds
	logLinesRow  = "log-lines" // log-lines/<number of the first line>
	childRow     = "child"     // child/<activation>
	attrStatus   = "status"    // of the activation
	attrAt       = "at"        // when the child was linked
	statusActive = "running"   // the only state that can change
	// tombstoneFactor is how many times longer than the record a tombstone
	// stays.
	tombstoneFactor = 4
	// logLinesPerRow keeps a log of many short lines to few rows, and lets
	// a reader find a line without reading the ones before it.
	logLinesPerRow = 256
)

// LogTruncationReason is the reason in the last line of a truncated log.
const LogTruncationReason = "log_limit_exceeded"

type logSummary struct {
	Lines     int64 `json:"lines"`
	Truncated bool  `json:"truncated"`
}

func (s *Store) StartActivation(ctx context.Context, rec api.ActivationRecord, ttl time.Duration) (bool, error) {
	// A row that says running belongs to an earlier delivery that never
	// finished, or that lost its lease. This execution replaces it.
	return s.putActivation(ctx, rec, ttl, s.db.absentOr("status = :running", map[string]string{"running": statusActive}))
}

func (s *Store) CompleteActivation(ctx context.Context, rec api.ActivationRecord, ttl time.Duration) (bool, error) {
	return s.putActivation(ctx, rec, ttl, condition{expression: "status = :running", values: map[string]string{"running": statusActive}})
}

func (s *Store) putActivation(ctx context.Context, rec api.ActivationRecord, ttl time.Duration, cond condition) (bool, error) {
	s.capResult(&rec)
	doc, err := json.Marshal(rec)
	if err != nil {
		return false, err
	}
	key := activationPartition(rec.Tenant, rec.ActivationID).row(recordRow)
	done, err := s.db.put(ctx, row{key: key, doc: doc, attrs: map[string]string{attrStatus: rec.Status}, expires: s.db.expiry(ttl)}, cond)
	return done, writeFailure("activation", err)
}

func (s *Store) GetActivation(ctx context.Context, tenant, activationID string) (api.ActivationRecord, error) {
	p := activationPartition(tenant, activationID)
	var rec api.ActivationRecord
	_, err := s.getJSON(ctx, "activation", p.row(recordRow), &rec)
	if !errors.Is(err, persistence.ErrNotFound) {
		return rec, err
	}
	if _, existed, tombErr := s.db.get(ctx, p.row(tombstoneRow)); tombErr == nil && existed {
		return rec, cserrors.New(cserrors.CSActivationTTLExpired, "activation expired")
	}
	return rec, err
}

func (s *Store) IsActivationTerminal(ctx context.Context, tenant, activationID string) (bool, api.ActivationRecord, error) {
	// An expired activation is forgotten, not finished. A request that repeats
	// its Idempotency-Key after that runs again.
	var rec api.ActivationRecord
	_, err := s.getJSON(ctx, "activation", activationPartition(tenant, activationID).row(recordRow), &rec)
	if errors.Is(err, persistence.ErrNotFound) {
		return false, api.ActivationRecord{}, nil
	}
	if err != nil {
		return false, api.ActivationRecord{}, err
	}
	return rec.Status != statusActive, rec, nil
}

// RecordActivation stores, in one write, an activation that was not recorded
// when it started: its final state and its log.
func (s *Store) RecordActivation(ctx context.Context, rec api.ActivationRecord, logs []string, ttl time.Duration) error {
	s.capResult(&rec)
	doc, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	p := activationPartition(rec.Tenant, rec.ActivationID)
	logRows, err := s.logOf(p, logs, ttl)
	if err != nil {
		return err
	}
	// The record leads. Should the rows need more than one write and a later
	// one fail, what is left is an activation with part of its log, not a log
	// or a tombstone of an activation that is not there.
	rows := append([]row{{key: p.row(recordRow), doc: doc, attrs: map[string]string{attrStatus: rec.Status}, expires: s.db.expiry(ttl)}}, logRows...)
	return writeFailure("activation", s.db.putAll(ctx, rows))
}

// SaveActivationLogs stores the log of an activation whose state StartActivation
// and CompleteActivation recorded.
func (s *Store) SaveActivationLogs(ctx context.Context, tenant, activationID string, logs []string, ttl time.Duration) error {
	rows, err := s.logOf(activationPartition(tenant, activationID), logs, ttl)
	if err != nil {
		return err
	}
	return writeFailure("activation log", s.db.putAll(ctx, rows))
}

// logOf returns the rows of a log and the tombstone of its activation.
func (s *Store) logOf(p partition, logs []string, ttl time.Duration) ([]row, error) {
	rows, err := s.logRows(p, logs, s.db.expiry(ttl))
	if err != nil {
		return nil, err
	}
	return append(rows, row{key: p.row(tombstoneRow), expires: s.db.expiry(ttl * tombstoneFactor)}), nil
}

// logRows cuts a log at the size limit and packs its lines into rows.
func (s *Store) logRows(p partition, lines []string, expires time.Time) ([]row, error) {
	lines, truncated := capLog(lines, s.limits.MaxLogBytes)
	if len(lines) == 0 {
		return nil, nil
	}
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

func (s *Store) ListLogs(ctx context.Context, tenant, activationID string, offset, limit int64) (persistence.LogPage, error) {
	p := activationPartition(tenant, activationID)
	offset = max(0, offset)
	if limit <= 0 {
		limit = 100
	}
	page := persistence.LogPage{Lines: []string{}, Next: offset}
	var summary logSummary
	if _, err := s.getJSON(ctx, "log", p.row(logRow), &summary); err != nil {
		if errors.Is(err, persistence.ErrNotFound) {
			return page, nil
		}
		return page, err
	}
	page.Truncated = summary.Truncated
	end := min(offset+limit, summary.Lines)
	if offset >= end {
		return page, nil
	}
	first := offset - offset%logLinesPerRow
	rows, err := s.db.list(ctx, p, p.row(logLinesRow, number(first)).sort, p.row(logLinesRow, number(end)).sort, 0)
	if err != nil {
		return page, readFailure("log", err)
	}
	var lines []string
	for _, r := range rows {
		part, err := unpackLines(r.doc)
		if err != nil {
			return page, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode the log", err)
		}
		lines = append(lines, part...)
	}
	if int64(len(lines)) < end-first {
		return page, cserrors.New(cserrors.CSStorageReadFailed, "a part of the log is missing")
	}
	page.Lines = lines[offset-first : end-first]
	page.Next = end
	return page, nil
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

func unpackLines(doc []byte) ([]string, error) {
	var lines []string
	r := bytes.NewReader(doc)
	for r.Len() > 0 {
		n, err := binary.ReadUvarint(r)
		if err != nil || n > uint64(r.Len()) {
			return nil, errors.New("malformed log lines")
		}
		line := make([]byte, n)
		_, _ = r.Read(line)
		lines = append(lines, string(line))
	}
	return lines, nil
}

func (s *Store) AppendActivationChild(ctx context.Context, tenant, parentID, childID string, ttl time.Duration) error {
	if parentID == "" || childID == "" {
		return nil
	}
	r := row{
		key:     activationPartition(tenant, parentID).row(childRow, childID),
		doc:     []byte(childID),
		attrs:   map[string]string{attrAt: millis(s.db.now())},
		expires: s.db.expiry(ttl),
	}
	// A second delivery of the child keeps its place among its siblings.
	_, err := s.db.put(ctx, r, s.db.absent())
	return writeFailure("activation child", err)
}

func (s *Store) GetActivationChildren(ctx context.Context, tenant, parentID string) ([]string, error) {
	p := activationPartition(tenant, parentID)
	low, high := p.under(childRow)
	rows, err := s.db.list(ctx, p, low, high, 0)
	if err != nil {
		return nil, readFailure("activation children", err)
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].attrs[attrAt] < rows[j].attrs[attrAt] })
	var children []string
	for _, r := range rows {
		children = append(children, string(r.doc))
	}
	return children, nil
}

// capResult cuts the body of a result at the configured limit and marks the
// record, so that readers can tell.
func (s *Store) capResult(rec *api.ActivationRecord) {
	if rec.Result == nil || len(rec.Result.Body) <= s.limits.MaxResultBytes {
		return
	}
	result := *rec.Result
	result.Body = truncateUTF8(result.Body, s.limits.MaxResultBytes)
	rec.Result = &result
	rec.ResultTruncated = true
}

// truncateUTF8 cuts s to at most maxBytes without splitting a character.
func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := max(0, maxBytes)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
