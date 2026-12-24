package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/internal/domain"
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
	// The states that can change: an activation that waits on the queue, and
	// one that runs.
	statusQueued  = domain.ActivationQueued
	statusRunning = domain.ActivationRunning
	// tombstoneFactor is how many times longer than the record a tombstone
	// stays.
	tombstoneFactor = 4
)

// StartActivation records an activation that is not over: one that was
// queued, or one that starts running. It returns false when it writes
// nothing: the activation has a final state or, for a queued one, any record.
//
// A queued record is written where there is none, so that it never takes the
// place of a run. A running one takes the place of a queued one, and of a
// running one, which belongs to an earlier delivery that never finished or
// that lost its lease.
func (s *Store) StartActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	return s.putActivation(ctx, rec, ttl, s.startCondition(rec.Status))
}

// startCondition is the condition under which an activation in status is
// recorded as not over.
func (s *Store) startCondition(status string) condition {
	if status == statusQueued {
		return s.db.absent()
	}
	return s.db.absentOr("status = :running OR status = :queued", map[string]string{"running": statusRunning, "queued": statusQueued})
}

// CompleteActivation records the final state of a running activation. It
// returns false when the activation is not running.
func (s *Store) CompleteActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	return s.putActivation(ctx, rec, ttl, condition{expression: "status = :running", values: map[string]string{"running": statusRunning}})
}

// AbandonActivation records the final state of a queued activation that will
// not run. It returns false when the activation is not queued.
func (s *Store) AbandonActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	return s.putActivation(ctx, rec, ttl, condition{expression: "status = :queued", values: map[string]string{"queued": statusQueued}})
}

// putActivation writes the record of an activation if cond holds.
func (s *Store) putActivation(ctx context.Context, rec domain.Activation, ttl time.Duration, cond condition) (bool, error) {
	s.capResult(&rec)
	doc, err := json.Marshal(rec)
	if err != nil {
		return false, err
	}
	key := activationPartition(rec.Tenant, rec.ActivationID).row(recordRow)
	done, err := s.db.put(ctx, row{key: key, doc: doc, attrs: map[string]string{attrStatus: rec.Status}, expires: s.db.expiry(ttl)}, cond)
	return done, writeFailure("activation", err)
}

// GetActivation reads an activation. One that expired, as its tombstone
// tells, is CS_ACTIVATION_TTL_EXPIRED rather than not found. One without a
// record whose function runs now and writes a live log (StartLiveLog) reads
// as running.
func (s *Store) GetActivation(ctx context.Context, tenant, activationID string) (domain.Activation, error) {
	p := activationPartition(tenant, activationID)
	var rec domain.Activation
	_, err := s.getJSON(ctx, "activation", p.row(recordRow), &rec)
	if !errors.Is(err, persistence.ErrNotFound) {
		return rec, err
	}
	if run, started, runErr := s.liveRunOf(ctx, p); runErr != nil {
		return rec, runErr
	} else if started && !s.over(run) {
		// The run may have ended between the two reads.
		_, err = s.getJSON(ctx, "activation", p.row(recordRow), &rec)
		if errors.Is(err, persistence.ErrNotFound) {
			return run.Activation, nil
		}
		return rec, err
	}
	if _, existed, tombErr := s.db.get(ctx, p.row(tombstoneRow)); tombErr == nil && existed {
		return rec, cserrors.New(cserrors.CSActivationTTLExpired, "activation expired")
	}
	return rec, err
}

// IsActivationTerminal reports whether an activation has a final state, and
// returns it. A queued activation has none yet.
func (s *Store) IsActivationTerminal(ctx context.Context, tenant, activationID string) (bool, domain.Activation, error) {
	// An expired activation is forgotten, not finished. A request that repeats
	// its Idempotency-Key after that runs again.
	var rec domain.Activation
	_, err := s.getJSON(ctx, "activation", activationPartition(tenant, activationID).row(recordRow), &rec)
	if errors.Is(err, persistence.ErrNotFound) {
		return false, domain.Activation{}, nil
	}
	if err != nil {
		return false, domain.Activation{}, err
	}
	return rec.Finished(), rec, nil
}

// RecordActivation stores, in one write, an activation that was not recorded
// when it started: its final state, the rows that list it and its log.
func (s *Store) RecordActivation(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
	rows, err := s.recordedActivation(rec, logs, ttl)
	if err != nil {
		return err
	}
	return writeFailure("activation", s.db.putAll(ctx, rows))
}

// RecordActivations stores activations that were not recorded when they
// started, each as RecordActivation stores it, in as few writes as their rows
// fit. CefasDB makes a write durable at once, so many activations cost about
// what one does. The rows of an activation that fit one write are never
// split between two: should a later write fail, each activation is on record
// whole or not at all.
func (s *Store) RecordActivations(ctx context.Context, recs []domain.FinishedActivation) error {
	groups := make([][]row, 0, len(recs))
	for _, r := range recs {
		rows, err := s.recordedActivation(r.Activation, r.Logs, r.TTL)
		if err != nil {
			return err
		}
		groups = append(groups, rows)
	}
	return writeFailure("activations", s.db.putGroups(ctx, groups...))
}

// recordedActivation returns the rows of an activation recorded whole: its
// final state, the rows that list it, its log and its tombstone. The record
// leads. Should the rows need more than one write and a later one fail, what
// is left is an activation with part of its log, not a log, a tombstone or
// an entry of a list of an activation that is not there.
func (s *Store) recordedActivation(rec domain.Activation, logs []string, ttl time.Duration) ([]row, error) {
	s.capResult(&rec)
	doc, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	p := activationPartition(rec.Tenant, rec.ActivationID)
	listed, err := s.listedActivation(rec, ttl)
	if err != nil {
		return nil, err
	}
	logRows, err := s.logOf(p, logs, ttl)
	if err != nil {
		return nil, err
	}
	rows := append([]row{{key: p.row(recordRow), doc: doc, attrs: map[string]string{attrStatus: rec.Status}, expires: s.db.expiry(ttl)}}, listed...)
	return append(rows, logRows...), nil
}

// AppendActivationChild links a child activation to its parent. Empty ids
// link nothing.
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

// GetActivationChildren reads the children of an activation in the order
// they were linked.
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
func (s *Store) capResult(rec *domain.Activation) {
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
