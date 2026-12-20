package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

const (
	egressPolicyRow = "egress-policy"
	signingKeyRow   = "signing-key"
	// signingKeysRow names the rows of a tenant's key history, one per id.
	signingKeysRow = "signing-keys"
	attrHolder     = "holder"
	// attrBinding names the subscription that claimed a topic, and
	// attrSince when it did.
	attrBinding = "binding"
	attrSince   = "since"
)

// topicClaimGrace is how long a new claim of a topic holds whether or not its
// subscription is stored yet: the time between the claim and that write,
// with plenty to spare. An older claim holds while its subscription consumes
// the topic.
const topicClaimGrace = time.Minute

func (s *Store) PutSchedule(ctx context.Context, rec api.ScheduleRecord) error {
	return s.putJSON(ctx, "schedule", schedules.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0)
}

func (s *Store) ListAllSchedules(ctx context.Context) ([]api.ScheduleRecord, error) {
	return listJSON[api.ScheduleRecord](ctx, s, "schedules", schedules)
}

// DeleteSchedule also forgets where the schedule stood, so one created again
// under the same name starts over.
func (s *Store) DeleteSchedule(ctx context.Context, tenant, namespace, name string) error {
	return s.removeRecord(ctx, "schedule", schedules.row(tenant, namespace, name), scheduleInflight.row(tenant, namespace, name))
}

func (s *Store) GetSchedule(ctx context.Context, tenant, namespace, name string) (api.ScheduleRecord, error) {
	var rec api.ScheduleRecord
	_, err := s.getJSON(ctx, "schedule", schedules.row(tenant, namespace, name), &rec)
	return rec, err
}

// BeginScheduleRun marks the schedule as running for holder. It returns
// false while another holder's mark is there. Asking again for the same
// holder renews the mark, so a tick that is delivered a second time goes on.
func (s *Store) BeginScheduleRun(ctx context.Context, tenant, namespace, name, holder string, ttl time.Duration) (bool, error) {
	r := row{key: scheduleInflight.row(tenant, namespace, name), attrs: map[string]string{attrHolder: holder}, expires: s.db.expiry(ttl)}
	began, err := s.db.put(ctx, r, s.db.absentOr("holder = :holder", map[string]string{"holder": holder}))
	return began, writeFailure("running tick", err)
}

// EndScheduleRun takes holder's mark away. The mark of another holder, who
// took over after this one's expired, stays.
func (s *Store) EndScheduleRun(ctx context.Context, tenant, namespace, name, holder string) error {
	// A mark that has expired counts as none, and only a conditional write
	// can tell whose mark is there.
	r := row{key: scheduleInflight.row(tenant, namespace, name), attrs: map[string]string{attrHolder: holder}, expires: s.db.now()}
	_, err := s.db.put(ctx, r, condition{expression: "holder = :holder", values: map[string]string{"holder": holder}})
	return writeFailure("running tick", err)
}

func (s *Store) PutWorkerBinding(ctx context.Context, rec api.WorkerBinding) error {
	return s.putJSON(ctx, "worker binding", workerBindings.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0)
}

func (s *Store) ListAllWorkerBindings(ctx context.Context) ([]api.WorkerBinding, error) {
	return listJSON[api.WorkerBinding](ctx, s, "worker bindings", workerBindings)
}

func (s *Store) DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error {
	return s.removeRecord(ctx, "worker binding", workerBindings.row(tenant, namespace, name))
}

// PutSubscriptionBinding claims the topic of the binding for it, stores the
// binding, and then frees the topic the binding consumed before, if it moved.
// codeQ gives each message of a topic to one consumer, so a topic of a tenant
// has one subscription at most: while another holds the topic, the put fails
// with persistence.ErrExists. The claim is one conditional write, so of
// subscriptions created at once, one gets the topic.
func (s *Store) PutSubscriptionBinding(ctx context.Context, rec api.SubscriptionBinding) error {
	previous, err := s.GetSubscriptionBinding(ctx, rec.Tenant, rec.Namespace, rec.Name)
	if err != nil && !errors.Is(err, persistence.ErrNotFound) {
		return err
	}
	if err := s.claimTopic(ctx, rec); err != nil {
		return err
	}
	if err := s.putJSON(ctx, "subscription binding", subscriptions.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0); err != nil {
		return err
	}
	if previous.Topic != "" && previous.Topic != rec.Topic {
		return s.releaseTopic(ctx, rec.Tenant, previous.Topic, topicHolder(rec))
	}
	return nil
}

// topicHolder names a subscription in the claim of its topic. Names never
// contain a slash.
func topicHolder(rec api.SubscriptionBinding) string { return rec.Namespace + "/" + rec.Name }

// claimTopic makes rec the holder of its topic. A claim of another
// subscription that no longer holds is taken over.
func (s *Store) claimTopic(ctx context.Context, rec api.SubscriptionBinding) error {
	key := subscriptionTopics.row(rec.Tenant, rec.Topic)
	mine := map[string]string{attrBinding: topicHolder(rec)}
	for {
		claim := row{key: key, attrs: map[string]string{attrBinding: mine[attrBinding], attrSince: millis(s.db.now())}}
		claimed, err := s.db.put(ctx, claim, s.db.absentOr("binding = :binding", mine))
		if err != nil || claimed {
			return writeFailure("subscription topic", err)
		}
		stored, found, err := s.db.get(ctx, key)
		if err != nil {
			return readFailure("subscription topic", err)
		}
		if !found {
			continue // freed in between
		}
		held, err := s.topicHeld(ctx, rec.Tenant, rec.Topic, stored)
		if err != nil {
			return err
		}
		if held {
			return persistence.Exists(fmt.Sprintf("topic %s is already consumed by subscription %s", rec.Topic, stored.attrs[attrBinding]))
		}
		taken, err := s.db.put(ctx, claim, unchanged(stored))
		if err != nil || taken {
			return writeFailure("subscription topic", err)
		}
		// The claim changed since it was read: look at it again.
	}
}

// topicHeld reports whether a claim of a topic still holds: it is recent, so
// its subscription may not be stored yet, or its subscription consumes the
// topic. A claim outlives its subscription only when a process stopped
// between the two writes that remove or move one.
func (s *Store) topicHeld(ctx context.Context, tenant, topic string, claim row) (bool, error) {
	if claim.attrs[attrSince] > millis(s.db.now().Add(-topicClaimGrace)) {
		return true, nil
	}
	namespace, name, _ := strings.Cut(claim.attrs[attrBinding], "/")
	holder, err := s.GetSubscriptionBinding(ctx, tenant, namespace, name)
	if errors.Is(err, persistence.ErrNotFound) {
		return false, nil
	}
	return err == nil && holder.Enabled && holder.Topic == topic, err
}

// releaseTopic frees a topic that holder claimed, and leaves the claim of any
// other subscription. Only a conditional write can tell whose claim is there.
func (s *Store) releaseTopic(ctx context.Context, tenant, topic, holder string) error {
	freed := row{key: subscriptionTopics.row(tenant, topic), attrs: map[string]string{attrBinding: holder}, expires: s.db.now()}
	_, err := s.db.put(ctx, freed, condition{expression: "binding = :binding", values: map[string]string{"binding": holder}})
	return writeFailure("subscription topic", err)
}

func (s *Store) GetSubscriptionBinding(ctx context.Context, tenant, namespace, name string) (api.SubscriptionBinding, error) {
	var rec api.SubscriptionBinding
	_, err := s.getJSON(ctx, "subscription binding", subscriptions.row(tenant, namespace, name), &rec)
	return rec, err
}

func (s *Store) ListSubscriptionBindings(ctx context.Context, tenant, namespace string) ([]api.SubscriptionBinding, error) {
	return listJSON[api.SubscriptionBinding](ctx, s, "subscription bindings", subscriptions, tenant, namespace)
}

func (s *Store) ListAllSubscriptionBindings(ctx context.Context) ([]api.SubscriptionBinding, error) {
	return listJSON[api.SubscriptionBinding](ctx, s, "subscription bindings", subscriptions)
}

// DeleteSubscriptionBinding removes the binding, then frees its topic.
func (s *Store) DeleteSubscriptionBinding(ctx context.Context, tenant, namespace, name string) error {
	rec, err := s.GetSubscriptionBinding(ctx, tenant, namespace, name)
	if err != nil {
		return err
	}
	if err := writeFailure("subscription binding", s.db.remove(ctx, subscriptions.row(tenant, namespace, name))); err != nil {
		return err
	}
	return s.releaseTopic(ctx, tenant, rec.Topic, topicHolder(rec))
}

func (s *Store) KVGet(ctx context.Context, tenant, key string) (string, error) {
	if tenant == "" {
		return "", errNoTenant
	}
	r, _, err := s.db.get(ctx, kvKey(tenant, key))
	return string(r.doc), readFailure("key", err)
}

func (s *Store) KVSet(ctx context.Context, tenant, key, value string, ttl time.Duration) error {
	if tenant == "" {
		return errNoTenant
	}
	_, err := s.db.put(ctx, row{key: kvKey(tenant, key), doc: []byte(value), expires: s.db.expiry(ttl)}, condition{})
	return writeFailure("key", err)
}

func (s *Store) KVDel(ctx context.Context, tenant, key string) error {
	if tenant == "" {
		return errNoTenant
	}
	return writeFailure("key", s.db.remove(ctx, kvKey(tenant, key)))
}

var errNoTenant = cserrors.New(cserrors.CSValidationFailed, "a tenant is required to reach function data")

func (s *Store) GetEgressPolicy(ctx context.Context, tenant string) (api.EgressPolicy, error) {
	var policy api.EgressPolicy
	_, err := s.getJSON(ctx, "egress policy", tenantPartition(tenant).row(egressPolicyRow), &policy)
	return policy, err
}

func (s *Store) PutEgressPolicy(ctx context.Context, tenant string, policy api.EgressPolicy) error {
	policy.UpdatedAtMS = s.db.now().UnixMilli()
	return s.putJSON(ctx, "egress policy", tenantPartition(tenant).row(egressPolicyRow), policy, 0)
}

func (s *Store) GetSigningKey(ctx context.Context, tenant string) (api.TenantSigningKey, error) {
	var key api.TenantSigningKey
	_, err := s.getJSON(ctx, "signing key", tenantPartition(tenant).row(signingKeyRow), &key)
	return key, err
}

// GetSigningKeyByKID reads the key from the history, or from the active slot
// for a key stored there before the history was kept.
func (s *Store) GetSigningKeyByKID(ctx context.Context, tenant, kid string) (api.TenantSigningKey, error) {
	var key api.TenantSigningKey
	_, err := s.getJSON(ctx, "signing key", tenantPartition(tenant).row(signingKeysRow, kid), &key)
	if !errors.Is(err, persistence.ErrNotFound) {
		return key, err
	}
	active, activeErr := s.GetSigningKey(ctx, tenant)
	switch {
	case activeErr == nil && active.KID == kid:
		return active, nil
	case activeErr != nil && !errors.Is(activeErr, persistence.ErrNotFound):
		return api.TenantSigningKey{}, activeErr
	}
	return api.TenantSigningKey{}, err
}

// PutSigningKey makes key the active one and adds it to the history, in one
// batch. The key it replaces is written to the history too, in case it was
// stored before the history was kept.
func (s *Store) PutSigningKey(ctx context.Context, tenant string, key api.TenantSigningKey) error {
	keys := []api.TenantSigningKey{key}
	previous, err := s.GetSigningKey(ctx, tenant)
	switch {
	case err == nil && previous.KID != key.KID:
		keys = append(keys, previous)
	case err != nil && !errors.Is(err, persistence.ErrNotFound):
		return err
	}
	p := tenantPartition(tenant)
	rows := make([]row, 0, len(keys)+1)
	for i, k := range keys {
		doc, err := json.Marshal(k)
		if err != nil {
			return cserrors.Wrap(cserrors.CSValidationFailed, "failed to encode signing key", err)
		}
		if i == 0 {
			rows = append(rows, row{key: p.row(signingKeyRow), doc: doc})
		}
		rows = append(rows, row{key: p.row(signingKeysRow, k.KID), doc: doc})
	}
	return writeFailure("signing key", s.db.putAll(ctx, rows))
}

// AppendAuditEvent names the row by the time left until a distant date, because
// CefasDB lists in ascending order only and the history is read newest first.
func (s *Store) AppendAuditEvent(ctx context.Context, tenant, eventID string, at time.Time, event []byte, ttl time.Duration) error {
	key := auditPartition(tenant).row(number(math.MaxInt64-at.UnixMilli()), eventID)
	_, err := s.db.put(ctx, row{key: key, doc: event, expires: s.db.expiry(ttl)}, condition{})
	return writeFailure("audit event", err)
}

func (s *Store) ListAuditEvents(ctx context.Context, tenant string, limit int) ([][]byte, error) {
	p := auditPartition(tenant)
	low, high := p.under()
	rows, err := s.db.list(ctx, p, low, high, limit)
	if err != nil {
		return nil, readFailure("audit history", err)
	}
	events := make([][]byte, len(rows))
	for i, r := range rows {
		events[i] = r.doc
	}
	return events, nil
}

// AcquireLease compares expiry times written by other processes with this
// one's clock, so the clocks of an installation must agree to well within the
// lease time.
func (s *Store) AcquireLease(ctx context.Context, name, holder string, ttl time.Duration) (bool, error) {
	mine := map[string]string{attrHolder: holder}
	held, err := s.db.put(ctx, row{key: leases.row(name), attrs: mine, expires: s.db.expiry(ttl)}, s.db.absentOr("holder = :holder", mine))
	return held, writeFailure("lease", err)
}

// Idempotency returns the store of answers to requests with an
// Idempotency-Key, shared by every gateway.
func (s *Store) Idempotency() idempotency.Store { return reservations{s} }

type reservations struct{ *Store }

func reservationKey(key string) rowKey {
	return newPartition(activationsTable, "idempotency", key).row("reservation")
}

func (s reservations) Reserve(ctx context.Context, key, activationID, fingerprint string, ttl time.Duration) (idempotency.Reserved, error) {
	now := s.db.now()
	rec := idempotency.Record{ActivationID: activationID, BodyFingerprint: fingerprint, CreatedAt: now, ExpiresAt: now.Add(ttl)}
	for {
		created, err := s.write(ctx, key, rec, s.db.absent())
		if err != nil {
			return idempotency.Reserved{}, err
		}
		if created {
			return idempotency.Reserved{Created: true, Record: rec}, nil
		}
		existing, _, err := s.read(ctx, key)
		if errors.Is(err, persistence.ErrNotFound) {
			continue // it expired in between
		}
		if err != nil {
			return idempotency.Reserved{}, err
		}
		if existing.BodyFingerprint != fingerprint {
			return idempotency.Reserved{Record: existing}, idempotency.ErrConflict
		}
		return idempotency.Reserved{Record: existing}, nil
	}
}

// Start writes a new record held by its run only where none lives, and takes
// over a live one only if it is still the row that was read: of the callers
// that find the same record free, one write succeeds.
func (s reservations) Start(ctx context.Context, key, activationID, fingerprint string, ttl, runFor time.Duration) (idempotency.Started, error) {
	for {
		now := s.db.now()
		fresh := idempotency.Record{ActivationID: activationID, BodyFingerprint: fingerprint, CreatedAt: now, ExpiresAt: now.Add(ttl)}.Hold(now.Add(runFor))
		created, err := s.write(ctx, key, fresh, s.db.absent())
		if err != nil {
			return idempotency.Started{}, err
		}
		if created {
			return idempotency.Started{Run: true, Record: fresh}, nil
		}
		existing, stored, err := s.read(ctx, key)
		if errors.Is(err, persistence.ErrNotFound) {
			continue // it expired in between
		}
		if err != nil {
			return idempotency.Started{}, err
		}
		if existing.BodyFingerprint != fingerprint {
			return idempotency.Started{Record: existing}, idempotency.ErrConflict
		}
		if existing.Terminal || existing.Running(now) {
			return idempotency.Started{Record: existing}, nil
		}
		// No run holds the record: the last one released it or stopped.
		held := existing.Hold(now.Add(runFor))
		taken, err := s.write(ctx, key, held, unchanged(stored))
		if err != nil {
			return idempotency.Started{}, err
		}
		if taken {
			return idempotency.Started{Run: true, Record: held}, nil
		}
		// Another caller changed the record in between: look at it again.
	}
}

func (s reservations) Release(ctx context.Context, key, runner string) error {
	rec, stored, err := s.read(ctx, key)
	if errors.Is(err, persistence.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if rec.Terminal || rec.Runner != runner {
		return nil
	}
	// A record that changed in between is no longer this run's to release.
	_, err = s.write(ctx, key, rec.Released(), unchanged(stored))
	return err
}

func (s reservations) Commit(ctx context.Context, key, fingerprint string, result []byte, errMsg string) error {
	rec, stored, err := s.read(ctx, key)
	if err != nil {
		return err
	}
	if rec.BodyFingerprint != fingerprint {
		return idempotency.ErrConflict
	}
	rec.Result, rec.Err, rec.Terminal = result, errMsg, true
	committed, err := s.write(ctx, key, rec, unchanged(stored))
	if err == nil && !committed {
		// A concurrent request with the same key and body answered first.
		return nil
	}
	return err
}

func (s reservations) Get(ctx context.Context, key string) (idempotency.Record, bool) {
	rec, _, err := s.read(ctx, key)
	return rec, err == nil
}

func (s reservations) read(ctx context.Context, key string) (idempotency.Record, row, error) {
	var rec idempotency.Record
	stored, err := s.getJSON(ctx, "idempotency record", reservationKey(key), &rec)
	return rec, stored, err
}

func (s reservations) write(ctx context.Context, key string, rec idempotency.Record, cond condition) (bool, error) {
	doc, err := json.Marshal(rec)
	if err != nil {
		return false, fmt.Errorf("encode idempotency record: %w", err)
	}
	done, err := s.db.put(ctx, row{key: reservationKey(key), doc: doc, expires: rec.ExpiresAt}, cond)
	return done, writeFailure("idempotency record", err)
}
