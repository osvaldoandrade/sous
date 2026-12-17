package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

const (
	egressPolicyRow = "egress-policy"
	signingKeyRow   = "signing-key"
	attrHolder      = "holder"
)

func (s *Store) PutSchedule(ctx context.Context, rec api.ScheduleRecord) error {
	return s.putJSON(ctx, "schedule", schedules.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0)
}

func (s *Store) ListAllSchedules(ctx context.Context) ([]api.ScheduleRecord, error) {
	return listJSON[api.ScheduleRecord](ctx, s, "schedules", schedules)
}

// DeleteSchedule also forgets where the schedule stood, so one created again
// under the same name starts over.
func (s *Store) DeleteSchedule(ctx context.Context, tenant, namespace, name string) error {
	return writeFailure("schedule", s.db.remove(ctx,
		schedules.row(tenant, namespace, name),
		scheduleStates.row(tenant, namespace, name),
		scheduleInflight.row(tenant, namespace, name)))
}

func (s *Store) GetScheduleState(ctx context.Context, tenant, namespace, name string) (api.ScheduleState, error) {
	var state api.ScheduleState
	_, err := s.getJSON(ctx, "schedule state", scheduleStates.row(tenant, namespace, name), &state)
	if errors.Is(err, persistence.ErrNotFound) {
		return api.ScheduleState{}, nil
	}
	return state, err
}

func (s *Store) PutScheduleState(ctx context.Context, tenant, namespace, name string, state api.ScheduleState) error {
	if err := s.putJSON(ctx, "schedule state", scheduleStates.row(tenant, namespace, name), state, 0); err != nil {
		return cserrors.Wrap(cserrors.CSSchedulerStateWrite, "failed to write schedule state", err)
	}
	return nil
}

func (s *Store) SetScheduleInflight(ctx context.Context, tenant, namespace, name, activationID string, ttl time.Duration) error {
	return s.putJSON(ctx, "running tick", scheduleInflight.row(tenant, namespace, name), activationID, ttl)
}

func (s *Store) GetScheduleInflight(ctx context.Context, tenant, namespace, name string) (string, error) {
	var activationID string
	_, err := s.getJSON(ctx, "running tick", scheduleInflight.row(tenant, namespace, name), &activationID)
	if errors.Is(err, persistence.ErrNotFound) {
		return "", nil
	}
	return activationID, err
}

func (s *Store) ClearScheduleInflight(ctx context.Context, tenant, namespace, name string) error {
	return writeFailure("running tick", s.db.remove(ctx, scheduleInflight.row(tenant, namespace, name)))
}

func (s *Store) PutWorkerBinding(ctx context.Context, rec api.WorkerBinding) error {
	return s.putJSON(ctx, "worker binding", workerBindings.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0)
}

func (s *Store) ListAllWorkerBindings(ctx context.Context) ([]api.WorkerBinding, error) {
	return listJSON[api.WorkerBinding](ctx, s, "worker bindings", workerBindings)
}

func (s *Store) DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error {
	return writeFailure("worker binding", s.db.remove(ctx, workerBindings.row(tenant, namespace, name)))
}

func (s *Store) PutSubscriptionBinding(ctx context.Context, rec api.SubscriptionBinding) error {
	return s.putJSON(ctx, "subscription binding", subscriptions.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0)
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

func (s *Store) DeleteSubscriptionBinding(ctx context.Context, tenant, namespace, name string) error {
	return writeFailure("subscription binding", s.db.remove(ctx, subscriptions.row(tenant, namespace, name)))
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

func (s *Store) PutSigningKey(ctx context.Context, tenant string, key api.TenantSigningKey) error {
	return s.putJSON(ctx, "signing key", tenantPartition(tenant).row(signingKeyRow), key, 0)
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
