package testutil

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// StartActivation calls StartActivationFn; without it, the activation
// starts: it answers true.
func (f *FakePersistence) StartActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	if f.StartActivationFn != nil {
		return f.StartActivationFn(ctx, rec, ttl)
	}
	return true, nil
}

// CompleteActivation calls CompleteActivationFn; without it, the activation
// completes: it answers true.
func (f *FakePersistence) CompleteActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	if f.CompleteActivationFn != nil {
		return f.CompleteActivationFn(ctx, rec, ttl)
	}
	return true, nil
}

// AbandonActivation calls AbandonActivationFn; without it, the activation
// was queued and ends: it answers true.
func (f *FakePersistence) AbandonActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	if f.AbandonActivationFn != nil {
		return f.AbandonActivationFn(ctx, rec, ttl)
	}
	return true, nil
}

// GetActivation calls GetActivationFn; without it, it fails as not
// implemented.
func (f *FakePersistence) GetActivation(ctx context.Context, tenant string, activationID string) (domain.Activation, error) {
	if f.GetActivationFn != nil {
		return f.GetActivationFn(ctx, tenant, activationID)
	}
	return domain.Activation{}, errors.New("not implemented")
}

// IsActivationTerminal calls IsActivationTerminalFn; without it, the
// activation has not ended.
func (f *FakePersistence) IsActivationTerminal(ctx context.Context, tenant string, activationID string) (bool, domain.Activation, error) {
	if f.IsActivationTerminalFn != nil {
		return f.IsActivationTerminalFn(ctx, tenant, activationID)
	}
	return false, domain.Activation{}, nil
}

// RecordActivation calls RecordActivationFn; without it, it succeeds.
func (f *FakePersistence) RecordActivation(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
	if f.RecordActivationFn != nil {
		return f.RecordActivationFn(ctx, rec, logs, ttl)
	}
	return nil
}

// RecordActivations calls RecordActivationsFn; without it, it records each
// activation with RecordActivation and stops at the first that fails.
func (f *FakePersistence) RecordActivations(ctx context.Context, recs []domain.FinishedActivation) error {
	if f.RecordActivationsFn != nil {
		return f.RecordActivationsFn(ctx, recs)
	}
	for _, r := range recs {
		if err := f.RecordActivation(ctx, r.Activation, r.Logs, r.TTL); err != nil {
			return err
		}
	}
	return nil
}

// SaveActivationLogs calls SaveActivationLogsFn; without it, it succeeds.
func (f *FakePersistence) SaveActivationLogs(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
	if f.SaveActivationLogsFn != nil {
		return f.SaveActivationLogsFn(ctx, rec, logs, ttl)
	}
	return nil
}

// AppendLiveLog calls AppendLiveLogFn; without it, it succeeds.
func (f *FakePersistence) AppendLiveLog(ctx context.Context, part domain.LiveLogPart) error {
	if f.AppendLiveLogFn != nil {
		return f.AppendLiveLogFn(ctx, part)
	}
	return nil
}

// StartLiveLog succeeds.
func (f *FakePersistence) StartLiveLog(context.Context, domain.LiveLogRun) error { return nil }

// EndLiveLog succeeds.
func (f *FakePersistence) EndLiveLog(context.Context, domain.LiveLogRun) error { return nil }

// DropLiveLog succeeds.
func (f *FakePersistence) DropLiveLog(context.Context, string, string, string) error { return nil }

// ListLogs calls ListLogsFn; without it, the log is empty.
func (f *FakePersistence) ListLogs(ctx context.Context, tenant string, activationID string, offset int64, limit int64) (persistence.LogPage, error) {
	if f.ListLogsFn != nil {
		return f.ListLogsFn(ctx, tenant, activationID, offset, limit)
	}
	return persistence.LogPage{}, nil
}

// AppendActivationChild calls AppendActivationChildFn; without it, it
// succeeds.
func (f *FakePersistence) AppendActivationChild(ctx context.Context, tenant string, parentID string, childID string, ttl time.Duration) error {
	if f.AppendActivationChildFn != nil {
		return f.AppendActivationChildFn(ctx, tenant, parentID, childID, ttl)
	}
	return nil
}

// GetActivationChildren calls GetActivationChildrenFn; without it, there are
// none.
func (f *FakePersistence) GetActivationChildren(ctx context.Context, tenant string, parentID string) ([]string, error) {
	if f.GetActivationChildrenFn != nil {
		return f.GetActivationChildrenFn(ctx, tenant, parentID)
	}
	return nil, nil
}
