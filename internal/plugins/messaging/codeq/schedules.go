package codeq

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// PutSchedule makes codeQ put the schedule's message, in the envelope that
// platform consumers read, on the schedules topic at every slot.
func (p *Provider) PutSchedule(ctx context.Context, s messaging.Schedule) error {
	body, err := json.Marshal(s.Body)
	if err != nil {
		return cserrors.Wrap(cserrors.CSValidationFailed, "encode the message of schedule "+s.Name, err)
	}
	payload, err := json.Marshal(messaging.Envelope{Schema: messaging.EnvelopeSchema, Tenant: s.Tenant, Type: "ScheduleTick", Body: body})
	if err != nil {
		return cserrors.Wrap(cserrors.CSValidationFailed, "encode the message of schedule "+s.Name, err)
	}
	spec := scheduleSpec{
		Cron:        s.Rule,
		Timezone:    s.Timezone,
		Command:     p.scheduleTopic,
		Payload:     payload,
		MaxAttempts: platformDeliveries,
		Paused:      s.Paused,
	}
	err = p.retry(ctx, func() error { return p.client.putSchedule(ctx, platform, s.Name, spec) })
	var refused *statusError
	if errors.As(err, &refused) && (refused.status == http.StatusUnprocessableEntity || refused.status == http.StatusBadRequest) {
		return cserrors.New(cserrors.CSValidationFailed, "the schedule is not valid: "+refused.said())
	}
	return p.scheduleError(err, "set schedule "+s.Name)
}

// DeleteSchedule removes a schedule from codeQ. One that is not there is no
// error.
func (p *Provider) DeleteSchedule(ctx context.Context, name string) error {
	err := p.retry(ctx, func() error { return p.client.deleteSchedule(ctx, platform, name) })
	return p.scheduleError(err, "delete schedule "+name)
}

// ListSchedules returns the schedules of the installation that tick on its
// schedules topic, without their messages. One whose ticks codeQ may deliver
// otherwise than PutSchedule asks for now is outdated: an older version put
// it with more deliveries, to leave room for what no longer uses them.
func (p *Provider) ListSchedules(ctx context.Context) ([]messaging.Schedule, error) {
	var entries []scheduleEntry
	err := p.retry(ctx, func() (err error) {
		entries, err = p.client.listSchedules(ctx, platform)
		return err
	})
	if err != nil {
		return nil, p.scheduleError(err, "list the schedules")
	}
	out := make([]messaging.Schedule, 0, len(entries))
	for _, e := range entries {
		if e.Spec.Command == p.scheduleTopic {
			out = append(out, messaging.Schedule{
				Name: e.Name, Rule: e.Spec.Cron, Timezone: e.Spec.Timezone, Paused: e.Spec.Paused,
				Outdated: e.Spec.MaxAttempts != platformDeliveries,
			})
		}
	}
	return out, nil
}

// scheduleError explains the failures that are a matter of setup: codeQ lets
// a token manage the schedules of its tenant only with the scope
// codeq:schedules:manage, which codeq:admin includes, and takes no token it
// does not trust.
func (p *Provider) scheduleError(err error, action string) error {
	switch {
	case err == nil:
		return nil
	case hasStatus(err, http.StatusForbidden):
		return cserrors.Wrap(cserrors.CSCodeQUnavailable,
			"codeQ does not let the installation manage schedules; its credential needs the scope codeq:schedules:manage", err)
	case hasStatus(err, http.StatusUnauthorized):
		return cserrors.Wrap(cserrors.CSCodeQUnavailable,
			"codeQ does not accept the installation's credential; check that it trusts this Tikti", err)
	}
	return asCSError(err, cserrors.CSCodeQPublishFailed, action)
}
