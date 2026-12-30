package codeq

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/osvaldoandrade/codeq/pkg/adminclient"
	codeq "github.com/osvaldoandrade/codeq/pkg/domain"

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
	spec := adminclient.ScheduleSpec{
		Cron:        s.Rule,
		Timezone:    s.Timezone,
		Command:     p.scheduleTopic,
		Payload:     payload,
		MaxAttempts: platformDeliveries,
		Paused:      s.Paused,
	}
	err = p.administer(ctx, func(ctx context.Context, admin *adminclient.Client) error {
		_, err := admin.PutSchedule(ctx, s.Name, spec)
		return err
	})
	if refused := codeq.AsError(err); refused != nil && (errors.Is(err, codeq.ErrValidationFailed) || errors.Is(err, codeq.ErrInvalidRequest)) {
		return cserrors.New(cserrors.CSValidationFailed, "the schedule is not valid: "+said(refused))
	}
	return p.scheduleError(err, "set schedule "+s.Name)
}

// DeleteSchedule removes a schedule from codeQ. One that is not there is no
// error.
func (p *Provider) DeleteSchedule(ctx context.Context, name string) error {
	err := p.administer(ctx, func(ctx context.Context, admin *adminclient.Client) error {
		return admin.DeleteSchedule(ctx, name)
	})
	return p.scheduleError(err, "delete schedule "+name)
}

// ListSchedules returns the schedules of the installation that tick on its
// schedules topic, without their messages. One whose ticks codeQ may deliver
// otherwise than PutSchedule asks for now is outdated: an older version put
// it with more deliveries, to leave room for what no longer uses them.
func (p *Provider) ListSchedules(ctx context.Context) ([]messaging.Schedule, error) {
	out := []messaging.Schedule{}
	err := p.administer(ctx, func(ctx context.Context, admin *adminclient.Client) error {
		out = out[:0]
		for schedule, err := range admin.Schedules(ctx, adminclient.ScheduleQuery{}) {
			if err != nil {
				return err
			}
			if schedule.Spec.Command == p.scheduleTopic {
				out = append(out, messaging.Schedule{
					Name: schedule.Name, Rule: schedule.Spec.Cron, Timezone: schedule.Spec.Timezone, Paused: schedule.Spec.Paused,
					Outdated: schedule.Spec.MaxAttempts != platformDeliveries,
				})
			}
		}
		return nil
	})
	if err != nil {
		return nil, p.scheduleError(err, "list the schedules")
	}
	return out, nil
}

// administer makes one call of the administrator of the installation's
// schedules. The client waits out a codeQ without a leader, for as long as
// the call may take.
func (p *Provider) administer(ctx context.Context, call func(context.Context, *adminclient.Client) error) error {
	admin, err := p.administrator()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	return call(ctx, admin)
}

// scheduleError explains the failures that are a matter of setup: codeQ lets
// a token manage the schedules of its tenant only with the scope
// codeq:schedules:manage, which codeq:admin includes, and takes no token it
// does not trust.
func (p *Provider) scheduleError(err error, action string) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, codeq.ErrForbidden):
		return cserrors.Wrap(cserrors.CSCodeQUnavailable,
			"codeQ does not let the installation manage schedules; its credential needs the scope codeq:schedules:manage", err)
	case errors.Is(err, codeq.ErrUnauthorized):
		return cserrors.Wrap(cserrors.CSCodeQUnavailable,
			"codeQ does not accept the installation's credential; check that it trusts this Tikti", err)
	}
	return asCSError(err, cserrors.CSCodeQPublishFailed, action)
}
