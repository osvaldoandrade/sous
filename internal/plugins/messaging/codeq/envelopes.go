package codeq

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/osvaldoandrade/codeq/pkg/workerclient"

	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// delivery is a task in hand, of the queues of o, as a consumer receives it.
// codeQ counts the deliveries of a task, and apart from them those that went
// back unused.
func (p *Provider) delivery(o owner, env messaging.Envelope, t workerclient.Task) messaging.Delivery {
	return messaging.Delivery{
		Envelope: env, Number: t.Attempts, Deferrals: t.Deferrals,
		Requeued: func(ctx context.Context) (bool, error) { return p.requeued(ctx, o, t.ID) },
	}
}

// tenantEnvelope adapts a task from a tenant's queue. The queue belongs to
// the tenant, so any of its producers can write to it, with or without the
// Sous envelope. Identity never comes from the payload.
func tenantEnvelope(tenant string, t workerclient.Task) messaging.Envelope {
	var env messaging.Envelope
	if err := json.Unmarshal(t.Payload, &env); err != nil || env.Schema != messaging.EnvelopeSchema {
		env = messaging.Envelope{Schema: messaging.EnvelopeSchema, TSMS: time.Now().UnixMilli(), Type: foreignTaskType, Body: json.RawMessage(t.Payload)}
	}
	env.ID, env.Tenant = t.ID, tenant
	return env
}

// platformEnvelope reads the envelope of a task from the installation's
// queues, where only Sous publishes.
func platformEnvelope(t workerclient.Task) (messaging.Envelope, error) {
	var env messaging.Envelope
	if err := json.Unmarshal(t.Payload, &env); err != nil {
		return env, &unreadableError{fmt.Errorf("decode the envelope in task %s: %w", t.ID, err)}
	}
	if env.Schema != messaging.EnvelopeSchema {
		return env, &unreadableError{fmt.Errorf("task %s has the unknown schema %q", t.ID, env.Schema)}
	}
	env.ID = t.ID
	return env, nil
}
