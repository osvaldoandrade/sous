package codeq

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// delivery is a task in hand as a consumer receives it.
func delivery(env messaging.Envelope, t task) messaging.Delivery {
	return messaging.Delivery{Envelope: env, Number: deliveryNumber(t), Deferrals: t.Deferrals}
}

// tenantEnvelope adapts a task from a tenant's queue. The queue belongs to
// the tenant, so any of its producers can write to it, with or without the
// Sous envelope. Identity never comes from the payload.
func tenantEnvelope(tenant string, t task) messaging.Envelope {
	var env messaging.Envelope
	if err := json.Unmarshal([]byte(t.Payload), &env); err != nil || env.Schema != messaging.EnvelopeSchema {
		env = messaging.Envelope{Schema: messaging.EnvelopeSchema, TSMS: time.Now().UnixMilli(), Type: foreignTaskType, Body: json.RawMessage(t.Payload)}
	}
	env.ID, env.Tenant = t.ID, tenant
	return env
}

// platformEnvelope reads the envelope of a task from the installation's
// queues, where only Sous publishes.
func platformEnvelope(t task) (messaging.Envelope, error) {
	var env messaging.Envelope
	if err := json.Unmarshal([]byte(t.Payload), &env); err != nil {
		return env, fmt.Errorf("decode the envelope in task %s: %w", t.ID, err)
	}
	if env.Schema != messaging.EnvelopeSchema {
		return env, fmt.Errorf("task %s has the unknown schema %q", t.ID, env.Schema)
	}
	env.ID = t.ID
	return env, nil
}
