package codeq

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/osvaldoandrade/codeq/pkg/producerclient"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// Publish puts a message on a topic of the tenant's own queues. Topics
// reserved for the platform are refused.
func (p *Provider) Publish(ctx context.Context, topic, tenant, typ string, body any) error {
	if domain.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSCodeQPublishFailed, "topic "+topic+" is reserved for the platform")
	}
	return p.publish(ctx, tenantOwner(tenant), topic, "msg_"+uuid.NewString(), tenant, typ, body)
}

// PublishPlatform puts a message about tenant on a topic of the
// installation's queues.
func (p *Provider) PublishPlatform(ctx context.Context, topic, tenant, typ string, body any) error {
	return p.publish(ctx, platform, topic, "msg_"+uuid.NewString(), tenant, typ, body)
}

// PublishInvocation queues an invocation under its request ID, so that
// publishing it again queues nothing more.
func (p *Provider) PublishInvocation(ctx context.Context, req domain.InvocationRequest) error {
	if req.RequestID == "" {
		return cserrors.New(cserrors.CSCodeQPublishFailed, "an invocation needs a request ID")
	}
	return p.publish(ctx, platform, p.invokeTopic, req.RequestID, req.Tenant, "InvocationRequest", req)
}

// PublishDLQInvoke puts a dead letter on topic, or on the configured
// dead-letter topic when topic is empty. Without either it drops the letter.
func (p *Provider) PublishDLQInvoke(ctx context.Context, tenant, topic, id string, body any) error {
	if topic == "" {
		topic = p.dlqInvokeTopic
	}
	if topic == "" {
		return nil
	}
	return p.publish(ctx, platform, topic, id, tenant, "DeadLetter", body)
}

// publish wraps the body in an envelope and creates its task under id.
// codeQ has one task for an ID: a second create under it returns the task of
// the first, which is what lets the client send a create again.
func (p *Provider) publish(ctx context.Context, o owner, topic, id, tenant, typ string, body any) error {
	rawBody, err := json.Marshal(body)
	if err != nil {
		return cserrors.Wrap(cserrors.CSCodeQPublishFailed, "encode the message for topic "+topic, err)
	}
	create := producerclient.CreateRequest{Command: topic, TaskID: id}
	envelope := messaging.Envelope{
		Schema: messaging.EnvelopeSchema,
		ID:     id,
		TSMS:   time.Now().UnixMilli(),
		Tenant: tenant,
		Type:   typ,
		Body:   rawBody,
	}
	if o.platform {
		// A tenant's queue follows codeQ's own setting.
		create.MaxAttempts = platformDeliveries
		envelope.Trace = p.carry(ctx)
	} else {
		envelope.Trace = p.carryParent(ctx)
	}
	if create.Payload, err = json.Marshal(envelope); err != nil {
		return cserrors.Wrap(cserrors.CSCodeQPublishFailed, "encode the message for topic "+topic, err)
	}
	producer, err := p.producer(o)
	if err != nil {
		return err
	}
	// The client sends the create again, under the same ID, while codeQ does
	// not answer, for as long as the call may take.
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	if _, err := producer.Produce(ctx, create); err != nil {
		return asCSError(err, cserrors.CSCodeQPublishFailed, "publish to topic "+topic)
	}
	return nil
}
