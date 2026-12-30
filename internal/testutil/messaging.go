package testutil

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// FakeMessaging answers each call with the function of the same name, if it
// is set, and with a plain default otherwise: a publish succeeds, and a
// consumer waits until its context ends.
type FakeMessaging struct {
	PingFn               func(context.Context) error
	PublishFn            func(context.Context, string, string, string, any) error
	ConsumeTopicFn       func(context.Context, string, string, messaging.Handler) error
	PublishPlatformFn    func(context.Context, string, string, string, any) error
	ConsumePlatformFn    func(context.Context, string, messaging.Handler) error
	PublishInvocationFn  func(context.Context, domain.InvocationRequest) error
	ConsumeInvocationsFn func(context.Context, messaging.InvocationHandler) error
	PublishDLQInvokeFn   func(context.Context, string, string, string, any) error
	PutScheduleFn        func(context.Context, messaging.Schedule) error
	DeleteScheduleFn     func(context.Context, string) error
	ListSchedulesFn      func(context.Context) ([]messaging.Schedule, error)
	ConsumeSchedulesFn   func(context.Context, messaging.Handler) error
	CloseFn              func() error
}

var _ messaging.Provider = (*FakeMessaging)(nil)

// Close calls CloseFn; without it, it succeeds.
func (f *FakeMessaging) Close() error {
	if f.CloseFn != nil {
		return f.CloseFn()
	}
	return nil
}

// Ping calls PingFn; without it, the broker is up.
func (f *FakeMessaging) Ping(ctx context.Context) error {
	if f.PingFn != nil {
		return f.PingFn(ctx)
	}
	return nil
}

// Publish calls PublishFn; without it, it succeeds.
func (f *FakeMessaging) Publish(ctx context.Context, topic, tenant, typ string, body any) error {
	if f.PublishFn != nil {
		return f.PublishFn(ctx, topic, tenant, typ, body)
	}
	return nil
}

// ConsumeTopic calls ConsumeTopicFn once for each of the workers, at the
// same time; without it, it waits until ctx ends, as a consumer of an empty
// queue does.
func (f *FakeMessaging) ConsumeTopic(ctx context.Context, tenant, topic string, workers int, handler messaging.Handler) error {
	if f.ConsumeTopicFn != nil {
		return each(workers, func() error { return f.ConsumeTopicFn(ctx, tenant, topic, handler) })
	}
	<-ctx.Done()
	return nil
}

// PublishPlatform calls PublishPlatformFn; without it, it succeeds.
func (f *FakeMessaging) PublishPlatform(ctx context.Context, topic, tenant, typ string, body any) error {
	if f.PublishPlatformFn != nil {
		return f.PublishPlatformFn(ctx, topic, tenant, typ, body)
	}
	return nil
}

// ConsumePlatform calls ConsumePlatformFn once for each of the workers, at
// the same time; without it, it waits until ctx ends, as a consumer of an
// empty queue does.
func (f *FakeMessaging) ConsumePlatform(ctx context.Context, topic string, workers int, handler messaging.Handler) error {
	if f.ConsumePlatformFn != nil {
		return each(workers, func() error { return f.ConsumePlatformFn(ctx, topic, handler) })
	}
	<-ctx.Done()
	return nil
}

// PublishInvocation calls PublishInvocationFn; without it, it succeeds.
func (f *FakeMessaging) PublishInvocation(ctx context.Context, req domain.InvocationRequest) error {
	if f.PublishInvocationFn != nil {
		return f.PublishInvocationFn(ctx, req)
	}
	return nil
}

// ConsumeInvocations calls ConsumeInvocationsFn once for each of the
// workers, at the same time; without it, it waits until ctx ends, as a
// consumer of an empty queue does.
func (f *FakeMessaging) ConsumeInvocations(ctx context.Context, workers int, handler messaging.InvocationHandler) error {
	if f.ConsumeInvocationsFn != nil {
		return each(workers, func() error { return f.ConsumeInvocationsFn(ctx, handler) })
	}
	<-ctx.Done()
	return nil
}

// PublishDLQInvoke calls PublishDLQInvokeFn; without it, it succeeds.
func (f *FakeMessaging) PublishDLQInvoke(ctx context.Context, tenant, topic, id string, body any) error {
	if f.PublishDLQInvokeFn != nil {
		return f.PublishDLQInvokeFn(ctx, tenant, topic, id, body)
	}
	return nil
}

// PutSchedule calls PutScheduleFn; without it, it succeeds.
func (f *FakeMessaging) PutSchedule(ctx context.Context, s messaging.Schedule) error {
	if f.PutScheduleFn != nil {
		return f.PutScheduleFn(ctx, s)
	}
	return nil
}

// DeleteSchedule calls DeleteScheduleFn; without it, it succeeds.
func (f *FakeMessaging) DeleteSchedule(ctx context.Context, name string) error {
	if f.DeleteScheduleFn != nil {
		return f.DeleteScheduleFn(ctx, name)
	}
	return nil
}

// ListSchedules calls ListSchedulesFn; without it, there are none.
func (f *FakeMessaging) ListSchedules(ctx context.Context) ([]messaging.Schedule, error) {
	if f.ListSchedulesFn != nil {
		return f.ListSchedulesFn(ctx)
	}
	return nil, nil
}

// ConsumeSchedules calls ConsumeSchedulesFn once for each of the workers, at
// the same time; without it, it waits until ctx ends, as a consumer of an
// empty queue does.
func (f *FakeMessaging) ConsumeSchedules(ctx context.Context, workers int, handler messaging.Handler) error {
	if f.ConsumeSchedulesFn != nil {
		return each(workers, func() error { return f.ConsumeSchedulesFn(ctx, handler) })
	}
	<-ctx.Done()
	return nil
}

// each runs consume once for each of the workers of a consumer, at the same
// time, and returns the first error when all have returned.
func each(workers int, consume func() error) error {
	errs := make(chan error, max(workers, 1))
	for range max(workers, 1) {
		go func() { errs <- consume() }()
	}
	var first error
	for range max(workers, 1) {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}
