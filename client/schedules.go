package client

import (
	"context"
	"iter"
	"net/http"

	"github.com/osvaldoandrade/sous/api"
)

// SchedulesService manages the schedules of the client's namespace, which run
// a function at an interval or on a cron rule.
type SchedulesService struct{ c *Client }

// Create creates a schedule. A name that is taken is an *APIError
// CS_ALREADY_EXISTS (IsConflict), and changes nothing: Update changes a
// schedule.
func (s *SchedulesService) Create(ctx context.Context, req api.CreateScheduleRequest, opts ...CallOption) (api.Schedule, error) {
	var out api.Schedule
	path, err := s.c.namespacePath("/schedules")
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPost, path: path}, req, &out, opts)
	return out, err
}

// ListPage reads a page of the schedules of the namespace, by name.
func (s *SchedulesService) ListPage(ctx context.Context, opts ListOptions) (api.List[api.Schedule], error) {
	path, err := s.c.namespacePath("/schedules")
	if err != nil {
		return api.List[api.Schedule]{Items: []api.Schedule{}}, err
	}
	return listPage[api.Schedule](ctx, s.c, path, nil, opts)
}

// List yields every schedule of the namespace, from the page opts selects on.
func (s *SchedulesService) List(ctx context.Context, opts ListOptions) iter.Seq2[api.Schedule, error] {
	return all(ctx, opts, s.ListPage)
}

// Get reads a schedule.
func (s *SchedulesService) Get(ctx context.Context, name string, opts ...CallOption) (api.Schedule, error) {
	var out api.Schedule
	path, err := s.c.namespacePath("/schedules/%s", name)
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, nil, &out, opts)
	return out, err
}

// Update replaces the rule, the overlap policy, the function and the payload
// of a schedule, where a field left out takes its default as on Create; its
// name, time of creation and whether it is enabled stay. A schedule that does
// not exist is an *APIError CS_NOT_FOUND (IsNotFound): Update creates none.
func (s *SchedulesService) Update(ctx context.Context, name string, req api.UpdateScheduleRequest, opts ...CallOption) (api.Schedule, error) {
	var out api.Schedule
	path, err := s.c.namespacePath("/schedules/%s", name)
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPut, path: path}, req, &out, opts)
	return out, err
}

// Delete deletes a schedule and its rule on codeQ.
func (s *SchedulesService) Delete(ctx context.Context, name string, opts ...CallOption) error {
	path, err := s.c.namespacePath("/schedules/%s", name)
	if err != nil {
		return err
	}
	return s.c.t.doJSON(ctx, &call{method: http.MethodDelete, path: path}, nil, nil, opts)
}

// WorkersService manages the Cadence worker bindings of the client's
// namespace, which let Cadence tasks run functions.
type WorkersService struct{ c *Client }

// Create creates a worker binding. A name that is taken is an *APIError
// CS_ALREADY_EXISTS (IsConflict), and changes nothing: Update changes a
// binding.
func (s *WorkersService) Create(ctx context.Context, req api.CreateWorkerBindingRequest, opts ...CallOption) (api.WorkerBinding, error) {
	var out api.WorkerBinding
	path, err := s.c.namespacePath("/cadence/workers")
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPost, path: path}, req, &out, opts)
	return out, err
}

// ListPage reads a page of the worker bindings of the namespace, by name.
func (s *WorkersService) ListPage(ctx context.Context, opts ListOptions) (api.List[api.WorkerBinding], error) {
	path, err := s.c.namespacePath("/cadence/workers")
	if err != nil {
		return api.List[api.WorkerBinding]{Items: []api.WorkerBinding{}}, err
	}
	return listPage[api.WorkerBinding](ctx, s.c, path, nil, opts)
}

// List yields every worker binding of the namespace, from the page opts
// selects on.
func (s *WorkersService) List(ctx context.Context, opts ListOptions) iter.Seq2[api.WorkerBinding, error] {
	return all(ctx, opts, s.ListPage)
}

// Get reads a worker binding.
func (s *WorkersService) Get(ctx context.Context, name string, opts ...CallOption) (api.WorkerBinding, error) {
	var out api.WorkerBinding
	path, err := s.c.namespacePath("/cadence/workers/%s", name)
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, nil, &out, opts)
	return out, err
}

// Update replaces the settings of a worker binding with those of req, under
// the name given here; the name of req is ignored. Enabled false pauses the
// binding.
func (s *WorkersService) Update(ctx context.Context, name string, req api.CreateWorkerBindingRequest, opts ...CallOption) (api.WorkerBinding, error) {
	var out api.WorkerBinding
	path, err := s.c.namespacePath("/cadence/workers/%s", name)
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPut, path: path}, req, &out, opts)
	return out, err
}

// Delete deletes a worker binding.
func (s *WorkersService) Delete(ctx context.Context, name string, opts ...CallOption) error {
	path, err := s.c.namespacePath("/cadence/workers/%s", name)
	if err != nil {
		return err
	}
	return s.c.t.doJSON(ctx, &call{method: http.MethodDelete, path: path}, nil, nil, opts)
}

// SubscriptionsService manages the codeQ subscriptions of the client's
// namespace, which run a function for each message on a topic.
type SubscriptionsService struct{ c *Client }

// Create creates a subscription. A topic that another enabled subscription
// of the tenant consumes, or a name that is taken, is an *APIError
// CS_ALREADY_EXISTS (IsConflict).
func (s *SubscriptionsService) Create(ctx context.Context, req api.CreateSubscriptionRequest, opts ...CallOption) (api.Subscription, error) {
	var out api.Subscription
	path, err := s.c.namespacePath("/subscriptions")
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPost, path: path}, req, &out, opts)
	return out, err
}

// ListPage reads a page of the subscriptions of the namespace, by name.
func (s *SubscriptionsService) ListPage(ctx context.Context, opts ListOptions) (api.List[api.Subscription], error) {
	path, err := s.c.namespacePath("/subscriptions")
	if err != nil {
		return api.List[api.Subscription]{Items: []api.Subscription{}}, err
	}
	return listPage[api.Subscription](ctx, s.c, path, nil, opts)
}

// List yields every subscription of the namespace, from the page opts selects
// on.
func (s *SubscriptionsService) List(ctx context.Context, opts ListOptions) iter.Seq2[api.Subscription, error] {
	return all(ctx, opts, s.ListPage)
}

// Get reads a subscription.
func (s *SubscriptionsService) Get(ctx context.Context, name string, opts ...CallOption) (api.Subscription, error) {
	var out api.Subscription
	path, err := s.c.namespacePath("/subscriptions/%s", name)
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, nil, &out, opts)
	return out, err
}

// Update replaces the topic, filter, mode, function and max_concurrency of a
// subscription; its name, time of creation and whether it is enabled stay.
func (s *SubscriptionsService) Update(ctx context.Context, name string, req api.UpdateSubscriptionRequest, opts ...CallOption) (api.Subscription, error) {
	var out api.Subscription
	path, err := s.c.namespacePath("/subscriptions/%s", name)
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPut, path: path}, req, &out, opts)
	return out, err
}

// Delete deletes a subscription and frees its topic.
func (s *SubscriptionsService) Delete(ctx context.Context, name string, opts ...CallOption) error {
	path, err := s.c.namespacePath("/subscriptions/%s", name)
	if err != nil {
		return err
	}
	return s.c.t.doJSON(ctx, &call{method: http.MethodDelete, path: path}, nil, nil, opts)
}

// Enable makes a subscription run its function for each message again,
// claiming its topic. A topic another subscription took meanwhile is an
// *APIError with status 409, and the subscription stays disabled.
func (s *SubscriptionsService) Enable(ctx context.Context, name string, opts ...CallOption) (api.Subscription, error) {
	return s.action(ctx, name, ":enable", opts)
}

// Disable stops a subscription: its function runs for no message, and the
// messages wait on the topic, which another subscription may take a minute
// later.
func (s *SubscriptionsService) Disable(ctx context.Context, name string, opts ...CallOption) (api.Subscription, error) {
	return s.action(ctx, name, ":disable", opts)
}

func (s *SubscriptionsService) action(ctx context.Context, name, action string, opts []CallOption) (api.Subscription, error) {
	var out api.Subscription
	path, err := s.c.namespacePath("/subscriptions/%s"+action, name)
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPost, path: path}, nil, &out, opts)
	return out, err
}
