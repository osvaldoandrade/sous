package client

import (
	"context"
	"iter"
	"net/url"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// ActivationsService reads the activations of the client's tenant: the runs
// of its functions.
type ActivationsService struct{ c *Client }

// ActivationListOptions select the activations a list holds.
type ActivationListOptions struct {
	ListOptions
	// Namespace keeps the activations of functions of this namespace. It is
	// a filter: an empty one keeps those of every namespace.
	Namespace string
	// Function keeps the activations of functions of this name. With
	// Namespace, the list of that one function is read, which is the
	// fastest.
	Function string
	// Status keeps the activations with this status, such as success, error
	// or timeout.
	Status string
	// Since keeps the activations that started at or after it, when it is not
	// zero.
	Since time.Time
	// Until keeps the activations that started before it, when it is not
	// zero.
	Until time.Time
}

func (o ActivationListOptions) values() url.Values {
	q := url.Values{}
	setIf(q, "namespace", o.Namespace)
	setIf(q, "function", o.Function)
	setIf(q, "status", o.Status)
	setTime(q, "since", o.Since)
	setTime(q, "until", o.Until)
	return o.ListOptions.values(q)
}

// ListPage reads a page of the finished activations of the tenant that opts
// select, newest first. An item has no result and no error stack: Get reads
// the whole record. A page can hold fewer items than its limit, or none, and
// still have a NextCursor.
func (s *ActivationsService) ListPage(ctx context.Context, opts ActivationListOptions) (api.List[api.Activation], error) {
	path, err := s.c.tenantPath("/activations")
	if err != nil {
		return api.List[api.Activation]{Items: []api.Activation{}}, err
	}
	return listPage[api.Activation](ctx, s.c, path, opts.values(), ListOptions{})
}

// List yields every finished activation of the tenant that opts select,
// newest first, from the page opts select on.
func (s *ActivationsService) List(ctx context.Context, opts ActivationListOptions) iter.Seq2[api.Activation, error] {
	return all(ctx, opts.ListOptions, func(ctx context.Context, o ListOptions) (api.List[api.Activation], error) {
		opts.ListOptions = o
		return s.ListPage(ctx, opts)
	})
}

// Get reads an activation as it is now, or, with the option Wait, as it is
// when it ended or when the wait is over: its status says which. One that
// ended and whose record expired is an *APIError CS_ACTIVATION_TTL_EXPIRED
// with status 410. Invocations.Wait reads it until it ends.
func (s *ActivationsService) Get(ctx context.Context, activationID string, opts ...CallOption) (api.Activation, error) {
	var hold time.Duration
	if wait := applyOptions(opts).wait; wait > 0 {
		hold = s.c.hold(ctx, wait)
	}
	return s.wait(ctx, activationID, hold, opts)
}

// wait reads an activation, held up to hold while it is queued or running
// when hold is not 0.
func (s *ActivationsService) wait(ctx context.Context, activationID string, hold time.Duration, opts []CallOption) (api.Activation, error) {
	var out api.Activation
	path, err := s.c.tenantPath("/activations/%s", activationID)
	if err != nil {
		return out, err
	}
	var q url.Values
	if hold > 0 {
		q = waitQuery(hold)
	}
	err = s.c.t.get(ctx, path, q, &out, opts)
	return out, err
}

// Tree reads the activation and the activations its code triggered,
// breadth first, to the depth and the number of nodes the server allows.
func (s *ActivationsService) Tree(ctx context.Context, activationID string, opts ...CallOption) (api.ActivationTree, error) {
	var out api.ActivationTree
	path, err := s.c.tenantPath("/activations/%s/tree", activationID)
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, nil, &out, opts)
	return out, err
}

// setIf sets a query parameter that is not empty.
func setIf(q url.Values, key, value string) {
	if value != "" {
		q.Set(key, value)
	}
}

// setTime sets a query parameter of a time in Unix milliseconds, when the
// time is not zero.
func setTime(q url.Values, key string, t time.Time) {
	if !t.IsZero() {
		q.Set(key, itoa64(max(t.UnixMilli(), 0)))
	}
}
