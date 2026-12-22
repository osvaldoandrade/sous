package client

import (
	"context"
	"iter"
	"net/url"
	"strconv"

	"github.com/osvaldoandrade/sous/api"
)

// ListOptions select a page of a list. Each list has two methods: ListPage
// reads the page they select, and List every item from it on, page after
// page.
type ListOptions struct {
	// Limit is the most items of a page, from 1 to 500; the server's default,
	// 100, when 0.
	Limit int
	// Cursor is where the page starts: the NextCursor of the page before. The
	// first page when empty.
	Cursor string
}

// values sets the query parameters of o in q, which it returns.
func (o ListOptions) values(q url.Values) url.Values {
	if q == nil {
		q = url.Values{}
	}
	if o.Limit > 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	if o.Cursor != "" {
		q.Set("cursor", o.Cursor)
	}
	return q
}

// listPage reads the page of the list at path that o selects, with the other
// query parameters of q.
func listPage[T any](ctx context.Context, c *Client, path string, q url.Values, o ListOptions) (api.List[T], error) {
	var page api.List[T]
	err := c.t.get(ctx, path, o.values(q), &page, nil)
	if page.Items == nil {
		page.Items = []T{}
	}
	return page, err
}

// all yields every item of a list from the page o selects on, following the
// cursors until one is empty. An error is yielded last.
func all[T any](ctx context.Context, o ListOptions, page func(context.Context, ListOptions) (api.List[T], error)) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for {
			p, err := page(ctx, o)
			if err != nil {
				var zero T
				yield(zero, err)
				return
			}
			for _, item := range p.Items {
				if !yield(item, nil) {
					return
				}
			}
			// A cursor that does not move would read the same page forever.
			if p.NextCursor == "" || p.NextCursor == o.Cursor {
				return
			}
			o.Cursor = p.NextCursor
		}
	}
}
