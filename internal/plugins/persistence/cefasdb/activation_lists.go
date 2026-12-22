package cefasdb

import (
	"context"
	"encoding/json"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A finished activation is listed in two partitions: activationIndex, of its
// tenant, and functionActivations, of its function. The rows hold a summary
// of the record and are named by the time left until a distant date, so that
// the lists, which CefasDB reads in ascending order only, come newest first.
// They are written in the batch that records the activation or its log, and
// expire with the record.

// maxListedErrorBytes is how much of the message of an error a summary
// keeps.
const maxListedErrorBytes = 1024

// listedActivation returns the rows that list the finished activation rec.
func (s *Store) listedActivation(rec domain.Activation, ttl time.Duration) ([]row, error) {
	doc, err := json.Marshal(summaryOf(rec))
	if err != nil {
		return nil, cserrors.Wrap(cserrors.CSInternal, "failed to encode activation", err)
	}
	name, expires := newestFirst(rec.StartMS, rec.ActivationID), s.db.expiry(ttl)
	return []row{
		{key: activationIndex(rec.Tenant).row(name...), doc: doc, expires: expires},
		{key: functionActivations(rec.Tenant, rec.Namespace, rec.Function).row(name...), doc: doc, expires: expires},
	}, nil
}

// summaryOf is rec as a list keeps it: without its result and the stack of
// its error, and with the message of the error cut.
func summaryOf(rec domain.Activation) domain.Activation {
	rec.Result = nil
	if rec.Error != nil {
		e := *rec.Error
		e.Stack = ""
		e.Message = truncateUTF8(e.Message, maxListedErrorBytes)
		rec.Error = &e
	}
	return rec
}

// ListActivations reads a page of the finished activations of a tenant that
// filter selects, newest first. With a namespace and a function it reads the
// list of the function, and otherwise the tenant's.
func (s *Store) ListActivations(ctx context.Context, tenant string, filter domain.ActivationFilter, after string, limit int) ([]domain.Activation, string, error) {
	p := activationIndex(tenant)
	if filter.Namespace != "" && filter.Function != "" {
		p = functionActivations(tenant, filter.Namespace, filter.Function)
	}
	r := timeSpan(p, filter.SinceMS, filter.UntilMS)
	return scanJSON(ctx, s, "activations", r, after, limit, filter.Scan, filter.Selects)
}
