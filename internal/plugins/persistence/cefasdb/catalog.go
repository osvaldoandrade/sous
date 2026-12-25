package cefasdb

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// The record of a function lives in the function's own partition, which
// nothing lists. Each function also has a row in the index of its tenant,
// functionIndex, that holds a copy of the record: the create writes it after
// the record, a delete changes or removes it with the record in one batch.

// listedFunction returns the row of rec in the index of its tenant.
func listedFunction(rec domain.Function) (row, error) {
	doc, err := json.Marshal(rec)
	if err != nil {
		return row{}, cserrors.Wrap(cserrors.CSInternal, "failed to encode function", err)
	}
	return row{key: functionIndex(rec.Tenant).row(rec.Namespace, rec.Name), doc: doc}, nil
}

// putFunction stores the record of a function and its copy in the index, in
// one batch.
func (s *Store) putFunction(ctx context.Context, rec domain.Function) error {
	listed, err := listedFunction(rec)
	if err != nil {
		return err
	}
	record := row{key: functionPartition(rec.Tenant, rec.Namespace, rec.Name).row(functionRow), doc: listed.doc}
	return writeFailure("function record", s.db.putAll(ctx, []row{record, listed}))
}

// listFunction adds a function that was just created to the index.
func (s *Store) listFunction(ctx context.Context, rec domain.Function) error {
	listed, err := listedFunction(rec)
	if err != nil {
		return err
	}
	_, err = s.db.put(ctx, listed, condition{})
	return writeFailure("function list entry", err)
}

// relistFunction completes a create that stopped between the record and the
// index: it adds the stored function to the index unless the index has it,
// so that repeating the create completes it. A deleted function stays out.
func (s *Store) relistFunction(ctx context.Context, tenant, namespace, function string) error {
	stored, err := s.GetFunction(ctx, tenant, namespace, function)
	if errors.Is(err, persistence.ErrNotFound) || err == nil && stored.DeletedAtMS != nil {
		return nil
	}
	if err != nil {
		return err
	}
	listed, err := listedFunction(stored)
	if err != nil {
		return err
	}
	// A delete writes the index too; what it wrote stays.
	_, err = s.db.put(ctx, listed, s.db.absent())
	return writeFailure("function list entry", err)
}

// ListFunctions reads a page of the functions of a namespace that are not
// deleted, in the order of their names.
func (s *Store) ListFunctions(ctx context.Context, tenant, namespace, after string, limit int) ([]domain.Function, string, error) {
	live := func(f domain.Function) bool { return f.DeletedAtMS == nil }
	// Deleted functions are few and brief: a page looks at twice its size
	// before it stops short.
	return scanJSON(ctx, s, "functions", span(functionIndex(tenant), namespace), after, limit, 2*limit+1, live)
}

// ListNamespaces reads a page of the namespaces of a tenant that hold a
// function that is not deleted, in the order of their names. It walks the
// index of the functions and skips the rest of a namespace once it found
// one, so a query brings at least one namespace that holds live functions.
func (s *Store) ListNamespaces(ctx context.Context, tenant, after string, limit int) ([]string, string, error) {
	p := functionIndex(tenant)
	from, high := p.under()
	if after != "" {
		_, from = p.under(after)
	}
	var out []string
	for limit > 0 {
		rows, err := s.db.list(ctx, p, from, high, limit+1)
		if err != nil {
			return nil, "", readFailure("namespaces", err)
		}
		last := ""
		for _, r := range rows {
			var fn domain.Function
			if json.Unmarshal(r.doc, &fn) != nil || fn.DeletedAtMS != nil {
				last = ""
				continue
			}
			last = fn.Namespace
			if len(out) > 0 && out[len(out)-1] == fn.Namespace {
				continue
			}
			if len(out) == limit {
				return out, out[limit-1], nil
			}
			out = append(out, fn.Namespace)
		}
		if len(rows) < limit+1 {
			break
		}
		from = rows[len(rows)-1].key.sort + "\x00"
		if last != "" {
			_, from = p.under(last)
		}
	}
	return out, "", nil
}

// ListVersions reads a page of the versions of a function, in the order of
// their numbers. Versions only staged are left out; they are few, and a
// page looks at twice its size before it stops short.
func (s *Store) ListVersions(ctx context.Context, tenant, namespace, function, after string, limit int) ([]domain.Version, string, error) {
	r := span(functionPartition(tenant, namespace, function), versionRow)
	return scanJSON[domain.Version](ctx, s, "versions", r, after, limit, 2*limit+1, nil)
}
