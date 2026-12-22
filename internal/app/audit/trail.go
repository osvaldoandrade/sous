package audit

import "context"

// Change is a change that a use case committed, as the audit log records
// it.
type Change struct {
	// Tenant is the tenant whose resource changed.
	Tenant string
	// Action is the dotted name of the change, such as "schedule.create".
	Action string
	// Resource names what changed, such as schedule://tenant/namespace/name.
	Resource string
	// Detail is structured context of the change. It never holds secret
	// material.
	Detail map[string]any
}

// Trail is where the use cases record the changes they commit. A change is
// recorded after it is committed, and recording it never fails or undoes
// it. The adapter names who made the change and in which request, from ctx.
type Trail interface {
	Committed(ctx context.Context, change Change)
}

// Discard is the Trail that records nothing.
var Discard Trail = discard{}

type discard struct{}

func (discard) Committed(context.Context, Change) {}
