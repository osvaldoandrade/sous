package domain

// ActivationFilter selects the activations of a tenant that a list returns.
// A field left at its zero value selects every activation.
type ActivationFilter struct {
	Namespace string
	Function  string
	// Status is the status the activations have, such as success.
	Status string
	// SinceMS keeps the activations that started at or after it, in Unix
	// milliseconds.
	SinceMS int64
	// UntilMS keeps the activations that started before it.
	UntilMS int64
	// Scan is how many stored activations a page looks at, at most, to
	// find the ones the filter selects. A page that reaches it holds the
	// activations found so far, and says where the next one goes on.
	Scan int
}

// Selects reports whether the filter keeps the activation a.
func (f ActivationFilter) Selects(a Activation) bool {
	switch {
	case f.Namespace != "" && a.Namespace != f.Namespace,
		f.Function != "" && a.Function != f.Function,
		f.Status != "" && a.Status != f.Status,
		f.SinceMS > 0 && a.StartMS < f.SinceMS,
		f.UntilMS > 0 && a.StartMS >= f.UntilMS:
		return false
	default:
		return true
	}
}

// AuditFilter selects the events of a tenant's audit history that a list
// returns. A field left at its zero value selects every event.
type AuditFilter struct {
	// SinceMS keeps the events at or after it, in Unix milliseconds.
	SinceMS int64
	// Actor keeps the events of the principal with this sub.
	Actor string
	// Action keeps the events of this action, such as function.publish.
	Action string
	// Scan is how many stored events a page looks at, at most, as in
	// ActivationFilter.
	Scan int
}

// Selects reports whether the filter keeps the event e.
func (f AuditFilter) Selects(e AuditEvent) bool {
	switch {
	case f.SinceMS > 0 && e.Timestamp.UnixMilli() < f.SinceMS,
		f.Actor != "" && e.Actor != f.Actor,
		f.Action != "" && e.Action != f.Action:
		return false
	default:
		return true
	}
}
