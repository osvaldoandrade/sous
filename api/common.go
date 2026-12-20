package api

// Status is the answer of the routes that report a state and nothing else:
// the health routes, and the deletes.
type Status struct {
	Status string `json:"status"`
}

// The values of Status.
const (
	// StatusOK is the answer of GET /healthz.
	StatusOK = "ok"
	// StatusReady is the answer of GET /readyz.
	StatusReady = "ready"
	// StatusDeleted is the answer of a delete.
	StatusDeleted = "deleted"
)

// List is the envelope of a page of a listing: its items, and the cursor
// that asks for the page after it.
type List[T any] struct {
	Items []T `json:"items"`
	// NextCursor is the cursor of the next page, or empty after the last.
	NextCursor string `json:"next_cursor"`
}

// FunctionRef names a version of a function: the version when Version is
// greater than 0, or else the version the alias points to.
type FunctionRef struct {
	Function string `json:"function"`
	Alias    string `json:"alias,omitempty"`
	Version  int64  `json:"version,omitempty"`
}
