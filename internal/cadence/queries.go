package cadence

// Query is a question a client asks a workflow run: the query type, which
// names a handler the workflow set, and the arguments of the client.
type Query struct {
	Type string
	// Args is the payload the client sent with the query; empty when it
	// sent none.
	Args []byte
}

// QueryResult is the answer to a query: what the workflow's handler returned,
// as JSON, or why the query could not be answered. A result with an Error
// failed; Cadence hands the client that message instead of an answer.
type QueryResult struct {
	Answer []byte
	Error  string
}

// Failed reports whether the query could not be answered.
func (r QueryResult) Failed() bool { return r.Error != "" }
