package runtime

import "time"

// FetchTimeout is how long one cs.http.fetch may take: the http.timeoutMs of
// the manifest, or less when the call asks for less with its own timeoutMs.
// A call cannot ask for more. The deadline of the function bounds it as well,
// through the context the request is made with, so a fetch never outlives
// the function that made it.
func FetchTimeout(manifestMS, requestedMS int) time.Duration {
	ms := manifestMS
	if requestedMS > 0 && requestedMS < ms {
		ms = requestedMS
	}
	return time.Duration(ms) * time.Millisecond
}
