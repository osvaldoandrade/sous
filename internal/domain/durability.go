package domain

// The durabilities of a function: when the record of an invocation whose
// caller waits is written. An empty durability is DurabilitySync.
//
// With DurabilitySync the activation is on record before the caller is
// answered, so a read right after the answer finds it. With DurabilityAsync
// it is written after the answer, with the records of other invocations, so
// a read right after the answer may not find it for a while. Invocations
// that may be made again under the same activation (with an Idempotency-Key,
// Cadence activities, queued work) are recorded before the answer whatever
// their function says: a repeat must find the outcome of the first.
const (
	DurabilitySync  = "sync"
	DurabilityAsync = "async"
)

// IsDurability reports whether s names a durability. Empty names the
// default, DurabilitySync.
func IsDurability(s string) bool {
	return s == "" || s == DurabilitySync || s == DurabilityAsync
}
