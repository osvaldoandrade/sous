// Package domain holds what Sous is about, independent of how it is reached
// or where it is kept: functions and their drafts, versions and aliases, the
// manifest that describes a function and its validation, invocations and
// the activations that record them, schedules, Cadence bindings and codeQ
// subscriptions, egress and retry policies, and signing keys.
//
// It depends on the standard library alone. The JSON form of its records is
// the form they are stored in, so a field keeps its JSON name for good.
package domain
