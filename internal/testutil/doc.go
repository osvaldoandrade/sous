// Package testutil holds the fakes and the helpers that the tests of many
// packages share: FakePersistence and FakeMessaging, which answer with the
// functions a test sets and with plain defaults otherwise, and
// CountingPersistence, which counts the calls a request path makes to the
// storage. Tests that depend on what the storage does run on cefastest.
package testutil
