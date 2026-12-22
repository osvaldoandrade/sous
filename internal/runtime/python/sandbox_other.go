//go:build !linux

package python

// openPlace makes the place of one interpreter. Only Linux has the namespaces
// that close an interpreter off, so elsewhere every interpreter runs as the
// user of the server, whatever isolate says.
func openPlace(bool) (place, error) { return newSharedPlace() }

// RunIfSandbox does nothing on this system: no runner starts a sandbox here.
func RunIfSandbox() {}
