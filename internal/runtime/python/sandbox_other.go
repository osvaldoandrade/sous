//go:build !linux

package python

// openPlace makes the place of one interpreter, whose scratch directory may
// hold quota bytes besides the files the interpreter starts with. Only Linux
// has the namespaces that close an interpreter off, so elsewhere every
// interpreter runs as the user of the server, whatever isolate says.
func openPlace(_ bool, quota int64) (place, error) { return newSharedPlace(quota) }

// RunIfSandbox does nothing on this system: no runner starts a sandbox here.
func RunIfSandbox() {}
