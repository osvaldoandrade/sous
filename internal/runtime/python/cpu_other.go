//go:build !linux

package python

// systemCPUMeter is nil: only on Linux does the runner measure the processor
// time of interpreters. Elsewhere it goes by what a kept interpreter says it
// used, which a function can change, and which leaves out what its threads
// used after the last answer.
func systemCPUMeter() *cpuMeter { return nil }
