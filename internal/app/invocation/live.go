package invocation

import "github.com/osvaldoandrade/sous/internal/domain"

// LiveLogged reports whether the log of an invocation of a version whose
// configuration is cfg is written while its function runs (domain.LogsLive):
// when the version says so and the activation is recorded at all. An
// activation its sampling does not record has no log to read.
func LiveLogged(cfg domain.VersionConfig, recorded bool) bool {
	return recorded && cfg.LiveLogs()
}

// KeepLive returns what is kept of an activation whose log was written while
// its function ran (LiveLogged): what the sampling said, and the log
// whatever it said of it. Lines a reader may have read already are not taken
// back, and the log stored at the end holds them, so that a log read live
// and read afterwards is the same.
func KeepLive(keep Keep) Keep {
	keep.Logs = true
	return keep
}
