package domain

// The ways the log of a function is written: when the lines it logs are
// stored. An empty way is LogsEnd.
//
// With LogsEnd the log is stored whole with the final state of the
// activation, so a reader finds nothing of it while the function runs. With
// LogsLive the lines are also stored while the function runs, a few at a
// time, so that a reader that follows the log sees them as they come; the
// log is stored whole at the end all the same. A live log is kept whenever
// its activation is recorded, whatever its sampling says of the log: lines
// already read cannot be taken back.
const (
	LogsEnd  = "end"
	LogsLive = "live"
)

// IsLogsMode reports whether s names a way of writing the log. Empty names
// the default, LogsEnd.
func IsLogsMode(s string) bool {
	return s == "" || s == LogsEnd || s == LogsLive
}

// LiveLogs reports whether the version writes the log of its activations
// while they run.
func (c VersionConfig) LiveLogs() bool { return c.Logs == LogsLive }
