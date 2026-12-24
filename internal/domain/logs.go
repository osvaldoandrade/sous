package domain

import "time"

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

// LiveLogRun is a run of an activation that writes its log live and is on
// record only once it ended, as a call whose caller waits is.
type LiveLogRun struct {
	// Activation is the activation as it runs.
	Activation Activation
	// Run names the run, as LiveLogPart.Run does.
	Run string
	// Until is when the run is over for certain: its function ended, and its
	// final state was stored if it ever will be.
	Until time.Time
	// TTL is how long the lines of the run live.
	TTL time.Duration
}

// LiveLogPart is a part of the log of an activation that runs: lines its
// function logged, written while it runs (LogsLive).
type LiveLogPart struct {
	Tenant       string
	ActivationID string
	// Run names the run of the activation that logged the lines. A later
	// run of the same activation, such as a second delivery of queued work
	// after the first was lost, writes a log of its own, from its first
	// line: readers read the log of the run that wrote last.
	Run string
	// First is the offset in the log of the run of the first of Lines.
	First int64
	Lines []string
	// TTL is how long the lines live: as long as the activation.
	TTL time.Duration
}
