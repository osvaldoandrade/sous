// Package version tells which build of Sous is running.
//
// A release sets the three variables at link time:
//
//	go build -ldflags "-X github.com/osvaldoandrade/sous/internal/version.Version=v1.2.3 \
//	  -X github.com/osvaldoandrade/sous/internal/version.Commit=<sha> \
//	  -X github.com/osvaldoandrade/sous/internal/version.Date=<RFC 3339 time>"
//
// A build without them, such as `go build` in a checkout or `go install`,
// reports what the Go toolchain recorded in the binary instead.
package version

import (
	"runtime"
	"runtime/debug"
	"strings"
)

// Set at link time by a release build.
var (
	Version string
	Commit  string
	Date    string
)

// Info describes a build.
type Info struct {
	// Version is the release tag, such as v1.2.3, or "devel" for a build
	// that is not a release.
	Version string `json:"version"`
	// Commit is the revision the binary was built from, when known.
	Commit string `json:"commit,omitempty"`
	// Date is when that revision was committed or the release was built.
	Date string `json:"date,omitempty"`
	// Modified is true when the checkout had changes not committed.
	Modified bool   `json:"modified,omitempty"`
	Go       string `json:"go"`
}

// Get returns the build of the running binary.
func Get() Info {
	return get(Version, Commit, Date, debug.ReadBuildInfo)
}

func get(version, commit, date string, read func() (*debug.BuildInfo, bool)) Info {
	info := Info{Version: version, Commit: commit, Date: date, Go: runtime.Version()}
	if build, ok := read(); ok {
		if info.Version == "" && build.Main.Version != "" && build.Main.Version != "(devel)" {
			info.Version = build.Main.Version
		}
		for _, s := range build.Settings {
			switch s.Key {
			case "vcs.revision":
				if info.Commit == "" {
					info.Commit = s.Value
				}
			case "vcs.time":
				if info.Date == "" {
					info.Date = s.Value
				}
			case "vcs.modified":
				// A release names its commit; what the checkout looked
				// like then is not this binary's concern.
				if commit == "" {
					info.Modified = s.Value == "true"
				}
			}
		}
	}
	if info.Version == "" {
		info.Version = "devel"
	}
	return info
}

// String is the one-line form: "v1.2.3 (commit 0123456, 2026-12-18T10:00:00Z, go1.26.0)".
func (i Info) String() string {
	s := i.Version + " ("
	if i.Commit != "" {
		commit := i.Commit
		if len(commit) > 12 {
			commit = commit[:12]
		}
		s += "commit " + commit
		if i.Modified && !strings.Contains(i.Version, "+dirty") {
			s += "+changes"
		}
		s += ", "
	}
	if i.Date != "" {
		s += i.Date + ", "
	}
	return s + i.Go + ")"
}
