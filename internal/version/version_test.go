package version

import (
	"runtime"
	"runtime/debug"
	"testing"
)

func buildInfo(main string, settings ...string) func() (*debug.BuildInfo, bool) {
	return func() (*debug.BuildInfo, bool) {
		b := &debug.BuildInfo{Main: debug.Module{Version: main}}
		for i := 0; i+1 < len(settings); i += 2 {
			b.Settings = append(b.Settings, debug.BuildSetting{Key: settings[i], Value: settings[i+1]})
		}
		return b, true
	}
}

func TestAReleaseReportsWhatItWasLinkedWith(t *testing.T) {
	got := get("v1.2.3", "abc", "2026-12-18T10:00:00Z",
		buildInfo("(devel)", "vcs.revision", "other", "vcs.time", "2020-01-01T00:00:00Z", "vcs.modified", "true"))
	want := Info{Version: "v1.2.3", Commit: "abc", Date: "2026-12-18T10:00:00Z", Go: runtime.Version()}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestABuildFromACheckoutReportsTheRevision(t *testing.T) {
	got := get("", "", "", buildInfo("(devel)",
		"vcs.revision", "0123456789abcdef0123", "vcs.time", "2026-12-18T10:00:00Z", "vcs.modified", "true"))
	if got.Version != "devel" || got.Commit != "0123456789abcdef0123" || got.Date != "2026-12-18T10:00:00Z" || !got.Modified {
		t.Fatalf("got %+v", got)
	}
	want := "devel (commit 0123456789ab+changes, 2026-12-18T10:00:00Z, " + runtime.Version() + ")"
	if got.String() != want {
		t.Fatalf("String() = %q, want %q", got.String(), want)
	}
}

func TestGoInstallReportsTheModuleVersion(t *testing.T) {
	got := get("", "", "", buildInfo("v1.4.0"))
	if got.Version != "v1.4.0" || got.Commit != "" {
		t.Fatalf("got %+v", got)
	}
	if got.String() != "v1.4.0 ("+runtime.Version()+")" {
		t.Fatalf("String() = %q", got.String())
	}
}

func TestNoBuildInformation(t *testing.T) {
	got := get("", "", "", func() (*debug.BuildInfo, bool) { return nil, false })
	if got.Version != "devel" || got.Go != runtime.Version() {
		t.Fatalf("got %+v", got)
	}
}
