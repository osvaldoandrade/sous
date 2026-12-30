package codeq

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The stacks of the repository, which the stack tests and the quick start
// run on, build the codeQ whose Go clients Sous is built with: the reference
// in hack/stack/versions.env is the version that go.mod names, a tag as it
// is and a commit whole.
func TestTheStacksBuildTheCodeQOfTheClients(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	module, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	required := regexp.MustCompile(`(?m)^\s*github\.com/osvaldoandrade/codeq (\S+)`).FindSubmatch(module)
	if required == nil {
		t.Fatal("go.mod does not require github.com/osvaldoandrade/codeq")
	}
	version := string(required[1])
	pins, err := os.ReadFile(filepath.Join(root, "hack", "stack", "versions.env"))
	if err != nil {
		t.Fatal(err)
	}
	pinned := regexp.MustCompile(`(?m)^CODEQ_REF=(\S+)`).FindSubmatch(pins)
	if pinned == nil {
		t.Fatal("hack/stack/versions.env has no CODEQ_REF")
	}
	ref := string(pinned[1])
	// The version of a commit without a tag ends with the time of the commit
	// and the first twelve digits of its name.
	if commit := regexp.MustCompile(`[.-]\d{14}-([0-9a-f]{12})$`).FindStringSubmatch(version); commit != nil {
		if !regexp.MustCompile(`^[0-9a-f]{40}$`).MatchString(ref) || !strings.HasPrefix(ref, commit[1]) {
			t.Fatalf("go.mod has codeQ at the commit %s, and hack/stack/versions.env builds %s", commit[1], ref)
		}
		return
	}
	if ref != version {
		t.Fatalf("go.mod has codeQ %s, and hack/stack/versions.env builds %s", version, ref)
	}
}
