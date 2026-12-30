package scheduler

import (
	"regexp"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// codeQ's rule for the name of a schedule.
var queueNamePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

func TestQueueNamesFitTheQueueAndTellSchedulesApart(t *testing.T) {
	name := QueueName("acme-dev", "default", "Nightly_Report.v2 with spaces and more than sixty-four characters........")
	if !queueNamePattern.MatchString(name) || len(name) > 63 || !IsQueueName(name) {
		t.Fatalf("queue name %q (%d characters)", name, len(name))
	}
	if again := QueueName("acme-dev", "default", "Nightly_Report.v2 with spaces and more than sixty-four characters........"); again != name {
		t.Fatal("the name of a schedule changes between calls")
	}
	seen := map[string]string{}
	for _, id := range [][3]string{
		{"acme-dev", "default", "nightly"},
		{"globex-dev", "default", "nightly"},
		{"acme-dev", "billing", "nightly"},
		{"acme-dev", "default", "hourly"},
		// The parts must not run into each other.
		{"acme", "dev-default", "nightly"},
		{"acme-dev", "defaultn", "ightly"},
		{"acme-dev", "", "defaultnightly"},
	} {
		name := QueueName(id[0], id[1], id[2])
		if other, taken := seen[name]; taken {
			t.Fatalf("%v and %s share the name %s", id, other, name)
		}
		seen[name] = id[0] + "/" + id[1] + "/" + id[2]
	}
	for _, foreign := range []string{"nightly", "cs-", "cs-short", "xx-0123456789abcdef0123456789abcdef01234567", "cs-0123456789abcdef0123456789abcdef012345678"} {
		if IsQueueName(foreign) {
			t.Errorf("%q passes for a schedule of Sous", foreign)
		}
	}
}

func TestJitterIsAFixedPartOfItsBound(t *testing.T) {
	rec := domain.Schedule{Tenant: "acme-dev", Namespace: "default", Name: "nightly", JitterMs: 5000}
	first := Jitter(rec)
	if first < 0 || first >= 5*time.Second || first != Jitter(rec) {
		t.Fatalf("jitter = %v, then %v", first, Jitter(rec))
	}
	other := rec
	other.Name = "hourly"
	if Jitter(other) == first {
		t.Fatal("two schedules got the same jitter (possible, but not for these two)")
	}
	rec.JitterMs = 0
	if Jitter(rec) != 0 {
		t.Fatal("a schedule without jitter waits")
	}
}

// Two rules are the same when the queue produces ticks by them alike,
// whatever their names.
func TestSameRule(t *testing.T) {
	want := Rule{Name: "x", Rule: "@every 60s", Timezone: "UTC"}
	for name, have := range map[string]Rule{
		"another rule":     {Rule: "@every 61s", Timezone: "UTC"},
		"another timezone": {Rule: "@every 60s"},
		"paused":           {Rule: "@every 60s", Timezone: "UTC", Paused: true},
		// The queue holds the rule in a form it would not be put in now.
		"outdated on the queue": {Rule: "@every 60s", Timezone: "UTC", Outdated: true},
	} {
		if SameRule(have, want) {
			t.Errorf("%s counts as the same", name)
		}
	}
	if !SameRule(Rule{Name: "y", Rule: "@every 60s", Timezone: "UTC"}, want) {
		t.Fatal("the same rule under another name counts as different")
	}
	// The rule of a record is never outdated: it is what the queue is given.
	if RuleOf(domain.Schedule{Tenant: "acme", Namespace: "default", Name: "x", EverySeconds: 60, Enabled: true}).Outdated {
		t.Fatal("the rule of a record counts as outdated")
	}
}
