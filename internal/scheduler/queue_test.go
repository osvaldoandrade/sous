package scheduler

import (
	"regexp"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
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

func TestForQueue(t *testing.T) {
	interval := ForQueue(domain.Schedule{Tenant: "acme-dev", Namespace: "default", Name: "often", EverySeconds: 90, Enabled: true})
	if interval.Rule != "@every 90s" || interval.Timezone != "" || interval.Paused || interval.Tenant != "acme-dev" ||
		interval.Name != QueueName("acme-dev", "default", "often") || interval.Body != (Tick{Tenant: "acme-dev", Namespace: "default", Name: "often"}) {
		t.Fatalf("interval schedule on the queue = %+v", interval)
	}
	for name, rec := range map[string]domain.Schedule{
		"kind cron":           {Kind: "cron", Cron: "*/5 * * * *", TZ: "America/Sao_Paulo", Enabled: true},
		"a rule without kind": {Cron: "*/5 * * * *", TZ: "America/Sao_Paulo", Enabled: true},
	} {
		if cron := ForQueue(rec); cron.Rule != "*/5 * * * *" || cron.Timezone != "America/Sao_Paulo" || cron.Paused {
			t.Errorf("%s on the queue = %+v", name, cron)
		}
	}
	if disabled := ForQueue(domain.Schedule{EverySeconds: 60}); !disabled.Paused {
		t.Fatal("a disabled schedule is not paused on the queue")
	}
}

func TestSameRule(t *testing.T) {
	want := messaging.Schedule{Name: "x", Rule: "@every 60s", Timezone: "UTC"}
	for name, have := range map[string]messaging.Schedule{
		"another rule":     {Rule: "@every 61s", Timezone: "UTC"},
		"another timezone": {Rule: "@every 60s"},
		"paused":           {Rule: "@every 60s", Timezone: "UTC", Paused: true},
	} {
		if SameRule(Listed(have), Listed(want)) {
			t.Errorf("%s counts as the same", name)
		}
	}
	// What a list of the queue's schedules does not carry does not count.
	if !SameRule(Listed(messaging.Schedule{Rule: "@every 60s", Timezone: "UTC"}), Listed(messaging.Schedule{Name: "x", Rule: "@every 60s", Timezone: "UTC", Tenant: "t", Body: 1})) {
		t.Fatal("the same rule counts as different")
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

// The rule of a record is what the queue lists for the schedule it puts.
func TestRuleOfIsWhatTheQueueLists(t *testing.T) {
	for _, rec := range []domain.Schedule{
		{Tenant: "acme-dev", Namespace: "default", Name: "often", EverySeconds: 90, Enabled: true},
		{Tenant: "acme-dev", Namespace: "default", Name: "nightly", Kind: "cron", Cron: "0 3 * * *", TZ: "America/Sao_Paulo"},
	} {
		if got, want := RuleOf(rec), Listed(ForQueue(rec)); got != want {
			t.Errorf("RuleOf(%s) = %+v, the queue lists %+v", rec.Name, got, want)
		}
	}
}
