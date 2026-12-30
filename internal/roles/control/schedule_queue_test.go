package control

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	cronpkg "github.com/osvaldoandrade/sous/internal/scheduler"
)

// The schedules of Sous on the broker: what it is given to produce the
// ticks of a schedule, and how what it lists is compared with the records.

func TestBrokerSchedule(t *testing.T) {
	interval := brokerSchedule(domain.Schedule{Tenant: "acme-dev", Namespace: "default", Name: "often", EverySeconds: 90, Enabled: true})
	if interval.Rule != "@every 90s" || interval.Timezone != "" || interval.Paused || interval.Tenant != "acme-dev" ||
		interval.Name != cronpkg.QueueName("acme-dev", "default", "often") || interval.Body != (cronpkg.Tick{Tenant: "acme-dev", Namespace: "default", Name: "often"}) {
		t.Fatalf("interval schedule on the queue = %+v", interval)
	}
	for name, rec := range map[string]domain.Schedule{
		"kind cron":           {Kind: "cron", Cron: "*/5 * * * *", TZ: "America/Sao_Paulo", Enabled: true},
		"a rule without kind": {Cron: "*/5 * * * *", TZ: "America/Sao_Paulo", Enabled: true},
	} {
		if cron := brokerSchedule(rec); cron.Rule != "*/5 * * * *" || cron.Timezone != "America/Sao_Paulo" || cron.Paused {
			t.Errorf("%s on the queue = %+v", name, cron)
		}
	}
	if disabled := brokerSchedule(domain.Schedule{EverySeconds: 60}); !disabled.Paused {
		t.Fatal("a disabled schedule is not paused on the queue")
	}
}

func TestSameRuleOfListedSchedules(t *testing.T) {
	want := messaging.Schedule{Name: "x", Rule: "@every 60s", Timezone: "UTC"}
	for name, have := range map[string]messaging.Schedule{
		"another rule":     {Rule: "@every 61s", Timezone: "UTC"},
		"another timezone": {Rule: "@every 60s"},
		"paused":           {Rule: "@every 60s", Timezone: "UTC", Paused: true},
		// The broker says that it holds the schedule otherwise than it would
		// store it now, in something its list does not carry.
		"outdated on the broker": {Rule: "@every 60s", Timezone: "UTC", Outdated: true},
	} {
		if cronpkg.SameRule(listedRule(have), listedRule(want)) {
			t.Errorf("%s counts as the same", name)
		}
	}
	// What a list of the queue's schedules does not carry does not count.
	if !cronpkg.SameRule(listedRule(messaging.Schedule{Rule: "@every 60s", Timezone: "UTC"}), listedRule(messaging.Schedule{Name: "x", Rule: "@every 60s", Timezone: "UTC", Tenant: "t", Body: 1})) {
		t.Fatal("the same rule counts as different")
	}
}

// The rule of a record is what the queue lists for the schedule it puts.
func TestRuleOfIsWhatTheQueueLists(t *testing.T) {
	for _, rec := range []domain.Schedule{
		{Tenant: "acme-dev", Namespace: "default", Name: "often", EverySeconds: 90, Enabled: true},
		{Tenant: "acme-dev", Namespace: "default", Name: "nightly", Kind: "cron", Cron: "0 3 * * *", TZ: "America/Sao_Paulo"},
	} {
		if got, want := cronpkg.RuleOf(rec), listedRule(brokerSchedule(rec)); got != want {
			t.Errorf("RuleOf(%s) = %+v, the queue lists %+v", rec.Name, got, want)
		}
	}
}
