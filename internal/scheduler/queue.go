package scheduler

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// queueNamePrefix marks the schedules of the queue that belong to Sous
// schedules.
const queueNamePrefix = "cs-"

// Tick is the message the queue produces at every slot of a schedule. It
// names the schedule and nothing else: what runs is read when the tick is
// handled, so a schedule changed in between runs as it is now.
type Tick struct {
	Tenant    string `json:"tenant"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// QueueName is the name of a schedule on the queue. Names there are shared
// by the whole installation and take fewer characters than Sous allows, so
// the name is a digest of the tenant, the namespace and the schedule's name.
func QueueName(tenant, namespace, name string) string {
	sum := sha256.Sum256([]byte(tenant + "\x00" + namespace + "\x00" + name))
	return queueNamePrefix + hex.EncodeToString(sum[:20])
}

// IsQueueName reports whether a schedule of the queue was put there for a
// Sous schedule.
func IsQueueName(name string) bool {
	return len(name) == len(queueNamePrefix)+40 && name[:len(queueNamePrefix)] == queueNamePrefix
}

// Rule is how the queue produces the ticks of one schedule: the part of a
// schedule of the queue that a list of them carries.
type Rule struct {
	// Name is the name of the schedule on the queue (QueueName).
	Name string
	// Rule is a five-field cron expression, or "@every <n>s" for an interval
	// schedule, evaluated in Timezone (UTC when empty).
	Rule     string
	Timezone string
	// Paused keeps the schedule from producing ticks.
	Paused bool
}

// RuleOf returns the rule by which the queue produces the ticks of rec.
func RuleOf(rec domain.Schedule) Rule {
	r := Rule{Name: QueueName(rec.Tenant, rec.Namespace, rec.Name), Paused: !rec.Enabled}
	if rec.Kind == "cron" || (rec.Kind == "" && rec.Cron != "") {
		r.Rule, r.Timezone = rec.Cron, rec.TZ
	} else {
		r.Rule = fmt.Sprintf("@every %ds", rec.EverySeconds)
	}
	return r
}

// Listed returns the rule of a schedule of the queue.
func Listed(s messaging.Schedule) Rule {
	return Rule{Name: s.Name, Rule: s.Rule, Timezone: s.Timezone, Paused: s.Paused}
}

// ForQueue returns the schedule of the queue that produces the ticks of rec.
func ForQueue(rec domain.Schedule) messaging.Schedule {
	r := RuleOf(rec)
	return messaging.Schedule{
		Name:     r.Name,
		Rule:     r.Rule,
		Timezone: r.Timezone,
		Paused:   r.Paused,
		Tenant:   rec.Tenant,
		Body:     Tick{Tenant: rec.Tenant, Namespace: rec.Namespace, Name: rec.Name},
	}
}

// SameRule reports whether the queue already produces ticks as wanted. The
// names are not compared.
func SameRule(have, want Rule) bool {
	return have.Rule == want.Rule && have.Timezone == want.Timezone && have.Paused == want.Paused
}

// Jitter is how long after its slot a tick of the schedule runs: a part of
// jitter_ms that is always the same for one schedule, so that schedules with
// the same rule do not all start at once.
func Jitter(rec domain.Schedule) time.Duration {
	if rec.JitterMs <= 0 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(rec.Tenant + "|" + rec.Namespace + "|" + rec.Name))
	offset := h.Sum64() % uint64(rec.JitterMs)
	return time.Duration(offset) * time.Millisecond //nolint:gosec // G115: offset is below JitterMs, an int64
}
