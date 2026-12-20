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

// ForQueue returns the schedule of the queue that produces the ticks of rec.
func ForQueue(rec domain.Schedule) messaging.Schedule {
	s := messaging.Schedule{
		Name:   QueueName(rec.Tenant, rec.Namespace, rec.Name),
		Paused: !rec.Enabled,
		Tenant: rec.Tenant,
		Body:   Tick{Tenant: rec.Tenant, Namespace: rec.Namespace, Name: rec.Name},
	}
	if rec.Kind == "cron" || (rec.Kind == "" && rec.Cron != "") {
		s.Rule, s.Timezone = rec.Cron, rec.TZ
	} else {
		s.Rule = fmt.Sprintf("@every %ds", rec.EverySeconds)
	}
	return s
}

// SameRule reports whether the queue already produces ticks as wanted.
func SameRule(have, want messaging.Schedule) bool {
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
