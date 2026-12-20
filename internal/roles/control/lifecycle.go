package control

import (
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// draftExpired reports whether a draft has crossed its TTL boundary.
// The 24-hour default lives in internal/limits.DefaultDraftTTLSeconds;
// the value used at runtime is whatever cs-control was configured with.
func draftExpired(d domain.Draft, now time.Time) bool {
	return now.UnixMilli() > d.ExpiresAtMS
}
