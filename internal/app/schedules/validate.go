package schedules

import (
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/scheduler"
)

// Kinds of schedule.
const (
	KindInterval = "interval"
	KindCron     = "cron"
)

// Overlap policies: what a tick does while the previous run of the schedule
// has not finished.
const (
	OverlapSkip     = "skip"
	OverlapQueue    = "queue"
	OverlapParallel = "parallel"
)

// Bounds of a schedule.
const (
	maxEverySeconds = 86400
	maxJitterMs     = 3_600_000
	maxFunctionLen  = 64
)

// Request is what a caller asks a schedule to be.
type Request struct {
	Name          string
	EverySeconds  int
	OverlapPolicy string
	Ref           domain.Ref
	Payload       any
	// Kind is KindInterval or KindCron. Empty takes KindCron when Cron is
	// given, KindInterval otherwise.
	Kind     string
	Cron     string
	TZ       string
	JitterMs int64
}

// Validate normalizes req (trimmed names, the default kind and overlap
// policy) and checks it. A schedule is either an interval (every_seconds)
// or a cron expression, never both. The errors are 400s: CS_VALIDATION_NAME
// for the name, CS_VALIDATION_FAILED for the rest.
func Validate(req *Request) error {
	req.Name = strings.TrimSpace(req.Name)
	if err := domain.ValidateResourceName("schedule", req.Name); err != nil {
		return err
	}
	if err := validateTrigger(req); err != nil {
		return err
	}
	if req.JitterMs < 0 || req.JitterMs > maxJitterMs {
		return invalid("jitter_ms out of range")
	}
	if req.OverlapPolicy == "" {
		req.OverlapPolicy = OverlapSkip
	}
	switch req.OverlapPolicy {
	case OverlapSkip, OverlapQueue, OverlapParallel:
	default:
		return invalid("invalid overlap_policy")
	}
	return validateRef(req)
}

// validateTrigger normalizes and checks what makes the schedule fire.
func validateTrigger(req *Request) error {
	req.Kind = strings.TrimSpace(req.Kind)
	req.Cron = strings.TrimSpace(req.Cron)
	req.TZ = strings.TrimSpace(req.TZ)
	if req.Kind == "" {
		req.Kind = KindInterval
		if req.Cron != "" {
			req.Kind = KindCron
		}
	}
	// The pair is exclusive whichever side the caller set, so this comes
	// before the checks of the kind.
	if req.Cron != "" && req.EverySeconds != 0 {
		return invalid("cron and every_seconds are mutually exclusive")
	}
	switch req.Kind {
	case KindInterval:
		if req.EverySeconds < 1 || req.EverySeconds > maxEverySeconds {
			return invalid("every_seconds out of range")
		}
	case KindCron:
		return validateCron(req.Cron, req.TZ)
	default:
		return invalid(fmt.Sprintf("invalid schedule kind: %q", req.Kind))
	}
	return nil
}

func validateCron(expr, tz string) error {
	if expr == "" {
		return invalid("cron expression required when kind=cron")
	}
	if err := scheduler.ValidateCron(expr); err != nil {
		return invalid("invalid cron expression: " + err.Error())
	}
	if _, err := scheduler.LoadLocation(tz); err != nil {
		return invalid("invalid timezone: " + err.Error())
	}
	return nil
}

// validateRef normalizes and checks the function the schedule runs.
func validateRef(req *Request) error {
	req.Ref.Function = strings.TrimSpace(req.Ref.Function)
	if req.Ref.Function == "" || len(req.Ref.Function) > maxFunctionLen {
		return invalid("invalid schedule function reference")
	}
	if err := domain.ValidateAlias(req.Ref.Alias); err != nil {
		return invalid(err.Error())
	}
	if req.Ref.Version < 0 {
		return invalid("invalid schedule version reference")
	}
	return nil
}

// invalid is the refusal of a request, 400 CS_VALIDATION_FAILED.
func invalid(message string) error {
	return cserrors.New(cserrors.CSValidationFailed, message)
}
