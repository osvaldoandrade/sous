package cadence

import (
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Bounds of a worker binding.
const (
	maxIdentifierLen   = 128
	maxFunctionLen     = 64
	maxActivityPollers = 256
	maxInflightTasks   = 100000
)

// WorkerRequest is what a caller asks a worker binding to be.
type WorkerRequest struct {
	Name     string
	Domain   string
	Tasklist string
	WorkerID string
	// ActivityMap names the function that runs each activity type.
	ActivityMap map[string]domain.Ref
	// ActivityPollers is how many pollers take activity tasks; 0 means 1.
	ActivityPollers int
	// MaxInflightTasks bounds the tasks in flight; 0 means the default.
	MaxInflightTasks int
}

// ValidateWorker checks req. The errors are 400s: CS_VALIDATION_NAME for
// the name, CS_VALIDATION_FAILED for the rest.
func ValidateWorker(req WorkerRequest) error {
	if err := domain.ValidateResourceName("worker binding", req.Name); err != nil {
		return err
	}
	for _, id := range []struct{ field, value string }{
		{"domain", req.Domain},
		{"tasklist", req.Tasklist},
		{"worker_id", req.WorkerID},
	} {
		if v := strings.TrimSpace(id.value); v == "" || len(v) > maxIdentifierLen {
			return invalid("invalid cadence " + id.field)
		}
	}
	if err := validateActivities(req.ActivityMap); err != nil {
		return err
	}
	if req.ActivityPollers < 0 || req.ActivityPollers > maxActivityPollers {
		return invalid("pollers.activity out of range")
	}
	if req.MaxInflightTasks < 0 || req.MaxInflightTasks > maxInflightTasks {
		return invalid("limits.max_inflight_tasks out of range")
	}
	return nil
}

// validateActivities checks that the map names a function for at least one
// activity type, and that every reference is one.
func validateActivities(activities map[string]domain.Ref) error {
	if len(activities) == 0 {
		return invalid("activity_map is required")
	}
	for activityType, ref := range activities {
		if strings.TrimSpace(activityType) == "" {
			return invalid("invalid activity map entry")
		}
		if strings.TrimSpace(ref.Function) == "" || len(ref.Function) > maxFunctionLen {
			return invalid("invalid function reference in activity_map")
		}
		if err := domain.ValidateAlias(ref.Alias); err != nil {
			return invalid(err.Error())
		}
		if ref.Version < 0 {
			return invalid("invalid version reference in activity_map")
		}
	}
	return nil
}

// invalid is the refusal of a request, 400 CS_VALIDATION_FAILED.
func invalid(message string) error {
	return cserrors.New(cserrors.CSValidationFailed, message)
}
