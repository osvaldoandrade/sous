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
	// Kind is activity, the default, or workflow: whether the binding's
	// task list carries activities or decisions.
	Kind string
	// InputCodec and OutputCodec name the codecs of activity payloads;
	// empty means json.
	InputCodec  string
	OutputCodec string
	// Enabled says whether the poller serves the binding; nil means it
	// does.
	Enabled *bool
}

// ValidateWorker checks req against the codecs every poller has (see
// validateWorker).
func ValidateWorker(req WorkerRequest) error {
	return validateWorker(req, builtinCodec)
}

// validateWorker checks req, with codecKnown telling the codecs the poller
// has. The errors are 400s: CS_VALIDATION_NAME for the name,
// CS_VALIDATION_UNSUPPORTED_CODEC for a codec, CS_VALIDATION_FAILED for the
// rest.
func validateWorker(req WorkerRequest, codecKnown func(string) bool) error {
	if err := domain.ValidateResourceName("worker binding", req.Name); err != nil {
		return err
	}
	switch req.Kind {
	case "", domain.CadenceBindingKindActivity, domain.CadenceBindingKindWorkflow:
	default:
		return invalid("kind must be activity or workflow")
	}
	for field, codec := range map[string]string{"input_codec": req.InputCodec, "output_codec": req.OutputCodec} {
		if codec != "" && !codecKnown(codec) {
			return cserrors.New(cserrors.CSValidationUnsupportedCodec, field+" names a codec the poller does not have: "+codec)
		}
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

// builtinCodec reports whether name is one of the codecs every poller has.
func builtinCodec(name string) bool {
	switch name {
	case "json", "msgpack", "raw":
		return true
	}
	return false
}

// invalid is the refusal of a request, 400 CS_VALIDATION_FAILED.
func invalid(message string) error {
	return cserrors.New(cserrors.CSValidationFailed, message)
}
