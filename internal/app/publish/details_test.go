package publish

import (
	"errors"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A request refused for one of its fields names the field.
func TestARefusedRequestNamesItsField(t *testing.T) {
	for field, req := range map[string]Request{
		"draft_id":               {},
		"config.timeout_ms":      {DraftID: "d", Config: domain.VersionConfig{TimeoutMS: MaxTimeoutMS + 1}},
		"config.memory_mb":       {DraftID: "d", Config: domain.VersionConfig{MemoryMB: MinMemoryMB - 1}},
		"config.max_concurrency": {DraftID: "d", Config: domain.VersionConfig{MaxConcurrency: MaxConcurrency + 1}},
		"config.secrets":         {DraftID: "d", Config: domain.VersionConfig{Secrets: []string{"K=../x"}}},
		"config.durability":      {DraftID: "d", Config: domain.VersionConfig{Durability: "later"}},
		"config.logs":            {DraftID: "d", Config: domain.VersionConfig{Logs: "stream"}},
	} {
		var csErr *cserrors.CSError
		err := validateRequest(req, secretRefs{})
		if !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationFailed || len(csErr.Details) != 1 || csErr.Details[0].Field != field {
			t.Errorf("validateRequest(%+v) = %#v, want the field %s", req, err, field)
		}
	}
}
