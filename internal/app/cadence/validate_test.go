package cadence

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Moved from TestValidationHelpersForPublishScheduleWorker in
// internal/roles/control, with the validation it tests.
func TestValidateWorkerChecksBindings(t *testing.T) {
	validWB := WorkerRequest{
		Name:     "worker1",
		Domain:   "payments",
		Tasklist: "payments-activities",
		WorkerID: "worker-id-1",
		ActivityMap: map[string]domain.Ref{
			"SousInvokeActivity": {Function: "reconcile", Alias: "prod"},
		},
	}
	if err := ValidateWorker(validWB); err != nil {
		t.Fatalf("ValidateWorker valid failed: %v", err)
	}
	invalidWB := validWB
	invalidWB.ActivityMap = map[string]domain.Ref{}
	if err := ValidateWorker(invalidWB); err == nil {
		t.Fatal("ValidateWorker should reject empty activity map")
	}
	invalidWB = validWB
	invalidWB.ActivityMap = map[string]domain.Ref{"": {Function: "reconcile"}}
	if err := ValidateWorker(invalidWB); err == nil {
		t.Fatal("ValidateWorker should reject empty activity type key")
	}
	invalidWB = validWB
	invalidWB.ActivityMap = map[string]domain.Ref{"A": {Function: "", Alias: "prod"}}
	if err := ValidateWorker(invalidWB); err == nil {
		t.Fatal("ValidateWorker should reject empty function references")
	}
	invalidWB = validWB
	invalidWB.ActivityMap = map[string]domain.Ref{"A": {Function: "fn1", Alias: "_"}}
	if err := ValidateWorker(invalidWB); err == nil {
		t.Fatal("ValidateWorker should reject invalid alias")
	}
	invalidWB = validWB
	invalidWB.ActivityPollers = 257
	if err := ValidateWorker(invalidWB); err == nil {
		t.Fatal("ValidateWorker should reject pollers.activity > 256")
	}
	invalidWB = validWB
	invalidWB.MaxInflightTasks = 100001
	if err := ValidateWorker(invalidWB); err == nil {
		t.Fatal("ValidateWorker should reject max inflight > 100000")
	}
}
