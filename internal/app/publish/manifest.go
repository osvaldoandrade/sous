package publish

import (
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/cadence/determinism"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// manifestFile is the path of the manifest in a bundle.
const manifestFile = "manifest.json"

// parseManifest parses and validates the manifest of the draft's files.
func parseManifest(files map[string][]byte) (domain.Manifest, error) {
	m, err := domain.ParseManifest(files[manifestFile])
	if err != nil {
		return domain.Manifest{}, cserrors.Wrap(cserrors.CSValidationManifest, err.Error(), err)
	}
	return m, nil
}

// checkRuntime refuses a manifest that names another runtime than the
// function's. A version runs on the runtime its manifest names, and the
// function says which runtime its versions run on: a version of another
// would run on a runtime that the function does not say. A function that
// changes its runtime is another function.
func checkRuntime(fn functions.Live, m domain.Manifest) error {
	asked, has := domain.NormalizeRuntime(m.Runtime), fn.Runtime()
	if asked == has {
		return nil
	}
	message := fmt.Sprintf("names %s, and the function runs on %s: publish it to a function of %s, or delete this one and create it again", asked, has, asked)
	return cserrors.New(cserrors.CSValidationFailed, "manifest.runtime "+message).
		WithDetails(cserrors.FieldError{Field: "manifest.runtime", Message: message})
}

// NonDeterministicError refuses a workflow whose code calls an API that
// breaks replay. Violations says where, call site by call site.
type NonDeterministicError struct {
	Violations []determinism.Violation
}

// Error says how many call sites break replay.
func (e *NonDeterministicError) Error() string {
	return fmt.Sprintf("workflow function contains %d nondeterministic call(s); see violations[]", len(e.Violations))
}

// Unwrap gives the error its code, CS_WORKFLOW_NON_DETERMINISTIC.
func (e *NonDeterministicError) Unwrap() error {
	return cserrors.New(cserrors.CSWorkflowNonDeterministic, e.Error())
}

// checkDeterminism runs the static determinism linter on a workflow (E8.03).
// The runtime replays a workflow against its history on every decision, so
// a call to Date.now, Math.random, setTimeout, bare fetch and the like
// corrupts replay state. function.js and deps/*.js are scanned, and the
// publisher gets every violation before the code reaches production.
// Activities, the default, only run forward and may call any API. See
// wiki/Development-Tools-Determinism-Linter.md "Determinism rules".
func checkDeterminism(m domain.Manifest, files map[string][]byte) error {
	if m.Cadence == nil || m.Cadence.Kind != domain.CadenceKindWorkflow {
		return nil
	}
	if violations := determinism.ScanWorkflow(files); len(violations) > 0 {
		return &NonDeterministicError{Violations: violations}
	}
	return nil
}
