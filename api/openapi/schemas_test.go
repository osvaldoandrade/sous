package openapi_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/openapitest"
)

// mirrors maps each schema of the document to the type of package api that
// it describes. A schema has the name of its type, but for the variants of
// one type that validate their input apart (FunctionRef, ScheduleRef and
// WorkerBindingRef) and the answers that only differ in the value of a
// Status.
var mirrors = map[string]reflect.Type{
	"ErrorEnvelope":                 reflect.TypeFor[api.ErrorEnvelope](),
	"ErrorBody":                     reflect.TypeFor[api.ErrorBody](),
	"ErrorCode":                     reflect.TypeFor[api.ErrorCode](),
	"WorkflowNonDeterministicError": reflect.TypeFor[api.WorkflowNonDeterministicError](),
	"DeterminismViolation":          reflect.TypeFor[api.DeterminismViolation](),
	"HealthStatus":                  reflect.TypeFor[api.Status](),
	"ReadyStatus":                   reflect.TypeFor[api.Status](),
	"DeletedStatus":                 reflect.TypeFor[api.Status](),
	"LoginInfo":                     reflect.TypeFor[api.LoginInfo](),
	"Whoami":                        reflect.TypeFor[api.Whoami](),
	"CreateFunctionRequest":         reflect.TypeFor[api.CreateFunctionRequest](),
	"Function":                      reflect.TypeFor[api.Function](),
	"FunctionDetail":                reflect.TypeFor[api.FunctionDetail](),
	"UploadDraftRequest":            reflect.TypeFor[api.UploadDraftRequest](),
	"DraftUploaded":                 reflect.TypeFor[api.DraftUploaded](),
	"PublishVersionRequest":         reflect.TypeFor[api.PublishVersionRequest](),
	"VersionConfig":                 reflect.TypeFor[api.VersionConfig](),
	"VersionAuthz":                  reflect.TypeFor[api.VersionAuthz](),
	"Version":                       reflect.TypeFor[api.Version](),
	"BundleSignature":               reflect.TypeFor[api.BundleSignature](),
	"VersionPublished":              reflect.TypeFor[api.VersionPublished](),
	"SetAliasRequest":               reflect.TypeFor[api.SetAliasRequest](),
	"Alias":                         reflect.TypeFor[api.Alias](),
	"AliasList":                     reflect.TypeFor[api.AliasList](),
	"InvokeAPIRequest":              reflect.TypeFor[api.InvokeAPIRequest](),
	"InvokeResult":                  reflect.TypeFor[api.InvokeResult](),
	"InvokeQueued":                  reflect.TypeFor[api.InvokeQueued](),
	"FunctionResponse":              reflect.TypeFor[api.FunctionResponse](),
	"InvocationError":               reflect.TypeFor[api.InvocationError](),
	"Activation":                    reflect.TypeFor[api.Activation](),
	"FunctionRef":                   reflect.TypeFor[api.FunctionRef](),
	"Trigger":                       reflect.TypeFor[api.Trigger](),
	"SamplingPolicy":                reflect.TypeFor[api.SamplingPolicy](),
	"ActivationLogs":                reflect.TypeFor[api.ActivationLogs](),
	"LogTrailer":                    reflect.TypeFor[api.LogTrailer](),
	"ActivationTree":                reflect.TypeFor[api.ActivationTree](),
	"ActivationTreeNode":            reflect.TypeFor[api.ActivationTreeNode](),
	"ScheduleRef":                   reflect.TypeFor[api.FunctionRef](),
	"CreateScheduleRequest":         reflect.TypeFor[api.CreateScheduleRequest](),
	"Schedule":                      reflect.TypeFor[api.Schedule](),
	"WorkerBindingRef":              reflect.TypeFor[api.FunctionRef](),
	"CreateWorkerBindingRequest":    reflect.TypeFor[api.CreateWorkerBindingRequest](),
	"WorkerBinding":                 reflect.TypeFor[api.WorkerBinding](),
	"CreateSubscriptionRequest":     reflect.TypeFor[api.CreateSubscriptionRequest](),
	"UpdateSubscriptionRequest":     reflect.TypeFor[api.UpdateSubscriptionRequest](),
	"Subscription":                  reflect.TypeFor[api.Subscription](),
	"SubscriptionList":              reflect.TypeFor[api.List[api.Subscription]](),
	"EgressPolicy":                  reflect.TypeFor[api.EgressPolicy](),
	"AppliedEgressPolicy":           reflect.TypeFor[api.AppliedEgressPolicy](),
	"AuditEvent":                    reflect.TypeFor[api.AuditEvent](),
	"AuditHistory":                  reflect.TypeFor[api.AuditHistory](),
	"SigningKey":                    reflect.TypeFor[api.SigningKey](),
	"RotatedSigningKey":             reflect.TypeFor[api.RotatedSigningKey](),
}

func TestSchemasMirrorTheGoTypes(t *testing.T) {
	for _, name := range sortedKeys(mirrors) {
		t.Run(name, func(t *testing.T) {
			openapitest.CheckSchema(t, name, mirrors[name])
		})
	}
}

// Every schema of the document describes a type of package api, so a schema
// added without its type, or a type renamed without its schema, fails.
func TestEverySchemaHasItsGoType(t *testing.T) {
	schemas, _ := openapitest.Load(t).Resolve("#/components/schemas")
	for name := range schemas.(map[string]any) {
		if _, ok := mirrors[name]; !ok {
			t.Errorf("the schema %s has no type of package api in mirrors", name)
		}
	}
	for name, typ := range mirrors {
		if typ.Name() != name && !isPageOf(name, typ) && !slices.Contains([]string{"ScheduleRef", "WorkerBindingRef", "HealthStatus", "ReadyStatus", "DeletedStatus"}, name) {
			t.Errorf("the schema %s describes api.%s: a schema has the name of its type", name, typ.Name())
		}
	}
}

// isPageOf reports whether the schema name, <X>List, describes typ as a page
// of a listing, api.List[api.X]: the one name a generic type cannot give.
func isPageOf(name string, typ reflect.Type) bool {
	item, ok := strings.CutSuffix(name, "List")
	pkg := reflect.TypeFor[api.Status]().PkgPath()
	return ok && typ.PkgPath() == pkg && typ.Name() == "List["+pkg+"."+item+"]"
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
