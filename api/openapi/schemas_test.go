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
// WorkerBindingRef), the answers that only differ in the value of a Status,
// and the pages of a list: <X>List is api.List[api.X].
var mirrors = map[string]reflect.Type{
	"ErrorEnvelope":                 reflect.TypeFor[api.ErrorEnvelope](),
	"ErrorBody":                     reflect.TypeFor[api.ErrorBody](),
	"ErrorDetail":                   reflect.TypeFor[api.ErrorDetail](),
	"ErrorCode":                     reflect.TypeFor[api.ErrorCode](),
	"WorkflowNonDeterministicError": reflect.TypeFor[api.WorkflowNonDeterministicError](),
	"DeterminismViolation":          reflect.TypeFor[api.DeterminismViolation](),
	"HealthStatus":                  reflect.TypeFor[api.Status](),
	"ReadyStatus":                   reflect.TypeFor[api.Status](),
	"DeletedStatus":                 reflect.TypeFor[api.Status](),
	"Info":                          reflect.TypeFor[api.Info](),
	"InfoLimits":                    reflect.TypeFor[api.InfoLimits](),
	"InfoFeatures":                  reflect.TypeFor[api.InfoFeatures](),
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
	"AliasList":                     reflect.TypeFor[api.List[api.Alias]](),
	"FunctionList":                  reflect.TypeFor[api.List[api.Function]](),
	"Namespace":                     reflect.TypeFor[api.Namespace](),
	"NamespaceList":                 reflect.TypeFor[api.List[api.Namespace]](),
	"VersionList":                   reflect.TypeFor[api.List[api.Version]](),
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
	"LogEntry":                      reflect.TypeFor[api.LogEntry](),
	"LogTrailer":                    reflect.TypeFor[api.LogTrailer](),
	"ActivationList":                reflect.TypeFor[api.List[api.Activation]](),
	"ActivationTree":                reflect.TypeFor[api.ActivationTree](),
	"ActivationTreeNode":            reflect.TypeFor[api.ActivationTreeNode](),
	"ScheduleRef":                   reflect.TypeFor[api.FunctionRef](),
	"CreateScheduleRequest":         reflect.TypeFor[api.CreateScheduleRequest](),
	"UpdateScheduleRequest":         reflect.TypeFor[api.UpdateScheduleRequest](),
	"Schedule":                      reflect.TypeFor[api.Schedule](),
	"ScheduleList":                  reflect.TypeFor[api.List[api.Schedule]](),
	"WorkerBindingRef":              reflect.TypeFor[api.FunctionRef](),
	"CreateWorkerBindingRequest":    reflect.TypeFor[api.CreateWorkerBindingRequest](),
	"WorkerBinding":                 reflect.TypeFor[api.WorkerBinding](),
	"WorkerBindingList":             reflect.TypeFor[api.List[api.WorkerBinding]](),
	"CreateSubscriptionRequest":     reflect.TypeFor[api.CreateSubscriptionRequest](),
	"UpdateSubscriptionRequest":     reflect.TypeFor[api.UpdateSubscriptionRequest](),
	"Subscription":                  reflect.TypeFor[api.Subscription](),
	"SubscriptionList":              reflect.TypeFor[api.List[api.Subscription]](),
	"EgressPolicy":                  reflect.TypeFor[api.EgressPolicy](),
	"AppliedEgressPolicy":           reflect.TypeFor[api.AppliedEgressPolicy](),
	"AuditEvent":                    reflect.TypeFor[api.AuditEvent](),
	"AuditEventList":                reflect.TypeFor[api.List[api.AuditEvent]](),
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
		if typeName(typ) != name && !slices.Contains([]string{"ScheduleRef", "WorkerBindingRef", "HealthStatus", "ReadyStatus", "DeletedStatus"}, name) {
			t.Errorf("the schema %s describes api.%s: a schema has the name of its type", name, typ.Name())
		}
	}
}

// typeName is the name of the schema of typ: its name, or <X>List for
// api.List[api.X], whatever X is.
func typeName(typ reflect.Type) string {
	elem, ok := strings.CutPrefix(typ.Name(), "List[")
	if !ok || typ.PkgPath() != reflect.TypeFor[api.Status]().PkgPath() {
		return typ.Name()
	}
	elem = strings.TrimSuffix(elem, "]")
	return elem[strings.LastIndex(elem, ".")+1:] + "List"
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
