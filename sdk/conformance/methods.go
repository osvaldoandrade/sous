package conformance

import (
	"slices"
	"strings"

	"github.com/osvaldoandrade/sous/api"
)

// Method is an SDK method that a step may call. A runner maps each one to a
// call of its SDK, and README.md lists them in the same terms.
type Method struct {
	// Args are the names of its arguments. A name that ends in "?" is
	// optional.
	Args []string
	// Query are the query parameters, by their names on the wire, that its
	// argument query may hold. AnyName allows any.
	Query []string
	// Body is the request whose fields its argument body holds (config for
	// functions.deploy), or nil. A method with RawBody takes the bytes of
	// its body as a string instead.
	Body    any
	RawBody bool
	// Result is what it returns, in wire JSON, as README.md writes it.
	Result string
}

// AnyName in Method.Query allows a query parameter of any name.
const AnyName = "*"

// Has reports whether name is an argument of m, and whether it is required.
func (m Method) Has(name string) (known, required bool) {
	for _, a := range m.Args {
		if a == name {
			return true, true
		}
		if a == name+"?" {
			return true, false
		}
	}
	return false, false
}

// The kinds of the values of arguments.
const (
	kindString  = "string"
	kindInteger = "integer"
	kindObject  = "object"
)

// argKinds is the kind of the value of each argument.
var argKinds = map[string]string{
	"function":        kindString,
	"alias":           kindString,
	"name":            kindString,
	"kid":             kindString,
	"activation_id":   kindString,
	"fixture":         kindString,
	"idempotency_key": kindString,
	"ref":             kindString,
	"method":          kindString,
	"subpath":         kindString,
	"version":         kindInteger,
	"body":            kindObject,
	"config":          kindObject,
	"query":           kindObject,
	"headers":         kindObject,
}

// argKind is the kind of the value of an argument of m.
func (m Method) argKind(name string) string {
	if name == "body" && m.RawBody {
		return kindString
	}
	return argKinds[name]
}

// The results that are not a type of package api.
const (
	resultNone    = "none"
	resultStrings = "array of strings"
	resultSBOM    = "the CycloneDX document"
	resultWeb     = "`{status, headers, body}`"
)

func one(t string) string   { return "`api." + t + "`" }
func array(t string) string { return "array of `api." + t + "`" }
func page(t string) string  { return "`api.List[api." + t + "]`" }

// The arguments and query parameters that many methods share.
var (
	key       = "idempotency_key?"
	pages     = []string{"limit"}
	cursors   = []string{"limit", "cursor"}
	activity  = []string{"namespace", "function", "status", "since", "until"}
	auditTerm = []string{"since", "actor", "action"}
)

// Methods are the methods the scenarios may call, by their names: every
// method of sdk/README.md, in lower camel case.
var Methods = map[string]Method{
	"health.live":   {Result: one("Status")},
	"health.ready":  {Result: one("Status")},
	"info.get":      {Result: one("Info")},
	"auth.provider": {Result: one("LoginInfo")},
	"auth.whoami":   {Result: one("Whoami")},

	"namespaces.list":     {Args: []string{"query?"}, Query: pages, Result: array("Namespace")},
	"namespaces.listPage": {Args: []string{"query?"}, Query: cursors, Result: page("Namespace")},

	"functions.create":      {Args: []string{"body", key}, Body: api.CreateFunctionRequest{}, Result: one("Function")},
	"functions.list":        {Args: []string{"query?"}, Query: pages, Result: array("Function")},
	"functions.listPage":    {Args: []string{"query?"}, Query: cursors, Result: page("Function")},
	"functions.get":         {Args: []string{"function"}, Result: one("FunctionDetail")},
	"functions.delete":      {Args: []string{"function"}, Result: resultNone},
	"functions.uploadDraft": {Args: []string{"function", "body", key}, Body: api.UploadDraftRequest{}, Result: one("DraftUploaded")},
	"functions.deploy":      {Args: []string{"fixture", "function?", "alias?", "config?"}, Body: api.VersionConfig{}, Result: one("VersionPublished")},

	"versions.publish":  {Args: []string{"function", "body", key}, Body: api.PublishVersionRequest{}, Result: one("VersionPublished")},
	"versions.list":     {Args: []string{"function", "query?"}, Query: pages, Result: array("Version")},
	"versions.listPage": {Args: []string{"function", "query?"}, Query: cursors, Result: page("Version")},
	"versions.get":      {Args: []string{"function", "version"}, Result: one("Version")},
	"versions.sbom":     {Args: []string{"function", "version"}, Result: resultSBOM},

	"aliases.set":      {Args: []string{"function", "alias", "body", key}, Body: api.SetAliasRequest{}, Result: one("Alias")},
	"aliases.get":      {Args: []string{"function", "alias"}, Result: one("Alias")},
	"aliases.list":     {Args: []string{"function", "query?"}, Query: pages, Result: array("Alias")},
	"aliases.listPage": {Args: []string{"function", "query?"}, Query: cursors, Result: page("Alias")},
	"aliases.delete":   {Args: []string{"function", "alias"}, Result: resultNone},

	"invocations.sync":  {Args: []string{"function", "body", key}, Body: api.InvokeAPIRequest{}, Result: one("InvokeResult")},
	"invocations.async": {Args: []string{"function", "body", key}, Body: api.InvokeAPIRequest{}, Result: one("InvokeQueued")},
	"invocations.wait":  {Args: []string{"activation_id"}, Result: one("Activation")},
	"invocations.http": {
		Args:  []string{"function", "ref", "method", "subpath?", "query?", "headers?", "body?", key},
		Query: []string{AnyName}, RawBody: true, Result: resultWeb,
	},

	"activations.list":     {Args: []string{"query?"}, Query: append(slices.Clone(activity), pages...), Result: array("Activation")},
	"activations.listPage": {Args: []string{"query?"}, Query: append(slices.Clone(activity), cursors...), Result: page("Activation")},
	"activations.get":      {Args: []string{"activation_id"}, Result: one("Activation")},
	"activations.tree":     {Args: []string{"activation_id"}, Result: one("ActivationTree")},

	"logs.list":     {Args: []string{"activation_id", "query?"}, Query: pages, Result: resultStrings},
	"logs.listPage": {Args: []string{"activation_id", "query?"}, Query: cursors, Result: one("ActivationLogs")},
	"logs.follow":   {Args: []string{"activation_id"}, Result: array("LogEntry")},

	"schedules.create":   {Args: []string{"body", key}, Body: api.CreateScheduleRequest{}, Result: one("Schedule")},
	"schedules.list":     {Args: []string{"query?"}, Query: pages, Result: array("Schedule")},
	"schedules.listPage": {Args: []string{"query?"}, Query: cursors, Result: page("Schedule")},
	"schedules.get":      {Args: []string{"name"}, Result: one("Schedule")},
	"schedules.update":   {Args: []string{"name", "body", key}, Body: api.UpdateScheduleRequest{}, Result: one("Schedule")},
	"schedules.delete":   {Args: []string{"name"}, Result: resultNone},

	"workers.create":   {Args: []string{"body", key}, Body: api.CreateWorkerBindingRequest{}, Result: one("WorkerBinding")},
	"workers.list":     {Args: []string{"query?"}, Query: pages, Result: array("WorkerBinding")},
	"workers.listPage": {Args: []string{"query?"}, Query: cursors, Result: page("WorkerBinding")},
	"workers.get":      {Args: []string{"name"}, Result: one("WorkerBinding")},
	"workers.update":   {Args: []string{"name", "body", key}, Body: api.CreateWorkerBindingRequest{}, Result: one("WorkerBinding")},
	"workers.delete":   {Args: []string{"name"}, Result: resultNone},

	"subscriptions.create":   {Args: []string{"body", key}, Body: api.CreateSubscriptionRequest{}, Result: one("Subscription")},
	"subscriptions.list":     {Args: []string{"query?"}, Query: pages, Result: array("Subscription")},
	"subscriptions.listPage": {Args: []string{"query?"}, Query: cursors, Result: page("Subscription")},
	"subscriptions.get":      {Args: []string{"name"}, Result: one("Subscription")},
	"subscriptions.update":   {Args: []string{"name", "body", key}, Body: api.UpdateSubscriptionRequest{}, Result: one("Subscription")},
	"subscriptions.delete":   {Args: []string{"name"}, Result: resultNone},
	"subscriptions.enable":   {Args: []string{"name", key}, Result: one("Subscription")},
	"subscriptions.disable":  {Args: []string{"name", key}, Result: one("Subscription")},

	"egress.get": {Result: one("AppliedEgressPolicy")},
	"egress.put": {Args: []string{"body", key}, Body: api.EgressPolicy{}, Result: one("AppliedEgressPolicy")},

	"audit.list":     {Args: []string{"query?"}, Query: append(slices.Clone(auditTerm), pages...), Result: array("AuditEvent")},
	"audit.listPage": {Args: []string{"query?"}, Query: append(slices.Clone(auditTerm), cursors...), Result: page("AuditEvent")},

	"signingKeys.rotate": {Result: one("RotatedSigningKey")},
	"signingKeys.active": {Result: one("SigningKey")},
	"signingKeys.revoke": {Args: []string{"kid", key}, Result: one("SigningKey")},
}

// MethodNames returns the names of Methods, sorted.
func MethodNames() []string {
	names := make([]string, 0, len(Methods))
	for name := range Methods {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// LowerCamel spells a name of sdk/README.md, such as ListPage, SigningKeys,
// SBOM or HTTP, the way the scenarios do: listPage, signingKeys, sbom, http.
// An initialism at the start is lowered whole, but for the capital that
// starts the next word.
func LowerCamel(name string) string {
	r := []rune(name)
	upper := 0
	for upper < len(r) && r[upper] >= 'A' && r[upper] <= 'Z' {
		upper++
	}
	switch {
	case upper == 0:
		return name
	case upper > 1 && upper < len(r):
		// HTTPClient: the C starts the next word.
		upper--
	}
	return strings.ToLower(string(r[:upper])) + string(r[upper:])
}
