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
	// argument query may hold.
	Query []string
	// Body is the request whose fields its argument body holds (config for
	// functions.deploy), or nil.
	Body any
	// Result is what it returns, in wire JSON, as README.md writes it.
	Result string
}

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
	"activation_id":   kindString,
	"fixture":         kindString,
	"idempotency_key": kindString,
	"version":         kindInteger,
	"body":            kindObject,
	"config":          kindObject,
	"query":           kindObject,
}

// The results that are not a type of package api.
const (
	resultNone    = "none"
	resultStrings = "array of strings"
)

func one(t string) string   { return "`api." + t + "`" }
func array(t string) string { return "array of `api." + t + "`" }

// Methods are the methods the scenarios may call, by their names. Each is a
// method of sdk/README.md, in lower camel case.
var Methods = map[string]Method{
	"health.live":   {Result: one("Status")},
	"health.ready":  {Result: one("Status")},
	"info.get":      {Result: one("Info")},
	"auth.provider": {Result: one("LoginInfo")},
	"auth.whoami":   {Result: one("Whoami")},

	"namespaces.list": {Args: []string{"query?"}, Query: []string{"limit"}, Result: array("Namespace")},

	"functions.create":      {Args: []string{"body", "idempotency_key?"}, Body: api.CreateFunctionRequest{}, Result: one("Function")},
	"functions.list":        {Args: []string{"query?"}, Query: []string{"limit"}, Result: array("Function")},
	"functions.listPage":    {Args: []string{"query?"}, Query: []string{"limit", "cursor"}, Result: "`api.List[api.Function]`"},
	"functions.get":         {Args: []string{"function"}, Result: one("FunctionDetail")},
	"functions.delete":      {Args: []string{"function"}, Result: resultNone},
	"functions.uploadDraft": {Args: []string{"function", "body", "idempotency_key?"}, Body: api.UploadDraftRequest{}, Result: one("DraftUploaded")},
	"functions.deploy":      {Args: []string{"fixture", "function", "alias?", "config?"}, Body: api.VersionConfig{}, Result: one("VersionPublished")},

	"versions.publish": {Args: []string{"function", "body", "idempotency_key?"}, Body: api.PublishVersionRequest{}, Result: one("VersionPublished")},
	"versions.list":    {Args: []string{"function", "query?"}, Query: []string{"limit"}, Result: array("Version")},
	"versions.get":     {Args: []string{"function", "version"}, Result: one("Version")},

	"aliases.set":    {Args: []string{"function", "alias", "body", "idempotency_key?"}, Body: api.SetAliasRequest{}, Result: one("Alias")},
	"aliases.get":    {Args: []string{"function", "alias"}, Result: one("Alias")},
	"aliases.list":   {Args: []string{"function", "query?"}, Query: []string{"limit"}, Result: array("Alias")},
	"aliases.delete": {Args: []string{"function", "alias"}, Result: resultNone},

	"invocations.sync":  {Args: []string{"function", "body", "idempotency_key?"}, Body: api.InvokeAPIRequest{}, Result: one("InvokeResult")},
	"invocations.async": {Args: []string{"function", "body", "idempotency_key?"}, Body: api.InvokeAPIRequest{}, Result: one("InvokeQueued")},
	"invocations.wait":  {Args: []string{"activation_id"}, Result: one("Activation")},

	"activations.get":  {Args: []string{"activation_id"}, Result: one("Activation")},
	"activations.list": {Args: []string{"query?"}, Query: []string{"namespace", "function", "status", "since", "until", "limit"}, Result: array("Activation")},
	"activations.tree": {Args: []string{"activation_id"}, Result: one("ActivationTree")},

	"logs.list":     {Args: []string{"activation_id", "query?"}, Query: []string{"limit"}, Result: resultStrings},
	"logs.listPage": {Args: []string{"activation_id", "query?"}, Query: []string{"limit", "cursor"}, Result: one("ActivationLogs")},
	"logs.follow":   {Args: []string{"activation_id"}, Result: array("LogEntry")},

	"subscriptions.create": {Args: []string{"body", "idempotency_key?"}, Body: api.CreateSubscriptionRequest{}, Result: one("Subscription")},
	"subscriptions.get":    {Args: []string{"name"}, Result: one("Subscription")},
	"subscriptions.delete": {Args: []string{"name"}, Result: resultNone},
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
