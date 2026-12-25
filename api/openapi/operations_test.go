package openapi_test

import (
	"reflect"
	"slices"
	"strconv"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/openapitest"
)

// operation is what the handler of an operation takes and answers. The
// table below is written from the handlers, and the document must say the
// same: a status the document lists is one the handler can answer, and the
// answer has the type of package api the table names.
type operation struct {
	// request is the type of the JSON body, or nil when there is none.
	request reflect.Type
	// answers are the success statuses, each with the type of its JSON
	// body, or nil when the body is not JSON of package api (metrics, the
	// document itself, an SBOM, what a function returns).
	answers map[string]reflect.Type
	// errors are the error statuses. Each is answered with an
	// ErrorEnvelope, but a publish refused for a workflow that breaks
	// replay (422), answered with a WorkflowNonDeterministicError.
	errors []int
}

func typeOf[T any]() reflect.Type { return reflect.TypeFor[T]() }

func answer[T any](statuses ...string) map[string]reflect.Type {
	out := map[string]reflect.Type{}
	for _, s := range statuses {
		out[s] = typeOf[T]()
	}
	return out
}

// notAPI is an answer whose body is not JSON of package api.
func notAPI(status string) map[string]reflect.Type { return map[string]reflect.Type{status: nil} }

// noBody is an answer without a body, such as 204.
func noBody(status string) map[string]reflect.Type { return notAPI(status) }

// noContent is the answer 204 of a delete, which has no body.
func noContent() map[string]reflect.Type { return notAPI("204") }

var (
	// The errors of a route behind the token that reads or deletes a
	// record a path names.
	readErrors = []int{400, 401, 403, 404, 500, 503}
	// The errors of a route behind the token that lists or creates. A list
	// refuses a bad limit or cursor with 400.
	writeErrors = []int{400, 401, 403, 500, 503}
	// The errors of a route behind the token that reads or deletes a
	// record whose names it does not check.
	lookupErrors = []int{401, 403, 404, 500, 503}
	// The errors of a route behind the token that creates from a JSON body
	// and takes an Idempotency-Key.
	createErrors = []int{400, 401, 403, 409, 413, 500, 503}
	// The errors of running a function through the gateway.
	webErrors = []int{400, 401, 403, 404, 409, 413, 429, 500, 503, 504}
)

// operations are the operations of the API by operationId. The SDKs name
// their methods after the operationIds, so the IDs do not change within v1:
// an ID that is not here fails, and so does one of these that is gone.
var operations = map[string]operation{
	"getHealth":      {answers: answer[api.Status]("200")},
	"getReadiness":   {answers: answer[api.Status]("200"), errors: []int{503}},
	"getMetrics":     {answers: notAPI("200")},
	"getOpenAPIJSON": {answers: notAPI("200")},
	"getOpenAPIYAML": {answers: notAPI("200")},
	"getInfo":        {answers: answer[api.Info]("200")},
	"getLoginInfo":   {answers: answer[api.LoginInfo]("200")},
	"getWhoami":      {answers: answer[api.Whoami]("200"), errors: []int{401, 503}},

	"listNamespaces": {answers: answer[api.List[api.Namespace]]("200"), errors: writeErrors},
	"createFunction": {request: typeOf[api.CreateFunctionRequest](), answers: answer[api.Function]("200", "201"), errors: []int{400, 401, 403, 409, 413, 500, 503}},
	"listFunctions":  {answers: answer[api.List[api.Function]]("200"), errors: writeErrors},
	"getFunction":    {answers: answer[api.FunctionDetail]("200"), errors: lookupErrors},
	"deleteFunction": {answers: noContent(), errors: lookupErrors},
	"uploadDraft":    {request: typeOf[api.UploadDraftRequest](), answers: answer[api.DraftUploaded]("200"), errors: []int{400, 401, 403, 404, 409, 413, 500, 503}},
	"publishVersion": {request: typeOf[api.PublishVersionRequest](), answers: answer[api.VersionPublished]("200", "201"), errors: []int{400, 401, 403, 404, 409, 413, 422, 500, 503}},
	"listVersions":   {answers: answer[api.List[api.Version]]("200"), errors: readErrors},
	"getVersion":     {answers: answer[api.Version]("200"), errors: readErrors},
	"getVersionSBOM": {answers: notAPI("200"), errors: readErrors},
	"setAlias":       {request: typeOf[api.SetAliasRequest](), answers: answer[api.Alias]("200"), errors: []int{400, 401, 403, 404, 409, 413, 500, 503}},
	"getAlias":       {answers: answer[api.Alias]("200"), errors: readErrors},
	"deleteAlias":    {answers: notAPI("204"), errors: readErrors},
	"listAliases":    {answers: answer[api.List[api.Alias]]("200"), errors: readErrors},
	"invokeFunction": {
		request: typeOf[api.InvokeAPIRequest](),
		answers: map[string]reflect.Type{"200": typeOf[api.InvokeResult](), "202": typeOf[api.InvokeQueued]()},
		errors:  []int{400, 401, 403, 404, 409, 413, 429, 500, 503, 504},
	},

	"listActivations":   {answers: answer[api.List[api.Activation]]("200"), errors: writeErrors},
	"getActivation":     {answers: answer[api.Activation]("200"), errors: []int{400, 401, 403, 404, 410, 500, 503}},
	"getActivationLogs": {answers: answer[api.ActivationLogs]("200"), errors: []int{400, 401, 403, 500, 503}},
	"getActivationTree": {answers: answer[api.ActivationTree]("200"), errors: []int{400, 401, 403, 404, 410, 500, 503}},

	"createSchedule":      {request: typeOf[api.CreateScheduleRequest](), answers: answer[api.Schedule]("201"), errors: createErrors},
	"listSchedules":       {answers: answer[api.List[api.Schedule]]("200"), errors: writeErrors},
	"getSchedule":         {answers: answer[api.Schedule]("200"), errors: readErrors},
	"updateSchedule":      {request: typeOf[api.UpdateScheduleRequest](), answers: answer[api.Schedule]("200"), errors: []int{400, 401, 403, 404, 409, 413, 500, 503}},
	"deleteSchedule":      {answers: noContent(), errors: readErrors},
	"createWorkerBinding": {request: typeOf[api.CreateWorkerBindingRequest](), answers: answer[api.WorkerBinding]("201"), errors: createErrors},
	"listWorkerBindings":  {answers: answer[api.List[api.WorkerBinding]]("200"), errors: writeErrors},
	"getWorkerBinding":    {answers: answer[api.WorkerBinding]("200"), errors: readErrors},
	"updateWorkerBinding": {request: typeOf[api.CreateWorkerBindingRequest](), answers: answer[api.WorkerBinding]("200"), errors: []int{400, 401, 403, 404, 409, 500, 503}},
	"deleteWorkerBinding": {answers: noContent(), errors: readErrors},
	"createSubscription":  {request: typeOf[api.CreateSubscriptionRequest](), answers: answer[api.Subscription]("201"), errors: []int{400, 401, 403, 409, 413, 500, 503}},
	"listSubscriptions":   {answers: answer[api.List[api.Subscription]]("200"), errors: writeErrors},
	"getSubscription":     {answers: answer[api.Subscription]("200"), errors: readErrors},
	"updateSubscription":  {request: typeOf[api.UpdateSubscriptionRequest](), answers: answer[api.Subscription]("200"), errors: []int{400, 401, 403, 404, 409, 500, 503}},
	"enableSubscription":  {answers: answer[api.Subscription]("200"), errors: []int{400, 401, 403, 404, 409, 500, 503}},
	"disableSubscription": {answers: answer[api.Subscription]("200"), errors: readErrors},
	"deleteSubscription":  {answers: noBody("204"), errors: readErrors},

	"getEgressPolicy":     {answers: answer[api.AppliedEgressPolicy]("200"), errors: writeErrors},
	"putEgressPolicy":     {request: typeOf[api.AppliedEgressPolicy](), answers: answer[api.AppliedEgressPolicy]("200"), errors: createErrors},
	"getAuditHistory":     {answers: answer[api.List[api.AuditEvent]]("200"), errors: writeErrors},
	"rotateSigningKey":    {answers: answer[api.RotatedSigningKey]("200"), errors: writeErrors},
	"getActiveSigningKey": {answers: answer[api.SigningKey]("200"), errors: readErrors},
	"revokeSigningKey":    {answers: answer[api.SigningKey]("200"), errors: []int{400, 401, 403, 404, 409, 500, 503}},

	"invokeWebGet":        {answers: notAPI("default"), errors: webErrors},
	"invokeWebPost":       {answers: notAPI("default"), errors: webErrors},
	"invokeWebPut":        {answers: notAPI("default"), errors: webErrors},
	"invokeWebPatch":      {answers: notAPI("default"), errors: webErrors},
	"invokeWebDelete":     {answers: notAPI("default"), errors: webErrors},
	"invokeWebPathGet":    {answers: notAPI("default"), errors: webErrors},
	"invokeWebPathPost":   {answers: notAPI("default"), errors: webErrors},
	"invokeWebPathPut":    {answers: notAPI("default"), errors: webErrors},
	"invokeWebPathPatch":  {answers: notAPI("default"), errors: webErrors},
	"invokeWebPathDelete": {answers: notAPI("default"), errors: webErrors},
}

// statuses are the statuses of op, as the document writes them.
func (op operation) statuses() []string {
	var out []string
	for status := range op.answers {
		out = append(out, status)
	}
	for _, code := range op.errors {
		out = append(out, strconv.Itoa(code))
	}
	slices.Sort(out)
	return out
}

// answerType is the type of the JSON body of the answer with status, and
// whether the table knows the status at all.
func (op operation) answerType(id, status string) (reflect.Type, bool) {
	if typ, ok := op.answers[status]; ok {
		return typ, true
	}
	code, err := strconv.Atoi(status)
	if err != nil || !slices.Contains(op.errors, code) {
		return nil, false
	}
	if id == "publishVersion" && code == 422 {
		return typeOf[api.WorkflowNonDeterministicError](), true
	}
	return typeOf[api.ErrorEnvelope](), true
}

func operationsByID(t *testing.T) map[string]openapitest.Operation {
	t.Helper()
	out := map[string]openapitest.Operation{}
	for _, o := range openapitest.Load(t).Operations() {
		id, _ := o.Op["operationId"].(string)
		out[id] = o
	}
	return out
}

func TestTheOperationIDsAreTheOnesOfV1(t *testing.T) {
	documented := operationsByID(t)
	for id, o := range documented {
		if _, ok := operations[id]; !ok {
			t.Errorf("%s has the operationId %q, which the table of operations does not have", o, id)
		}
	}
	for id := range operations {
		if _, ok := documented[id]; !ok {
			t.Errorf("the operation %s is gone from the document; within v1 an operationId stays", id)
		}
	}
}

func TestEveryOperationDocumentsTheStatusesOfItsHandler(t *testing.T) {
	for id, o := range operationsByID(t) {
		op, ok := operations[id]
		if !ok {
			continue
		}
		var documented []string
		for status := range openapitest.Load(t).Responses(o) {
			documented = append(documented, status)
		}
		slices.Sort(documented)
		if want := op.statuses(); !slices.Equal(documented, want) {
			t.Errorf("%s (%s) documents the statuses %v; its handler answers %v", id, o, documented, want)
		}
	}
}

func TestEveryAnswerHasTheTypeOfItsStatus(t *testing.T) {
	doc := openapitest.Load(t)
	for id, o := range operationsByID(t) {
		op, ok := operations[id]
		if !ok {
			continue
		}
		for status, response := range doc.Responses(o) {
			typ, known := op.answerType(id, status)
			schema, isJSON := openapitest.MediaSchema(response, "application/json")
			switch {
			case !known:
				// TestEveryOperationDocumentsTheStatusesOfItsHandler
				// reports it.
			case typ == nil && isJSON && status != "200":
				t.Errorf("%s answers %s with JSON that the table says is not of package api", id, status)
			case typ == nil:
				// Not JSON of package api, such as the document itself.
			case !isJSON:
				t.Errorf("%s answers %s without a JSON body; the table says api.%s", id, status, typ.Name())
			default:
				t.Run(id+"/"+status, func(t *testing.T) {
					openapitest.CheckNode(t, id+" "+status, schema, typ)
				})
			}
		}
	}
}

func TestEveryRequestBodyHasTheTypeOfItsOperation(t *testing.T) {
	doc := openapitest.Load(t)
	for id, o := range operationsByID(t) {
		op, ok := operations[id]
		if !ok {
			continue
		}
		body := doc.RequestBody(o)
		schema, isJSON := openapitest.MediaSchema(body, "application/json")
		switch {
		case op.request == nil && isJSON:
			t.Errorf("%s takes a JSON body that the table does not name", id)
		case op.request != nil && !isJSON:
			t.Errorf("%s takes no JSON body; the table says api.%s", id, op.request.Name())
		case op.request != nil:
			t.Run(id, func(t *testing.T) {
				openapitest.CheckNode(t, id+" request", schema, op.request)
			})
		}
	}
}
