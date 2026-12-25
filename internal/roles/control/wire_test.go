package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/activations"
	appegress "github.com/osvaldoandrade/sous/internal/app/egress"
	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/app/publish"
	appsigning "github.com/osvaldoandrade/sous/internal/app/signing"
	"github.com/osvaldoandrade/sous/internal/cadence/determinism"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// filled returns a T whose every field, nested ones included, holds a value
// that is not zero: a field the mapping forgets shows in the JSON.
func filled[T any]() T {
	var v T
	n := 0
	fill(reflect.ValueOf(&v).Elem(), &n)
	return v
}

var timeType = reflect.TypeFor[time.Time]()

func fill(v reflect.Value, n *int) {
	*n++
	switch v.Kind() {
	case reflect.Struct:
		if v.Type() == timeType {
			v.Set(reflect.ValueOf(time.UnixMilli(int64(1700000000000 + *n)).UTC()))
			return
		}
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				fill(v.Field(i), n)
			}
		}
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem(), n)
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fill(v.Index(0), n)
	case reflect.Map:
		v.Set(reflect.MakeMap(v.Type()))
		key, elem := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fill(key, n)
		fill(elem, n)
		v.SetMapIndex(key, elem)
	case reflect.Interface:
		v.Set(reflect.ValueOf("any"))
	case reflect.String:
		v.SetString("s" + strings.Repeat("x", *n%7))
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(int64(*n))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(uint64(*n))
	case reflect.Float32, reflect.Float64:
		v.SetFloat(float64(*n) / 4)
	default:
		panic("fill: no value for " + v.Type().String())
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// sameJSON requires the wire form of each record to encode to the bytes the
// record itself encodes to, which is what the handlers answered before they
// wrote the types of package api: field names, order and omitempty.
func sameJSON[D, A any](t *testing.T, of func(D) A) {
	t.Helper()
	var zero D
	for _, rec := range []D{zero, filled[D]()} {
		want, got := mustJSON(t, rec), mustJSON(t, of(rec))
		if !bytes.Equal(got, want) {
			t.Errorf("%T:\n got  %s\n want %s", rec, got, want)
		}
	}
}

// withoutGeneration is the function f without its generation, which tells
// the functions of a name apart inside Sous and which the API leaves out.
func withoutGeneration(f domain.Function) domain.Function {
	f.Generation = ""
	return f
}

func TestTheWireFormOfARecordIsItsJSON(t *testing.T) {
	for _, rec := range []domain.Function{{}, filled[domain.Function]()} {
		if got, want := mustJSON(t, functionOf(rec)), mustJSON(t, withoutGeneration(rec)); !bytes.Equal(got, want) {
			t.Errorf("domain.Function:\n got  %s\n want %s", got, want)
		}
	}
	sameJSON(t, versionOf)
	sameJSON(t, versionConfigOf)
	sameJSON(t, aliasOf)
	sameJSON(t, refOf)
	sameJSON(t, activationOf)
	sameJSON(t, triggerOf)
	sameJSON(t, scheduleOf)
	sameJSON(t, workerBindingOf)
	sameJSON(t, signingKeyOf)
	sameJSON(t, auditEventOf)
	sameJSON(t, func(r domain.FunctionResponse) *api.FunctionResponse { return functionResponseOf(&r) })
	sameJSON(t, func(e domain.InvocationError) *api.InvocationError { return invocationErrorOf(&e) })
	if functionResponseOf(nil) != nil || invocationErrorOf(nil) != nil {
		t.Error("a missing result or error is not nil on the wire")
	}
}

// The egress routes answered a struct that embedded the domain policy.
func TestTheWireFormOfTheAppliedEgressPolicyIsItsJSON(t *testing.T) {
	type before struct {
		domain.EgressPolicy
		Configured bool `json:"configured"`
	}
	for _, a := range []appegress.Applied{{}, {Policy: filled[domain.EgressPolicy](), Configured: true}} {
		want, got := mustJSON(t, before{a.Policy, a.Configured}), mustJSON(t, appliedEgressOf(a))
		if !bytes.Equal(got, want) {
			t.Errorf("got  %s\nwant %s", got, want)
		}
	}
}

// The answers the handlers built as maps keep the bytes of the maps, whose
// keys encoding/json sorts.
func TestTheAnswersThatWereMapsKeepTheirBytes(t *testing.T) {
	res := filled[domain.InvocationResult]()
	receipt := filled[functions.DraftReceipt]()
	published := filled[publish.Result]()
	view := functions.View{Function: filled[domain.Function](), Aliases: []domain.Alias{filled[domain.Alias]()}, LatestVersion: new(filled[domain.Version]())}
	logs := filled[activations.Logs]()
	for _, c := range []struct {
		name      string
		got, want any
	}{
		{"invoke result", invokeResultOf(res), map[string]any{"activation_id": res.ActivationID, "status": res.Status, "result": res.Result, "duration_ms": res.DurationMS, "error": res.Error}},
		{"empty invoke result", invokeResultOf(domain.InvocationResult{}), map[string]any{"activation_id": "", "status": "", "result": (*domain.FunctionResponse)(nil), "duration_ms": int64(0), "error": (*domain.InvocationError)(nil)}},
		{"invoke queued", api.InvokeQueued{ActivationID: "act_1", Status: api.InvokeStatusQueued}, map[string]any{"activation_id": "act_1", "status": "queued"}},
		{"draft", draftUploadedOf(receipt), map[string]any{"draft_id": receipt.DraftID, "sha256": receipt.SHA256, "size_bytes": receipt.SizeBytes, "expires_at_ms": receipt.ExpiresAtMS}},
		{"publish", versionPublishedOf(published), map[string]any{"version": published.Version, "sha256": published.SHA256, "published_at_ms": published.PublishedAtMS}},
		{"function detail", functionDetailOf(view), map[string]any{"function": withoutGeneration(view.Function), "aliases": view.Aliases, "latest_version": view.LatestVersion}},
		{"bare function detail", functionDetailOf(functions.View{}), map[string]any{"function": domain.Function{}, "aliases": []domain.Alias(nil), "latest_version": (*domain.Version)(nil)}},
		// The list of aliases is a page of a list since v1 lists page.
		{"aliases", listOf(view.Aliases, aliasOf, "next"), map[string]any{"items": view.Aliases, "next_cursor": "next"}},
		{"no aliases", listOf([]domain.Alias(nil), aliasOf, ""), map[string]any{"items": []domain.Alias{}, "next_cursor": ""}},
		{"logs", activationLogsOf(logs), map[string]any{"chunks": logs.Lines, "cursor": encodeCursor(logs.Next), "next_cursor": encodeCursor(logs.Next), "truncated": logs.Truncated}},
		{"trailer at the end of a log", api.LogTrailer{EOF: true, NextCursor: "7", Truncated: true}, map[string]any{"next_cursor": "7", "truncated": true, "eof": true}},
		// The trailer of a log that goes on, or is not complete yet, says
		// so: eof is false, not left out as it was.
		{"trailer of a log that goes on", api.LogTrailer{NextCursor: "7"}, map[string]any{"next_cursor": "7", "truncated": false, "eof": false}},
		{"deleted", api.Status{Status: api.StatusDeleted}, map[string]any{"status": "deleted"}},
	} {
		if got, want := mustJSON(t, c.got), mustJSON(t, c.want); !bytes.Equal(got, want) {
			t.Errorf("%s:\n got  %s\n want %s", c.name, got, want)
		}
	}
}

// The answer of PUT .../aliases/{alias} was a map, and is now the Alias the
// list and the read of a function answer: the same members, in the order of
// the record rather than sorted.
func TestTheAnswerOfSetAliasHasTheMembersOfTheMap(t *testing.T) {
	a := filled[domain.Alias]()
	var got, want map[string]any
	if err := json.Unmarshal(mustJSON(t, aliasOf(a)), &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(mustJSON(t, map[string]any{"alias": a.Alias, "version": a.Version, "updated_at_ms": a.UpdatedAtMS}), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestTheRefusalOfANondeterministicWorkflowKeepsItsBytes(t *testing.T) {
	violations := []determinism.Violation{filled[determinism.Violation]()}
	err := &publish.NonDeterministicError{Violations: violations}
	want := mustJSON(t, map[string]any{"error": map[string]any{
		"code": cserrors.CSWorkflowNonDeterministic, "message": err.Error(), "request_id": "req_1", "violations": violations,
	}})
	if got := mustJSON(t, nonDeterministicOf(err, api.CodeWorkflowNonDeterministic, "req_1")); !bytes.Equal(got, want) {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

func TestTheWireFormsOfTheKeysKeepTheirBytes(t *testing.T) {
	r := appsigning.Rotated{Key: filled[domain.SigningKey](), PrivateKey: []byte{1, 2}}
	want := mustJSON(t, struct {
		KID         string `json:"kid"`
		Algorithm   string `json:"algorithm"`
		PublicKey   []byte `json:"public_key"`
		PrivateKey  []byte `json:"private_key"`
		CreatedAtMS int64  `json:"created_at_ms"`
	}{r.Key.KID, r.Key.Algorithm, r.Key.PublicKey, r.PrivateKey, r.Key.CreatedAtMS})
	if got := mustJSON(t, rotatedSigningKeyOf(r)); !bytes.Equal(got, want) {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

// A request body decodes into the type of package api and maps to the same
// domain value it decoded to before, so the use cases see what they saw.
func TestARequestMapsToTheDomainValueItDecodedTo(t *testing.T) {
	cfg := filled[domain.VersionConfig]()
	roundTrip(t, cfg, versionConfigToDomain)
	roundTrip(t, filled[domain.Ref](), refToDomain)
	roundTrip(t, map[string]domain.Ref{"A": filled[domain.Ref]()}, refsToDomain)
	roundTrip(t, filled[domain.EgressPolicy](), egressPolicyToDomain)
	roundTrip(t, domain.VersionConfig{}, versionConfigToDomain)
	roundTrip(t, map[string]domain.Ref(nil), refsToDomain)
}

// roundTrip decodes the JSON of want into the type of package api, maps it
// back with toDomain, and requires want.
func roundTrip[D, A any](t *testing.T, want D, toDomain func(A) D) {
	t.Helper()
	var wire A
	dec := json.NewDecoder(bytes.NewReader(mustJSON(t, want)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&wire); err != nil {
		t.Fatalf("%T does not decode as %T: %v", want, wire, err)
	}
	if got := toDomain(wire); !reflect.DeepEqual(got, want) {
		t.Errorf("%T:\n got  %#v\n want %#v", want, got, want)
	}
}

// The error envelope of every handler is api.ErrorEnvelope.
func TestTheErrorEnvelopeIsTheOneOfPackageAPI(t *testing.T) {
	for _, err := range []error{
		cserrors.New(cserrors.CSNotFound, "function not found"),
		errors.New("dial tcp 10.0.0.1:1: refused"),
		cserrors.WithRequestID(cserrors.New(cserrors.CSRateLimited, "slow down"), "req_9"),
	} {
		for _, reqID := range []string{"req_1", ""} {
			_, body := httpx.Encode(err, reqID)
			var env api.ErrorEnvelope
			dec := json.NewDecoder(bytes.NewReader(body))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&env); err != nil {
				t.Fatalf("%s is not an api.ErrorEnvelope: %v", body, err)
			}
			if again := mustJSON(t, env); !bytes.Equal(again, body) {
				t.Errorf("api.ErrorEnvelope encodes %s as %s", body, again)
			}
		}
	}
}
