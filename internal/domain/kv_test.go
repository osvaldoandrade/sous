package domain

import (
	"errors"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

func TestKVIncrement(t *testing.T) {
	for _, tc := range []struct {
		name    string
		current string
		found   bool
		delta   int64
		want    int64
		cause   error
	}{
		{"a key without a value", "", false, 1, 1, nil},
		{"a counter", "41", true, 1, 42, nil},
		{"down", "5", true, -7, -2, nil},
		{"spaces around", " 7\n", true, 3, 10, nil},
		{"zero adds nothing", "9", true, 0, 9, nil},
		{"up to the largest", "9007199254740990", true, 1, MaxKVInteger, nil},
		{"past the largest", "9007199254740991", true, 1, 0, ErrKVRange},
		{"past the smallest", "-9007199254740991", true, -1, 0, ErrKVRange},
		{"a delta too large", "0", true, MaxKVInteger + 1, 0, ErrKVRange},
		{"a stored integer too large", "9007199254740992", true, 0, 0, ErrKVRange},
		{"a fraction", "1.5", true, 1, 0, ErrKVNotInteger},
		{"an exponent", "1e3", true, 1, 0, ErrKVNotInteger},
		{"a string", `"1"`, true, 1, 0, ErrKVNotInteger},
		{"an object", `{"n":1}`, true, 1, 0, ErrKVNotInteger},
		{"text", "one", true, 1, 0, ErrKVNotInteger},
		{"two values", "1 2", true, 1, 0, ErrKVNotInteger},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := KVIncrement(tc.current, tc.found, tc.delta)
			if tc.cause == nil {
				if err != nil || got != tc.want {
					t.Fatalf("got %d, %v; want %d", got, err, tc.want)
				}
				return
			}
			var coded *cserrors.CSError
			if !errors.Is(err, tc.cause) || !errors.As(err, &coded) || coded.Code != cserrors.CSValidationFailed {
				t.Fatalf("got %d, %v; want %v as CS_VALIDATION_FAILED", got, err, tc.cause)
			}
		})
	}
}

func TestKVCondition(t *testing.T) {
	v := func(s string) *string { return &s }
	for _, invalid := range []KVCondition{{}, {Absent: true, Equals: v("1")}} {
		if err := invalid.Validate(); !errors.Is(err, ErrKVCondition) {
			t.Errorf("%+v: %v", invalid, err)
		}
	}
	for _, tc := range []struct {
		cond    KVCondition
		current string
		found   bool
		want    bool
	}{
		{KVCondition{Absent: true}, "", false, true},
		{KVCondition{Absent: true}, "1", true, false},
		{KVCondition{Equals: v("1")}, "", false, false},
		{KVCondition{Equals: v("1")}, "1", true, true},
		{KVCondition{Equals: v("1")}, "2", true, false},
		{KVCondition{Equals: v(`{"a":1,"b":[1,2]}`)}, `{ "b": [1, 2], "a": 1.0 }`, true, true},
		{KVCondition{Equals: v(`"x"`)}, `"x"`, true, true},
		{KVCondition{Equals: v("null")}, "null", true, true},
	} {
		if err := tc.cond.Validate(); err != nil {
			t.Fatal(err)
		}
		if got := tc.cond.Holds(tc.current, tc.found); got != tc.want {
			t.Errorf("%+v of %q (found %v) = %v", tc.cond, tc.current, tc.found, got)
		}
	}
}

func TestSameKVValue(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{`{"a":1,"b":2}`, `{"b":2,"a":1}`, true},
		{`{"a":1}`, `{"a": 1 }`, true},
		{`1`, `1.0`, true},
		{`1e2`, `100`, true},
		{`1.5`, `1.50`, true},
		{`9007199254740993`, `9007199254740992`, false},
		{`[1,2]`, `[2,1]`, false},
		{`"a"`, `a`, false},
		{`not json`, `not json`, true},
		{`not json`, `not  json`, false},
		{`{"a":1}`, `{"a":1,"b":null}`, false},
	} {
		if got := SameKVValue(tc.a, tc.b); got != tc.want {
			t.Errorf("SameKVValue(%q, %q) = %v", tc.a, tc.b, got)
		}
	}
}

func FuzzSameKVValue(f *testing.F) {
	f.Add(`{"a":[1,2.5,"x",null,true]}`, `{"a":[1,2.50,"x",null,true]}`)
	f.Add("1e400", "1")
	f.Fuzz(func(t *testing.T, a, b string) {
		if SameKVValue(a, b) != SameKVValue(b, a) {
			t.Fatalf("not symmetric for %q and %q", a, b)
		}
		if !SameKVValue(a, a) {
			t.Fatalf("%q is not the same as itself", a)
		}
	})
}
