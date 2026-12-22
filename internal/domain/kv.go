package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"reflect"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// MaxKVInteger is the largest integer a counter of kv.incr holds, and its
// negative the smallest: the largest whole number a JavaScript number holds
// exactly, 2^53-1, so that every runtime reads a counter as it is.
const MaxKVInteger = 1<<53 - 1

// The causes of the failures of the calls on keys. Code tests for them with
// errors.Is.
var (
	// ErrKVNotInteger: kv.incr found a value that is not a JSON integer.
	ErrKVNotInteger = errors.New("the value of the key is not an integer")
	// ErrKVRange: an integer of kv.incr is beyond MaxKVInteger either way.
	ErrKVRange = errors.New("the integer is beyond the range of a counter")
	// ErrKVConflict: a conditional write gave up because the key kept
	// changing under it.
	ErrKVConflict = errors.New("the key kept changing while it was written")
	// ErrKVCondition: a conditional set names no condition, or two.
	ErrKVCondition = errors.New("a conditional set writes if the key is absent or if it equals a value, one of the two")
)

// KVIncrement returns what a key holds once delta is added to current, the
// JSON text stored under it, or to 0 when it has none (found is false). It
// fails with CS_VALIDATION_FAILED, caused by ErrKVNotInteger when current is
// not a JSON integer, and by ErrKVRange when an integer is beyond
// MaxKVInteger either way.
func KVIncrement(current string, found bool, delta int64) (int64, error) {
	if delta > MaxKVInteger || delta < -MaxKVInteger {
		return 0, kvInvalid(ErrKVRange)
	}
	var n int64
	if found {
		parsed, err := kvInteger(current)
		if err != nil {
			return 0, kvInvalid(err)
		}
		n = parsed
	}
	// Both are within 2^53, so the sum does not overflow.
	sum := n + delta
	if sum > MaxKVInteger || sum < -MaxKVInteger {
		return 0, kvInvalid(ErrKVRange)
	}
	return sum, nil
}

// kvInteger reads the JSON integer text holds.
func kvInteger(text string) (int64, error) {
	dec := json.NewDecoder(bytes.NewReader([]byte(text)))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil || dec.More() {
		return 0, ErrKVNotInteger
	}
	number, ok := v.(json.Number)
	if !ok {
		return 0, ErrKVNotInteger
	}
	n, err := number.Int64()
	if err != nil {
		return 0, ErrKVNotInteger
	}
	if n > MaxKVInteger || n < -MaxKVInteger {
		return 0, ErrKVRange
	}
	return n, nil
}

func kvInvalid(err error) error {
	return cserrors.Wrap(cserrors.CSValidationFailed, "kv", err)
}

// KVConflict is the error of a conditional write that gave up because the
// key kept changing under it. Making the call again may succeed.
func KVConflict() error {
	return cserrors.Wrap(cserrors.CSStorageCASFailed, "kv", ErrKVConflict)
}

// KVCondition is when a conditional set (kv.setIf) writes: when the key has
// no value, or when its value is Equals. One of the two.
type KVCondition struct {
	// Absent writes only when the key has no value, or it expired.
	Absent bool `json:"absent,omitempty"`
	// Equals writes only when the value of the key is this one, JSON text
	// compared as JSON (SameKVValue).
	Equals *string `json:"equals,omitempty"`
}

// Validate reports whether c names exactly one condition. A failure is
// CS_VALIDATION_FAILED, caused by ErrKVCondition.
func (c KVCondition) Validate() error {
	if c.Absent == (c.Equals != nil) {
		return kvInvalid(ErrKVCondition)
	}
	return nil
}

// Holds reports whether a key that holds current, when found, meets c.
func (c KVCondition) Holds(current string, found bool) bool {
	if c.Absent {
		return !found
	}
	return found && c.Equals != nil && SameKVValue(current, *c.Equals)
}

// SameKVValue reports whether two stored values are the same. Values are
// JSON text, written by any runtime, so they are compared as JSON: the order
// of the keys of an object, the spaces and the way a number is written do
// not matter. Text that is not JSON is compared as it is.
func SameKVValue(a, b string) bool {
	if a == b {
		return true
	}
	va, okA := decodeKVValue(a)
	vb, okB := decodeKVValue(b)
	if !okA || !okB {
		return false
	}
	return reflect.DeepEqual(va, vb)
}

// decodeKVValue decodes text as one JSON value, with its numbers as int64
// when they are whole numbers that fit and float64 otherwise, so that one
// number written two ways decodes to one value.
func decodeKVValue(text string) (any, bool) {
	dec := json.NewDecoder(bytes.NewReader([]byte(text)))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil || dec.More() {
		return nil, false
	}
	return normalizeNumbers(v), true
}

func normalizeNumbers(v any) any {
	switch t := v.(type) {
	case json.Number:
		if n, err := t.Int64(); err == nil {
			return n
		}
		f, err := t.Float64()
		if err != nil {
			return t.String()
		}
		if f == math.Trunc(f) && math.Abs(f) < 1<<63 {
			return int64(f)
		}
		return f
	case map[string]any:
		for k, item := range t {
			t[k] = normalizeNumbers(item)
		}
	case []any:
		for i, item := range t {
			t[i] = normalizeNumbers(item)
		}
	}
	return v
}
