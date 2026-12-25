package cefasdb

import (
	"fmt"
	"strconv"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb/cefaspb"
)

// Attributes of a row besides its keys.
const (
	attrPartition = "pk"
	attrSort      = "sk"
	attrDoc       = "doc"
	// attrWrite identifies the write that produced the row.
	attrWrite = "wid"
	// attrExpires is when the row stops existing for Sous, in milliseconds.
	attrExpires = "exp"
	// attrTTL is the same in seconds, when CefasDB may delete the row.
	attrTTL = "ttl"
	// attrStaged marks a row that a write staged and has not confirmed yet.
	attrStaged = "staged"
)

// stagedMark is what attrStaged holds on a staged row.
const stagedMark = "1"

// row is a record. expires is zero for rows that stay until deleted.
type row struct {
	key     rowKey
	doc     []byte
	attrs   map[string]string
	expires time.Time
	// writeID is set on rows that were read. It changes with every write, so
	// a condition on it detects that a row changed in between.
	writeID string
}

// condition is checked by CefasDB against the stored row in the same step as
// the write. Values are compared as text.
type condition struct {
	expression string
	values     map[string]string
}

// absentOr returns the condition that no live row is stored under the key, or
// that the stored one matches expression.
func (c *client) absentOr(expression string, values map[string]string) condition {
	cond := condition{expression: "attribute_not_exists(pk) OR exp <= :now", values: map[string]string{"now": millis(c.now())}}
	if expression != "" {
		cond.expression += " OR " + expression
		for k, v := range values {
			cond.values[k] = v
		}
	}
	return cond
}

// absent returns the condition that no live row is stored under the key.
func (c *client) absent() condition { return c.absentOr("", nil) }

// unchanged returns the condition that the row is still the one that was read.
func unchanged(r row) condition {
	return condition{expression: attrWrite + " = :seen", values: map[string]string{"seen": r.writeID}}
}

// staged reports whether a write staged the row and has not confirmed it
// yet. It is not a record yet: reads and lists take it for absent.
func (r row) staged() bool { return r.attrs[attrStaged] != "" }

// expiry returns when a row written now with this lifetime expires.
func (c *client) expiry(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return c.now().Add(ttl)
}

// expired reports whether a row no longer exists for Sous.
func (c *client) expired(r row) bool { return !r.expires.IsZero() && !r.expires.After(c.now()) }

// encode returns the attributes that store a row, written by writeID.
func encode(r row, writeID string) (map[string]*cefaspb.AttributeValue, error) {
	if size := r.size(); size > maxRowBytes {
		return nil, cserrors.New(cserrors.CSStorageWriteFailed, fmt.Sprintf("a record of %d bytes exceeds the %d that CefasDB can store", size, maxRowBytes))
	}
	item := keyItem(r.key)
	for name, value := range r.attrs {
		item[name] = str(value)
	}
	item[attrWrite] = str(writeID)
	item[attrDoc] = &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_B{B: r.doc}}
	if !r.expires.IsZero() {
		item[attrExpires] = str(millis(r.expires))
		// Rounded up, so that CefasDB never removes a row that still exists
		// for Sous.
		item[attrTTL] = &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_N{N: strconv.FormatInt(r.expires.Unix()+1, 10)}}
	}
	return item, nil
}

// decode returns the row stored under key as the attributes item.
func decode(key rowKey, item map[string]*cefaspb.AttributeValue) row {
	r := row{key: key, doc: item[attrDoc].GetB(), attrs: map[string]string{}, writeID: item[attrWrite].GetS()}
	for name, value := range item {
		switch name {
		case attrPartition, attrSort, attrDoc, attrWrite, attrTTL:
		case attrExpires:
			if ms, err := strconv.ParseInt(value.GetS(), 10, 64); err == nil {
				r.expires = time.UnixMilli(ms)
			}
		default:
			r.attrs[name] = value.GetS()
		}
	}
	return r
}

// size estimates the bytes a row takes in a message to CefasDB.
func (r row) size() int {
	n := len(r.key.name) + len(r.key.sort) + len(r.doc) + 256
	for name, value := range r.attrs {
		n += len(name) + len(value) + 16
	}
	return n
}

// millis formats a time so that its text order is its order in time.
func millis(t time.Time) string { return fmt.Sprintf("%015d", t.UnixMilli()) }

// str returns s as a string attribute.
func str(s string) *cefaspb.AttributeValue {
	return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_S{S: s}}
}

// text returns values as string attributes.
func text(values map[string]string) map[string]*cefaspb.AttributeValue {
	out := make(map[string]*cefaspb.AttributeValue, len(values))
	for k, v := range values {
		out[k] = str(v)
	}
	return out
}

// keyItem returns the key attributes of a row.
func keyItem(key rowKey) map[string]*cefaspb.AttributeValue {
	return map[string]*cefaspb.AttributeValue{attrPartition: str(key.name), attrSort: str(key.sort)}
}
