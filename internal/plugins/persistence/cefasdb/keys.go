package cefasdb

import (
	"fmt"
	"strings"
)

// CefasDB stores a row under its table, a 64-bit hash of the partition key and
// the sort key. The hash is xxhash64, for which anyone can construct
// collisions, so two partition keys that Sous considers different can name the
// same partition. Were the tenant only in the partition key, a tenant could
// choose function names that overwrite another tenant's versions.
//
// Every sort key therefore starts with the complete name of its partition. Rows
// of colliding partitions then differ in their sort keys, and a query, which
// is always bounded by that name, cannot return them.

// separator ends the partition name inside a sort key. Names never contain it,
// because escape encodes it.
const separator = "|"

// partition is a group of rows that are read together.
type partition struct {
	table int
	name  string
}

// rowKey is the position of one row.
type rowKey struct {
	partition
	sort string
}

// newPartition names a partition by its kind and the identity it belongs to.
func newPartition(table int, kind string, identity ...string) partition {
	return partition{table: table, name: join(append([]string{kind}, identity...)...)}
}

// row returns the key of a row of the partition.
func (p partition) row(parts ...string) rowKey {
	return rowKey{partition: p, sort: p.name + separator + join(parts...)}
}

// under returns the range of the rows whose names start with parts and have
// at least one part more.
func (p partition) under(parts ...string) (low, high string) {
	low = p.name + separator
	if len(parts) > 0 {
		low += join(parts...) + "/"
	}
	return low, after(low)
}

// after returns the smallest string above every string that starts with
// prefix. The prefix ends with one of the ASCII separators.
func after(prefix string) string {
	return prefix[:len(prefix)-1] + string(prefix[len(prefix)-1]+1)
}

func join(parts ...string) string {
	escaped := make([]string, len(parts))
	for i, part := range parts {
		escaped[i] = escape(part)
	}
	return strings.Join(escaped, "/")
}

// escape encodes the separators and everything outside printable ASCII, so
// that different parts never join to the same name and any byte sequence, such
// as a key chosen by a function, is a valid string for CefasDB.
func escape(part string) string {
	var b strings.Builder
	for i := 0; i < len(part); i++ {
		c := part[i]
		if c <= ' ' || c >= 0x7f || c == '%' || c == '/' || c == '|' {
			fmt.Fprintf(&b, "%%%02X", c)
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

// number formats a counter so that its text order is its numeric order, which
// is how CefasDB compares keys and conditions.
func number(n int64) string { return fmt.Sprintf("%020d", n) }

func functionPartition(tenant, namespace, function string) partition {
	return newPartition(registryTable, "function", tenant, namespace, function)
}

func tenantPartition(tenant string) partition {
	return newPartition(registryTable, "tenant", tenant)
}

func auditPartition(tenant string) partition {
	return newPartition(registryTable, "audit", tenant)
}

func activationPartition(tenant, activationID string) partition {
	return newPartition(activationsTable, "activation", tenant, activationID)
}

// functionIndex lists the functions of a tenant, a row namespace/name each
// that holds a copy of the function's record.
func functionIndex(tenant string) partition {
	return newPartition(registryTable, "functions", tenant)
}

// activationIndex lists the finished activations of a tenant, newest first,
// and functionActivations those of one function.
func activationIndex(tenant string) partition {
	return newPartition(activationsTable, "activations", tenant)
}

func functionActivations(tenant, namespace, function string) partition {
	return newPartition(activationsTable, "function-activations", tenant, namespace, function)
}

func kvKey(tenant, key string) rowKey {
	return newPartition(kvTable, "kv", tenant).row(key)
}

// The records of these partitions are listed across tenants by the service
// that runs them.
var (
	schedules        = newPartition(registryTable, "schedules")
	scheduleInflight = newPartition(registryTable, "schedule-inflight")
	workerBindings   = newPartition(registryTable, "worker-bindings")
	subscriptions    = newPartition(registryTable, "subscriptions")
	// subscriptionTopics holds, for a topic of a tenant, the subscription
	// that consumes it.
	subscriptionTopics = newPartition(registryTable, "subscription-topics")
	leases             = newPartition(registryTable, "leases")
)
