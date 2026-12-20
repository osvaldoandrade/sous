package cefasdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb/cefaspb"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

// The tables of an installation. They are separate so that access, backup and
// retention can differ, and so that nothing a function writes shares a table
// with the platform's records.
const (
	registryTable = iota
	activationsTable
	kvTable
)

var tableNames = [...]string{registryTable: "registry", activationsTable: "activations", kvTable: "kv"}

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
)

const (
	// CefasDB accepts messages of up to 4 MiB. The difference is left for
	// keys and framing.
	maxRowBytes   = 7 << 19 // 3.5 MiB
	maxBatchBytes = maxRowBytes
	maxBatchOps   = 500
	// chunkBytes is the size of the rows large content is split into.
	chunkBytes = 3 << 20
	// maxMessageBytes bounds what the client accepts from CefasDB.
	maxMessageBytes = 8 << 20

	// callAttempts is how often a call is tried when CefasDB cannot be
	// reached or does not answer in time.
	callAttempts = 4
	minBackoff   = 50 * time.Millisecond
	maxBackoff   = time.Second
)

// client speaks the part of CefasDB's gRPC API that held its guarantees when
// Sous tested release v0.9.4: reads, conditional writes of one row, and
// unconditional batches. UpdateItem and the conditions of TransactWriteItems
// lost updates under concurrency and must not be used.
type client struct {
	rpc     cefaspb.CefasClient
	conn    *grpc.ClientConn
	key     *tikti.APIKey
	prefix  string
	timeout time.Duration
	now     func() time.Time

	tablesExist atomic.Bool
	// creating is held by the caller that creates the tables.
	creating chan struct{}
}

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

func (c *client) absent() condition { return c.absentOr("", nil) }

// unchanged returns the condition that the row is still the one that was read.
func unchanged(r row) condition {
	return condition{expression: attrWrite + " = :seen", values: map[string]string{"seen": r.writeID}}
}

// expiry returns when a row written now with this lifetime expires.
func (c *client) expiry(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return c.now().Add(ttl)
}

func (c *client) table(t int) string { return c.prefix + "_" + tableNames[t] }

// put stores a row. The first result is false when cond does not hold.
//
// When a write goes unanswered, it may or may not have happened. Repeating it
// settles that: if the condition no longer holds because the earlier attempt
// succeeded, the stored row carries this write's identifier.
func (c *client) put(ctx context.Context, r row, cond condition) (bool, error) {
	writeID := uuid.NewString()
	item, err := encode(r, writeID)
	if err != nil {
		return false, err
	}
	req := &cefaspb.PutItemRequest{Table: c.table(r.key.table), Item: item, Condition: cond.expression, Binds: text(cond.values)}
	repeated, err := c.call(ctx, func(ctx context.Context) error {
		_, err := c.rpc.PutItem(ctx, req)
		return err
	})
	if !conditionFailed(err) {
		return err == nil, err
	}
	if !repeated {
		return false, nil
	}
	stored, found, err := c.getRaw(ctx, r.key)
	if err != nil {
		return false, err
	}
	return found && stored[attrWrite].GetS() == writeID, nil
}

// get reads a row. Expired rows do not exist, whether or not CefasDB has
// already removed them.
func (c *client) get(ctx context.Context, key rowKey) (row, bool, error) {
	item, found, err := c.getRaw(ctx, key)
	if err != nil || !found {
		return row{}, false, err
	}
	r := decode(key, item)
	if c.expired(r) {
		return row{}, false, nil
	}
	return r, true, nil
}

func (c *client) getRaw(ctx context.Context, key rowKey) (map[string]*cefaspb.AttributeValue, bool, error) {
	var resp *cefaspb.GetItemResponse
	_, err := c.call(ctx, func(ctx context.Context) (err error) {
		resp, err = c.rpc.GetItem(ctx, &cefaspb.GetItemRequest{
			Table: c.table(key.table), Key: keyItem(key), Consistency: cefaspb.Consistency_CONSISTENCY_STRONG,
		})
		return err
	})
	if err != nil {
		return nil, false, err
	}
	return resp.GetItem(), resp.GetFound(), nil
}

// list returns the rows of a partition with low <= sort key < high, in the
// order of their sort keys. A limit of 0 means all.
func (c *client) list(ctx context.Context, p partition, low, high string, limit int) ([]row, error) {
	var rows []row
	_, err := c.call(ctx, func(ctx context.Context) error {
		rows = nil
		// A limited query counts expired rows too, so it continues after
		// the last row until enough live ones are found.
		from := low
		for {
			stream, err := c.rpc.Query(ctx, &cefaspb.QueryRequest{
				Table: c.table(p.table), PkValue: str(p.name), SkLow: str(from), SkHigh: str(high),
				Limit: int32(limit), Consistency: cefaspb.Consistency_CONSISTENCY_STRONG,
			})
			if err != nil {
				return err
			}
			received := 0
			for {
				item, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return err
				}
				received++
				sort := item.GetAttributes()[attrSort].GetS()
				from = sort + "\x00"
				r := decode(rowKey{partition: p, sort: sort}, item.GetAttributes())
				if !c.expired(r) && (limit == 0 || len(rows) < limit) {
					rows = append(rows, r)
				}
			}
			if limit == 0 || received < limit || len(rows) >= limit {
				return nil
			}
		}
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// remove deletes rows, in one step as far as they fit one batch.
func (c *client) remove(ctx context.Context, keys ...rowKey) error {
	ops := make([]*cefaspb.BatchWriteOp, len(keys))
	for i, key := range keys {
		ops[i] = &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_DELETE, Key: keyItem(key)}
	}
	return c.batch(ctx, keys[0].table, ops)
}

// removeAll deletes rows of one table, as many in each batch as CefasDB
// takes. The batches are not one step.
func (c *client) removeAll(ctx context.Context, keys []rowKey) error {
	for len(keys) > 0 {
		n := min(len(keys), maxBatchOps)
		if err := c.remove(ctx, keys[:n]...); err != nil {
			return err
		}
		keys = keys[n:]
	}
	return nil
}

// putAll stores rows of one table without conditions, in order. Rows that fit
// one batch appear together.
func (c *client) putAll(ctx context.Context, rows []row) error {
	if len(rows) == 0 {
		return nil
	}
	writeID := uuid.NewString()
	ops := make([]*cefaspb.BatchWriteOp, 0, len(rows))
	size := 0
	for _, r := range rows {
		item, err := encode(r, writeID)
		if err != nil {
			return err
		}
		if len(ops) == maxBatchOps || size > 0 && size+r.size() > maxBatchBytes {
			if err := c.batch(ctx, rows[0].key.table, ops); err != nil {
				return err
			}
			ops, size = ops[:0:0], 0
		}
		ops = append(ops, &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: item})
		size += r.size()
	}
	return c.batch(ctx, rows[0].key.table, ops)
}

func (c *client) batch(ctx context.Context, table int, ops []*cefaspb.BatchWriteOp) error {
	_, err := c.call(ctx, func(ctx context.Context) error {
		_, err := c.rpc.BatchWriteItem(ctx, &cefaspb.BatchWriteItemRequest{Table: c.table(table), Ops: ops})
		return err
	})
	return err
}

// call runs one request, creating the tables first if this process has not
// seen them yet. repeated reports that an earlier attempt went unanswered and
// may have taken effect.
func (c *client) call(ctx context.Context, do func(context.Context) error) (repeated bool, err error) {
	if err := c.ensureTables(ctx); err != nil {
		return false, err
	}
	return c.send(ctx, do)
}

func (c *client) send(ctx context.Context, do func(context.Context) error) (repeated bool, err error) {
	backoff := minBackoff
	replaced := false
	for attempt := 1; ; {
		token, err := c.key.Token(ctx)
		if err != nil {
			return repeated, err
		}
		attemptCtx, cancel := context.WithTimeout(ctx, c.timeout)
		err = do(metadata.AppendToOutgoingContext(attemptCtx, "authorization", "Bearer "+token))
		cancel()
		if status.Code(err) == codes.Unauthenticated && !replaced && c.key.Replace(token) {
			replaced = true
			continue
		}
		if !transient(err) || attempt == callAttempts || ctx.Err() != nil {
			return repeated, err
		}
		repeated = true
		attempt++
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return repeated, err
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// ensureTables creates the tables of a new installation.
func (c *client) ensureTables(ctx context.Context) error {
	if c.tablesExist.Load() {
		return nil
	}
	select {
	case c.creating <- struct{}{}:
		defer func() { <-c.creating }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if c.tablesExist.Load() {
		return nil
	}
	for t := range tableNames {
		if err := c.ensureTable(ctx, c.table(t)); err != nil {
			return err
		}
	}
	c.tablesExist.Store(true)
	return nil
}

func (c *client) ensureTable(ctx context.Context, name string) error {
	existing, err := c.describe(ctx, name)
	if status.Code(err) == codes.NotFound {
		want := &cefaspb.TableDescriptor{Name: name, KeySchema: &cefaspb.KeySchema{Pk: attrPartition, Sk: attrSort}, TtlAttribute: attrTTL}
		_, err = c.send(ctx, func(ctx context.Context) error {
			_, err := c.rpc.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: want})
			return err
		})
		// Another service of the installation may have been faster.
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("create the table %s: %w", name, err)
		}
		existing, err = c.describe(ctx, name)
	}
	if err != nil {
		return fmt.Errorf("describe the table %s: %w", name, err)
	}
	if ks := existing.GetKeySchema(); ks.GetPk() != attrPartition || ks.GetSk() != attrSort || existing.GetTtlAttribute() != attrTTL {
		return fmt.Errorf("the table %s was not created by Sous: its keys are %q and %q and its TTL attribute is %q", name, ks.GetPk(), ks.GetSk(), existing.GetTtlAttribute())
	}
	return nil
}

func (c *client) describe(ctx context.Context, name string) (*cefaspb.TableDescriptor, error) {
	var resp *cefaspb.DescribeTableResponse
	_, err := c.send(ctx, func(ctx context.Context) (err error) {
		resp, err = c.rpc.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: name})
		return err
	})
	return resp.GetDescriptor_(), err
}

// transient reports whether the same call may succeed if repeated.
func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return true
	}
	return false
}

// conditionFailed tells a write condition that did not hold from the other
// failed preconditions, such as a node that does not lead its shard. CefasDB
// distinguishes them only in the message.
func conditionFailed(err error) bool {
	return status.Code(err) == codes.FailedPrecondition && strings.Contains(status.Convert(err).Message(), "condition failed")
}

func (c *client) expired(r row) bool { return !r.expires.IsZero() && !r.expires.After(c.now()) }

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

func (r row) size() int {
	n := len(r.key.name) + len(r.key.sort) + len(r.doc) + 256
	for name, value := range r.attrs {
		n += len(name) + len(value) + 16
	}
	return n
}

// millis formats a time so that its text order is its order in time.
func millis(t time.Time) string { return fmt.Sprintf("%015d", t.UnixMilli()) }

func str(s string) *cefaspb.AttributeValue {
	return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_S{S: s}}
}

func text(values map[string]string) map[string]*cefaspb.AttributeValue {
	out := make(map[string]*cefaspb.AttributeValue, len(values))
	for k, v := range values {
		out[k] = str(v)
	}
	return out
}

func keyItem(key rowKey) map[string]*cefaspb.AttributeValue {
	return map[string]*cefaspb.AttributeValue{attrPartition: str(key.name), attrSort: str(key.sort)}
}
