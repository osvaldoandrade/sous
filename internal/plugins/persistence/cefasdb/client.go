package cefasdb

import (
	"context"
	"errors"
	"io"
	"math"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb/cefaspb"
	"github.com/osvaldoandrade/sous/internal/tikti"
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

	// strong reads see every write that was answered: CefasDB answers them
	// from the leader of the row. eventual reads may be answered by a
	// replica that lags behind, which suits rows that never change once
	// written: such a replica has them as they are, or not yet.
	strong   = cefaspb.Consistency_CONSISTENCY_STRONG
	eventual = cefaspb.Consistency_CONSISTENCY_EVENTUAL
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

// newClient returns a client of the tables under prefix that reaches CefasDB
// through conn with tokens of the installation's credential.
func newClient(conn *grpc.ClientConn, tokenURL, credential, prefix string, timeout time.Duration) *client {
	return &client{
		rpc:  cefaspb.NewCefasClient(conn),
		conn: conn,
		key: &tikti.APIKey{
			TokenURL:   tokenURL,
			Client:     tikti.NewHTTPClient(2),
			Now:        time.Now,
			Credential: func(context.Context) (string, error) { return credential, nil },
		},
		prefix:   prefix,
		timeout:  timeout,
		now:      time.Now,
		creating: make(chan struct{}, 1),
	}
}

// put stores a row. The first result is false when cond does not hold.
func (c *client) put(ctx context.Context, r row, cond condition) (bool, error) {
	_, written, err := c.putAs(ctx, r, cond)
	return written, err
}

// putAs is put that also returns the row as it stored it: with the
// identifier of its write, on which a later write can be conditioned
// (unchanged). It returns no row when it stored none.
//
// When a write goes unanswered, it may or may not have happened. Repeating it
// settles that: if the condition no longer holds because the earlier attempt
// succeeded, the stored row carries this write's identifier.
func (c *client) putAs(ctx context.Context, r row, cond condition) (row, bool, error) {
	r.writeID = uuid.NewString()
	item, err := encode(r, r.writeID)
	if err != nil {
		return row{}, false, err
	}
	req := &cefaspb.PutItemRequest{Table: c.table(r.key.table), Item: item, Condition: cond.expression, Binds: text(cond.values)}
	repeated, err := c.call(ctx, func(ctx context.Context) error {
		_, err := c.rpc.PutItem(ctx, req)
		return err
	})
	if !conditionFailed(err) {
		if err != nil {
			return row{}, false, err
		}
		return r, true, nil
	}
	if !repeated {
		return row{}, false, nil
	}
	stored, found, err := c.getRaw(ctx, r.key, strong)
	if err != nil || !found || stored[attrWrite].GetS() != r.writeID {
		return row{}, false, err
	}
	return r, true, nil
}

// get reads a row. Expired rows do not exist, whether or not CefasDB has
// already removed them.
func (c *client) get(ctx context.Context, key rowKey) (row, bool, error) {
	return c.getAt(ctx, key, strong)
}

// getAt is get with the consistency of the read.
func (c *client) getAt(ctx context.Context, key rowKey, consistency cefaspb.Consistency) (row, bool, error) {
	item, found, err := c.getRaw(ctx, key, consistency)
	if err != nil || !found {
		return row{}, false, err
	}
	r := decode(key, item)
	if c.expired(r) {
		return row{}, false, nil
	}
	return r, true, nil
}

// getRaw reads the attributes stored under key, expired or not.
func (c *client) getRaw(ctx context.Context, key rowKey, consistency cefaspb.Consistency) (map[string]*cefaspb.AttributeValue, bool, error) {
	var resp *cefaspb.GetItemResponse
	_, err := c.call(ctx, func(ctx context.Context) (err error) {
		resp, err = c.rpc.GetItem(ctx, &cefaspb.GetItemRequest{
			Table: c.table(key.table), Key: keyItem(key), Consistency: consistency,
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
	return c.listAt(ctx, p, low, high, limit, strong)
}

// listAt is list with the consistency of the read.
func (c *client) listAt(ctx context.Context, p partition, low, high string, limit int, consistency cefaspb.Consistency) ([]row, error) {
	var rows []row
	_, err := c.call(ctx, func(ctx context.Context) (err error) {
		rows, err = c.query(ctx, p, low, high, limit, consistency)
		return err
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// query is one attempt of list. A limited query counts expired rows too, so
// it continues after the last row until enough live ones are found.
func (c *client) query(ctx context.Context, p partition, low, high string, limit int, consistency cefaspb.Consistency) ([]row, error) {
	var rows []row
	from := low
	for {
		stream, err := c.rpc.Query(ctx, &cefaspb.QueryRequest{
			Table: c.table(p.table), PkValue: str(p.name), SkLow: str(from), SkHigh: str(high),
			Limit: queryLimit(limit), Consistency: consistency,
		})
		if err != nil {
			return nil, err
		}
		received := 0
		for {
			item, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, err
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
			return rows, nil
		}
	}
}

// queryLimit is limit as a query carries it. A limit beyond what the field
// holds asks for as many rows as it can, and list asks again for the rest.
func queryLimit(limit int) int32 {
	return int32(min(max(limit, math.MinInt32), math.MaxInt32))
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
	return c.putGroups(ctx, rows)
}

// putGroups stores groups of rows of one table without conditions, in order
// and in as few batches as they fit. A group that fits one batch is never
// split between two, so its rows appear together; a larger one is split as
// it must be.
func (c *client) putGroups(ctx context.Context, groups ...[]row) error {
	b := pending{writeID: uuid.NewString()}
	for _, group := range groups {
		if ops, size := len(group), rowsSize(group); ops <= maxBatchOps && size <= maxBatchBytes && !b.fits(ops, size) {
			if err := c.flush(ctx, &b); err != nil {
				return err
			}
		}
		for _, r := range group {
			item, err := encode(r, b.writeID)
			if err != nil {
				return err
			}
			if !b.fits(1, r.size()) {
				if err := c.flush(ctx, &b); err != nil {
					return err
				}
			}
			b.add(r, item)
		}
	}
	return c.flush(ctx, &b)
}

// pending is a batch of puts that is being filled.
type pending struct {
	writeID string
	table   int
	ops     []*cefaspb.BatchWriteOp
	size    int
}

// fits reports whether ops more rows of size bytes fit the batch. An empty
// batch takes one row of any size that CefasDB stores.
func (b *pending) fits(ops, size int) bool {
	return len(b.ops)+ops <= maxBatchOps && (len(b.ops) == 0 || b.size+size <= maxBatchBytes)
}

// add puts r, encoded as item, into the batch.
func (b *pending) add(r row, item map[string]*cefaspb.AttributeValue) {
	b.table = r.key.table
	b.ops = append(b.ops, &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: item})
	b.size += r.size()
}

// flush sends the batch, if it holds anything, and empties it.
func (c *client) flush(ctx context.Context, b *pending) error {
	if len(b.ops) == 0 {
		return nil
	}
	err := c.batch(ctx, b.table, b.ops)
	b.ops, b.size = nil, 0
	return err
}

// rowsSize is the estimated size of rows in a message to CefasDB.
func rowsSize(rows []row) int {
	n := 0
	for _, r := range rows {
		n += r.size()
	}
	return n
}

// batch sends one unconditional batch of writes to a table.
func (c *client) batch(ctx context.Context, table int, ops []*cefaspb.BatchWriteOp) error {
	_, err := c.call(ctx, func(ctx context.Context) error {
		_, err := c.rpc.BatchWriteItem(ctx, &cefaspb.BatchWriteItemRequest{Table: c.table(table), Ops: ops})
		return err
	})
	return err
}
