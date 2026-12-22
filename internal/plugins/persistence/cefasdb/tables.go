package cefasdb

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb/cefaspb"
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

// table returns the name of a table of this installation.
func (c *client) table(t int) string { return c.prefix + "_" + tableNames[t] }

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

// ensureTable creates a table that does not exist, and checks that one that
// does has the keys and the TTL attribute Sous writes.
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

// describe reads the descriptor of a table.
func (c *client) describe(ctx context.Context, name string) (*cefaspb.TableDescriptor, error) {
	var resp *cefaspb.DescribeTableResponse
	_, err := c.send(ctx, func(ctx context.Context) (err error) {
		resp, err = c.rpc.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: name})
		return err
	})
	return resp.GetDescriptor_(), err
}
