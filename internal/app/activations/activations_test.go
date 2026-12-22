package activations

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

type store struct {
	records  map[string]domain.Activation
	children map[string][]string
	lines    []string
	asked    [2]int64
}

func (s *store) GetActivation(_ context.Context, _, id string) (domain.Activation, error) {
	rec, ok := s.records[id]
	if !ok {
		return domain.Activation{}, domain.NotFound("activation")
	}
	return rec, nil
}

func (s *store) ListLogs(_ context.Context, _, _ string, offset, limit int64) (LogPage, error) {
	s.asked = [2]int64{offset, limit}
	end := min(int64(len(s.lines)), offset+limit)
	return LogPage{Lines: s.lines[offset:end], Next: end}, nil
}

func (s *store) GetActivationChildren(_ context.Context, _, parent string) ([]string, error) {
	return s.children[parent], nil
}

func TestAPageOfALog(t *testing.T) {
	for asked, want := range map[int64]int64{0: DefaultLogLimit, -1: DefaultLogLimit, 7: 7, MaxLogLimit: MaxLogLimit, MaxLogLimit + 1: DefaultLogLimit} {
		if got := LogLimit(asked); got != want {
			t.Errorf("LogLimit(%d) = %d, want %d", asked, got, want)
		}
	}
	s := &store{lines: []string{"a", "b", "c"}}
	page, err := New(s).Logs(context.Background(), "t", "a1", 1, 2)
	if err != nil || len(page.Lines) != 2 || page.Next != 3 || !page.More || s.asked != [2]int64{1, 2} {
		t.Fatalf("a full page = %+v, %v; asked %v", page, err, s.asked)
	}
	if last, _ := New(s).Logs(context.Background(), "t", "a1", 3, 2); last.More || len(last.Lines) != 0 {
		t.Fatalf("the page after the last line = %+v", last)
	}
}

// The tree stops at its depth cap, says so only where it left children out,
// and shows an activation that comes up twice once.
func TestTheTreeOfAnActivation(t *testing.T) {
	s := &store{records: map[string]domain.Activation{}, children: map[string][]string{}}
	parent := "n0"
	s.records[parent] = domain.Activation{ActivationID: parent}
	for i := 1; i <= MaxTreeDepth; i++ {
		id := fmt.Sprintf("n%d", i)
		s.records[id] = domain.Activation{ActivationID: id, ParentActivationID: parent}
		s.children[parent] = []string{id, "n0"}
		parent = id
	}
	tree, err := New(s).Tree(context.Background(), "t", "n0")
	if err != nil || tree.Truncated {
		t.Fatalf("a chain as deep as the cap: truncated %v, %v", tree.Truncated, err)
	}
	depth := 0
	for node := tree.Root; len(node.Children) > 0; node = node.Children[0] {
		if len(node.Children) != 1 {
			t.Fatalf("%s has %d children", node.ActivationID, len(node.Children))
		}
		depth++
	}
	if depth != MaxTreeDepth {
		t.Fatalf("depth %d", depth)
	}
	s.children[parent] = []string{"gone"}
	if tree, _ := New(s).Tree(context.Background(), "t", "n0"); !tree.Truncated {
		t.Fatal("a tree deeper than the cap is not marked")
	}
	var csErr *cserrors.CSError
	if _, err := New(s).Tree(context.Background(), "t", ""); !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationFailed {
		t.Fatalf("a tree of no activation: %v", err)
	}
	if _, err := New(s).Tree(context.Background(), "t", "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("a tree of a missing activation: %v", err)
	}
}
