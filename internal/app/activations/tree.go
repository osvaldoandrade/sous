package activations

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A tree goes MaxTreeDepth levels deep below its root, and holds at most
// MaxTreeNodes activations. The caps bound the work of one request whatever
// the activations did: a loop of agents, a cycle, a fan-out by accident.
const (
	MaxTreeDepth = 10
	MaxTreeNodes = 1000
)

// Node is an activation in a tree: who it is, where it hangs, what ran and
// how it ended, and the activations it started.
type Node struct {
	ActivationID       string
	ParentActivationID string
	RootActivationID   string
	Function           string
	Version            int64
	TriggerType        string
	Status             string
	StartMS            int64
	DurationMS         int64
	Children           []*Node
}

// Tree is the tree of an activation and the activations it started, oldest
// first. Truncated says that a cap cut it.
type Tree struct {
	Root      *Node
	Truncated bool
}

// Tree walks, breadth first, the activations that an activation started,
// and theirs, within the caps. An activation that comes up twice is shown
// once. A child whose record expired or cannot be read stays in the tree,
// with nothing but its place, so that the shape of the tree is true.
func (s *Service) Tree(ctx context.Context, tenant, rootID string) (Tree, error) {
	if rootID == "" {
		return Tree{}, cserrors.New(cserrors.CSValidationFailed, "activation_id required")
	}
	rec, err := s.store.GetActivation(ctx, tenant, rootID)
	if err != nil {
		return Tree{}, err
	}
	w := walk{store: s.store, tenant: tenant, root: nodeOf(rec)}
	w.visited = map[string]struct{}{w.root.ActivationID: {}}
	if err := w.run(ctx); err != nil {
		return Tree{}, err
	}
	return Tree{Root: w.root, Truncated: w.truncated}, nil
}

// walk is a breadth-first walk of a tree.
type walk struct {
	store     Store
	tenant    string
	root      *Node
	visited   map[string]struct{}
	truncated bool
}

type frame struct {
	node  *Node
	depth int
}

func (w *walk) run(ctx context.Context) error {
	nodes := 1
	queue := []frame{{node: w.root}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		children, err := w.store.GetActivationChildren(ctx, w.tenant, cur.node.ActivationID)
		if err != nil {
			return err
		}
		// The depth cap cuts the tree only where there are children not
		// followed: a leaf at the cap is no cut.
		if cur.depth >= MaxTreeDepth {
			w.truncated = w.truncated || len(children) > 0
			continue
		}
		for _, childID := range children {
			if _, seen := w.visited[childID]; seen {
				continue
			}
			if nodes >= MaxTreeNodes {
				w.truncated = true
				break
			}
			w.visited[childID] = struct{}{}
			child := w.child(ctx, cur.node, childID)
			cur.node.Children = append(cur.node.Children, child)
			nodes++
			queue = append(queue, frame{node: child, depth: cur.depth + 1})
		}
	}
	return nil
}

// child returns the node of a child of parent, or only its place when its
// record cannot be read.
func (w *walk) child(ctx context.Context, parent *Node, childID string) *Node {
	rec, err := w.store.GetActivation(ctx, w.tenant, childID)
	if err != nil {
		return &Node{ActivationID: childID, ParentActivationID: parent.ActivationID}
	}
	return nodeOf(rec)
}

func nodeOf(rec domain.Activation) *Node {
	return &Node{
		ActivationID:       rec.ActivationID,
		ParentActivationID: rec.ParentActivationID,
		RootActivationID:   rec.RootActivationID,
		Function:           rec.Function,
		Version:            rec.ResolvedVersion,
		TriggerType:        rec.Trigger.Type,
		Status:             rec.Status,
		StartMS:            rec.StartMS,
		DurationMS:         rec.DurationMS,
	}
}
