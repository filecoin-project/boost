package server

import (
	"errors"
	"fmt"

	"github.com/ipld/go-ipld-prime"
	"github.com/ipld/go-ipld-prime/traversal/selector"
)

// maxSelectorStateBudget bounds the worst-case number of selector states
// retained while traversing a request. A recursive selector whose sequence
// contains e ExploreRecursiveEdge clauses and has depth limit d expands to
// about e^d selector states, so e.g. a two-edge selector is capped at depth 16.
const maxSelectorStateBudget = 1 << 16

var errSelectorTooComplex = errors.New("selector exceeds retrieval complexity budget")

// validateSelectorComplexity rejects selector specs whose recursive expansion
// can generate unbounded or excessive provider-side selector state. Boost
// authorizes retrieval requests by byte-comparing the selector with the one
// in the proposal, which proves commitment but not safety: a small selector
// with duplicated ExploreUnion recursive edges doubles retained selector
// state at every real DAG link, and neither the link counter nor the response
// allocator meters that state.
func validateSelectorComplexity(node ipld.Node) error {
	_, err := selectorRecursiveEdges(node)
	return err
}

// selectorRecursiveEdges returns the number of ExploreRecursiveEdge clauses
// that an enclosing ExploreRecursive would substitute at each recursion step.
// The count saturates at maxSelectorStateBudget+1 so pathological selector
// specs cannot overflow it.
func selectorRecursiveEdges(node ipld.Node) (int64, error) {
	if node.Kind() != ipld.Kind_Map || node.Length() != 1 {
		return 0, fmt.Errorf("invalid selector: selector is a keyed union and must be a single-entry map")
	}
	kn, body, err := node.MapIterator().Next()
	if err != nil {
		return 0, err
	}
	key, err := kn.AsString()
	if err != nil {
		return 0, err
	}

	switch key {
	case selector.SelectorKey_Matcher:
		return 0, nil

	case selector.SelectorKey_ExploreRecursiveEdge:
		return 1, nil

	case selector.SelectorKey_ExploreAll, selector.SelectorKey_ExploreIndex,
		selector.SelectorKey_ExploreRange, selector.SelectorKey_ExploreInterpretAs:
		if body.Kind() != ipld.Kind_Map {
			return 0, fmt.Errorf("invalid selector: %q body must be a map", key)
		}
		next, err := body.LookupByString(selector.SelectorKey_Next)
		if err != nil {
			return 0, err
		}
		return selectorRecursiveEdges(next)

	case selector.SelectorKey_ExploreFields:
		if body.Kind() != ipld.Kind_Map {
			return 0, fmt.Errorf("invalid selector: ExploreFields body must be a map")
		}
		fields, err := body.LookupByString(selector.SelectorKey_Fields)
		if err != nil {
			return 0, err
		}
		if fields.Kind() != ipld.Kind_Map {
			return 0, fmt.Errorf("invalid selector: ExploreFields fields must be a map")
		}
		var edges int64
		itr := fields.MapIterator()
		for !itr.Done() {
			_, child, err := itr.Next()
			if err != nil {
				return 0, err
			}
			// Each field is explored on a separate path, so recursive edges
			// in different fields do not multiply each other.
			childEdges, err := selectorRecursiveEdges(child)
			if err != nil {
				return 0, err
			}
			if childEdges > edges {
				edges = childEdges
			}
		}
		return edges, nil

	case selector.SelectorKey_ExploreUnion:
		if body.Kind() != ipld.Kind_List {
			return 0, fmt.Errorf("invalid selector: ExploreUnion body must be a list")
		}
		var edges int64
		itr := body.ListIterator()
		for !itr.Done() {
			_, member, err := itr.Next()
			if err != nil {
				return 0, err
			}
			memberEdges, err := selectorRecursiveEdges(member)
			if err != nil {
				return 0, err
			}
			edges = satAddEdges(edges, memberEdges)
		}
		return edges, nil

	case selector.SelectorKey_ExploreRecursive:
		if body.Kind() != ipld.Kind_Map {
			return 0, fmt.Errorf("invalid selector: ExploreRecursive body must be a map")
		}
		limitNode, err := body.LookupByString(selector.SelectorKey_Limit)
		if err != nil {
			return 0, err
		}
		if limitNode.Kind() != ipld.Kind_Map || limitNode.Length() != 1 {
			return 0, fmt.Errorf("invalid selector: ExploreRecursive limit must be a single-entry map")
		}
		lkn, lv, err := limitNode.MapIterator().Next()
		if err != nil {
			return 0, err
		}
		limitKey, err := lkn.AsString()
		if err != nil {
			return 0, err
		}
		seq, err := body.LookupByString(selector.SelectorKey_Sequence)
		if err != nil {
			return 0, err
		}
		edges, err := selectorRecursiveEdges(seq)
		if err != nil {
			return 0, err
		}

		switch limitKey {
		case selector.SelectorKey_LimitNone:
			// Unlimited recursion is only safe when every step substitutes at
			// most one recursive edge (linear expansion bounded by the
			// traversal link limit). This keeps Boost's default all-selector,
			// which has a single recursive edge, working.
			if edges > 1 {
				return 0, fmt.Errorf("%w: unlimited recursion with %d recursive edges", errSelectorTooComplex, edges)
			}

		case selector.SelectorKey_LimitDepth:
			depth, err := lv.AsInt()
			if err != nil {
				return 0, fmt.Errorf("invalid selector: recursion depth must be an integer")
			}
			// The traversal only substitutes recursive edges when the
			// remaining depth is at least 2, so shallow limits cannot expand.
			if depth >= 2 && edges > 1 {
				if selectorStateBound(edges, depth) > maxSelectorStateBudget {
					return 0, fmt.Errorf("%w: recursion depth %d with %d recursive edges exceeds budget", errSelectorTooComplex, depth, edges)
				}
			}

		default:
			return 0, fmt.Errorf("invalid selector: unknown recursion limit %q", limitKey)
		}

		// A nested ExploreRecursive is opaque to an enclosing recursion: the
		// traversal only substitutes edges of the current recursive selector.
		return 0, nil

	default:
		return 0, fmt.Errorf("invalid selector: unknown selector clause %q", key)
	}
}

func satAddEdges(a, b int64) int64 {
	if a+b > maxSelectorStateBudget {
		return maxSelectorStateBudget + 1
	}
	return a + b
}

// selectorStateBound returns base^exp, saturating at maxSelectorStateBudget+1.
func selectorStateBound(base, exp int64) int64 {
	if base <= 1 || exp <= 0 {
		return 1
	}
	result := int64(1)
	for i := int64(0); i < exp; i++ {
		result *= base
		if result > maxSelectorStateBudget {
			return maxSelectorStateBudget + 1
		}
	}
	return result
}
