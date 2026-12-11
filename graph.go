package states

import (
	"fmt"
	"strings"
)

// TransitionsFrom returns independent copies of the outgoing canonical edges.
// An unknown source produces an empty slice; ParseState provides validation.
func (m *Machine[S, A]) TransitionsFrom(from S) []Edge[S, A] {
	canonical, err := m.ParseState(string(from))
	if err != nil {
		return nil
	}
	return append([]Edge[S, A](nil), m.outgoing[canonical]...)
}

// ActionsFrom returns graph-defined typed actions for a known state or alias.
// A terminal state returns an empty slice. This does not evaluate authorization
// or guards; callers must still use Check and Execute.
func (m *Machine[S, A]) ActionsFrom(from S) ([]A, error) {
	canonical, err := m.ParseState(string(from))
	if err != nil {
		return nil, err
	}
	edges := m.outgoing[canonical]
	actions := make([]A, 0, len(edges))
	for _, edge := range edges {
		actions = append(actions, edge.Action)
	}
	return actions, nil
}

// Edge resolves one action from the current state in constant time.
func (m *Machine[S, A]) Edge(from S, action A) (Edge[S, A], error) {
	var zero Edge[S, A]
	canonical, err := m.ParseState(string(from))
	if err != nil {
		return zero, err
	}
	if !m.HasAction(action) {
		return zero, &Error{Kind: ErrUnknownAction, Op: "edge", Cause: fmt.Errorf("unrecognized action %q", action)}
	}
	if edge, exists := m.edges[edgeKey[S, A]{canonical, action}]; exists {
		return edge, nil
	}
	return zero, &Error{Kind: ErrTransitionNotAllowed, Op: "edge", Cause: fmt.Errorf("action %q is not allowed from %q", action, canonical)}
}

// TransitionTo resolves a destination only if exactly one action reaches it.
// It never guesses between manual and automatic actions with distinct policy.
func (m *Machine[S, A]) TransitionTo(from, to S) (Edge[S, A], error) {
	var result Edge[S, A]
	canonicalFrom, err := m.ParseState(string(from))
	if err != nil {
		return result, err
	}
	canonicalTo, err := m.ParseState(string(to))
	if err != nil {
		return result, err
	}
	found := false
	for _, edge := range m.outgoing[canonicalFrom] {
		if edge.To != canonicalTo {
			continue
		}
		if found {
			return Edge[S, A]{}, &Error{Kind: ErrAmbiguousTransition, Op: "transition_to", Cause: fmt.Errorf("multiple actions from %q to %q", canonicalFrom, canonicalTo)}
		}
		result = edge
		found = true
	}
	if !found {
		return result, &Error{Kind: ErrTransitionNotAllowed, Op: "transition_to", Cause: fmt.Errorf("no edge from %q to %q", canonicalFrom, canonicalTo)}
	}
	return result, nil
}

// ExportMermaid renders a deterministic graph using generated node identifiers.
// Symbols are escaped as labels rather than interpolated as Mermaid syntax.
func (m *Machine[S, A]) ExportMermaid() string {
	var b strings.Builder
	b.WriteString("flowchart TD\n")
	if !m.compiled() {
		return b.String()
	}
	ids := make(map[S]int, len(m.states))
	for i, state := range m.states {
		ids[state] = i
		fmt.Fprintf(&b, "    s%d[\"%s\"]\n", i, mermaidLabel(string(state)))
	}
	for _, state := range m.states {
		for _, edge := range m.outgoing[state] {
			fmt.Fprintf(&b, "    s%d -->|\"%s\"| s%d\n", ids[edge.From], mermaidLabel(string(edge.Action)), ids[edge.To])
		}
	}
	return b.String()
}

func mermaidLabel(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '"', '<', '>', '&', '|', '#', '[', ']', '{', '}', '`', '\\', '%':
			fmt.Fprintf(&b, "#%d;", r)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}
