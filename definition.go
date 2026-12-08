package states

import (
	"fmt"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Edge is one permitted action from a canonical source to a canonical target.
// Multiple actions may reach the same state; each (From, Action) pair is unique.
type Edge[S ~string, A ~string] struct {
	From   S
	Action A
	To     S
}

// Definition configures a state machine. Compile copies its maps and slices.
// Aliases are read-compatible names mapping directly to a canonical state;
// definitions and new writes always use canonical names. Strict makes an
// unreachable state an error instead of a diagnostic. Cycles are allowed.
type Definition[S ~string, A ~string] struct {
	Name        string
	Revision    int
	Initial     S
	States      []S
	Terminal    []S
	Transitions []Edge[S, A]
	Strict      bool
	Aliases     map[S]S
}

// Diagnostic is a non-fatal property found while compiling a definition.
type Diagnostic struct {
	Code    string
	Message string
	State   string
}

type edgeKey[S ~string, A ~string] struct {
	state  S
	action A
}

// Machine is a compiled, immutable definition, safe for concurrent use.
// Construct it with Compile; its zero value is intentionally unusable.
type Machine[S ~string, A ~string] struct {
	name        string
	revision    int
	initial     S
	states      []S
	actions     []A
	stateSet    map[S]struct{}
	actionSet   map[A]struct{}
	terminal    map[S]struct{}
	aliases     map[S]S
	edges       map[edgeKey[S, A]]Edge[S, A]
	outgoing    map[S][]Edge[S, A]
	diagnostics []Diagnostic
}

// Compile validates the complete graph and builds constant-time edge indexes.
// A terminal state cannot have any outgoing edge, including a self-transition.
func Compile[S ~string, A ~string](d Definition[S, A]) (*Machine[S, A], error) {
	invalid := func(code, message string) (*Machine[S, A], error) {
		return nil, &Error{Kind: ErrInvalidDefinition, Op: "compile", Code: code, Cause: fmt.Errorf("%s", message)}
	}
	if !validSymbol(d.Name) {
		return invalid("invalid_name", "machine name must be nonempty text without surrounding whitespace or control characters")
	}
	if d.Revision <= 0 {
		return invalid("invalid_revision", "definition revision must be positive")
	}
	if len(d.States) == 0 {
		return invalid("empty_states", "at least one state is required")
	}
	m := &Machine[S, A]{name: d.Name, revision: d.Revision, initial: d.Initial,
		states: append([]S(nil), d.States...), stateSet: make(map[S]struct{}, len(d.States)), actionSet: make(map[A]struct{}),
		terminal: make(map[S]struct{}, len(d.Terminal)), aliases: make(map[S]S, len(d.Aliases)),
		edges: make(map[edgeKey[S, A]]Edge[S, A], len(d.Transitions)), outgoing: make(map[S][]Edge[S, A]),
	}
	for _, s := range d.States {
		if !validSymbol(string(s)) {
			return invalid("invalid_state", fmt.Sprintf("invalid state %q", s))
		}
		if _, exists := m.stateSet[s]; exists {
			return invalid("duplicate_state", fmt.Sprintf("duplicate state %q", s))
		}
		m.stateSet[s] = struct{}{}
	}
	if _, exists := m.stateSet[d.Initial]; !exists {
		return invalid("unknown_initial", fmt.Sprintf("initial state %q is not canonical", d.Initial))
	}
	for _, s := range d.Terminal {
		if _, exists := m.stateSet[s]; !exists {
			return invalid("unknown_terminal", fmt.Sprintf("terminal state %q is not canonical", s))
		}
		if _, exists := m.terminal[s]; exists {
			return invalid("duplicate_terminal", fmt.Sprintf("duplicate terminal state %q", s))
		}
		m.terminal[s] = struct{}{}
	}
	// Sort alias names so an invalid map yields deterministic diagnostics.
	aliasNames := make([]S, 0, len(d.Aliases))
	for alias := range d.Aliases {
		aliasNames = append(aliasNames, alias)
	}
	sort.Slice(aliasNames, func(i, j int) bool { return aliasNames[i] < aliasNames[j] })
	for _, alias := range aliasNames {
		canonical := d.Aliases[alias]
		if !validSymbol(string(alias)) {
			return invalid("invalid_alias", fmt.Sprintf("invalid alias %q", alias))
		}
		if _, exists := m.stateSet[alias]; exists {
			return invalid("alias_shadows_state", fmt.Sprintf("alias %q shadows a canonical state", alias))
		}
		if _, exists := m.stateSet[canonical]; !exists {
			return invalid("unknown_alias_target", fmt.Sprintf("alias %q must refer directly to a canonical state", alias))
		}
		m.aliases[alias] = canonical
	}
	for _, edge := range d.Transitions {
		if _, exists := m.stateSet[edge.From]; !exists {
			return invalid("unknown_source", fmt.Sprintf("source %q is not canonical", edge.From))
		}
		if _, exists := m.stateSet[edge.To]; !exists {
			return invalid("unknown_target", fmt.Sprintf("target %q is not canonical", edge.To))
		}
		if !validSymbol(string(edge.Action)) {
			return invalid("invalid_action", fmt.Sprintf("invalid action %q", edge.Action))
		}
		if _, terminal := m.terminal[edge.From]; terminal {
			return invalid("terminal_outgoing", fmt.Sprintf("terminal state %q has an outgoing edge", edge.From))
		}
		key := edgeKey[S, A]{edge.From, edge.Action}
		if _, exists := m.edges[key]; exists {
			return invalid("duplicate_transition", fmt.Sprintf("more than one edge for (%q, %q)", edge.From, edge.Action))
		}
		m.edges[key] = edge
		m.outgoing[edge.From] = append(m.outgoing[edge.From], edge)
		if _, exists := m.actionSet[edge.Action]; !exists {
			m.actionSet[edge.Action] = struct{}{}
			m.actions = append(m.actions, edge.Action)
		}
	}
	reachable := map[S]bool{m.initial: true}
	queue := []S{m.initial}
	for len(queue) > 0 {
		state := queue[0]
		queue = queue[1:]
		for _, edge := range m.outgoing[state] {
			if !reachable[edge.To] {
				reachable[edge.To] = true
				queue = append(queue, edge.To)
			}
		}
	}
	for _, state := range m.states {
		if reachable[state] {
			continue
		}
		message := fmt.Sprintf("state %q is unreachable from initial state %q", state, m.initial)
		if d.Strict {
			return invalid("unreachable_state", message)
		}
		m.diagnostics = append(m.diagnostics, Diagnostic{Code: "unreachable_state", Message: message, State: string(state)})
	}
	return m, nil
}

func validSymbol(s string) bool {
	if s == "" || !utf8.ValidString(s) || strings.TrimSpace(s) != s {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func (m *Machine[S, A]) compiled() bool { return m != nil && m.stateSet != nil && len(m.states) > 0 }

func (m *Machine[S, A]) Name() string {
	if m == nil {
		return ""
	}
	return m.name
}
func (m *Machine[S, A]) Revision() int {
	if m == nil {
		return 0
	}
	return m.revision
}
func (m *Machine[S, A]) Initial() S {
	if m == nil {
		var zero S
		return zero
	}
	return m.initial
}

// States returns a copy of canonical states in definition order.
func (m *Machine[S, A]) States() []S {
	if m == nil {
		return nil
	}
	return append([]S(nil), m.states...)
}

// Actions returns a copy of known actions in first-appearance order.
func (m *Machine[S, A]) Actions() []A {
	if m == nil {
		return nil
	}
	return append([]A(nil), m.actions...)
}

func (m *Machine[S, A]) Diagnostics() []Diagnostic {
	if m == nil {
		return nil
	}
	return append([]Diagnostic(nil), m.diagnostics...)
}

// ParseState validates a stored or received symbol and canonicalizes aliases.
// Empty, unknown and malformed values are errors, never the initial state.
func (m *Machine[S, A]) ParseState(raw string) (S, error) {
	var zero S
	if !m.compiled() {
		return zero, &Error{Kind: ErrInvalidDefinition, Op: "parse_state", Code: "uncompiled_machine"}
	}
	s := S(raw)
	if _, exists := m.stateSet[s]; exists {
		return s, nil
	}
	if canonical, exists := m.aliases[s]; exists {
		return canonical, nil
	}
	return zero, &Error{Kind: ErrUnknownState, Op: "parse_state", Cause: fmt.Errorf("unrecognized state %q", raw)}
}

func (m *Machine[S, A]) HasAction(action A) bool {
	if m == nil {
		return false
	}
	_, exists := m.actionSet[action]
	return exists
}
