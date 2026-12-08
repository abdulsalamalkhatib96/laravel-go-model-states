package states

import (
	"errors"
	"strings"
	"sync"
	"testing"
)

type testState string
type testAction string

func graphFixture() Definition[testState, testAction] {
	return Definition[testState, testAction]{
		Name: "order.state", Revision: 1, Initial: "draft",
		States:   []testState{"draft", "submitted", "paid", "cancelled"},
		Terminal: []testState{"paid", "cancelled"},
		Transitions: []Edge[testState, testAction]{
			{From: "draft", Action: "submit", To: "submitted"},
			{From: "submitted", Action: "reopen", To: "draft"},
			{From: "submitted", Action: "pay", To: "paid"},
			{From: "draft", Action: "cancel", To: "cancelled"},
		},
		Aliases: map[testState]testState{"legacy_draft": "draft"},
	}
}

func mustGraph(t testing.TB) *Machine[testState, testAction] {
	t.Helper()
	m, err := Compile(graphFixture())
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestCompileValidation(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Definition[testState, testAction])
	}{
		{"empty name", func(d *Definition[testState, testAction]) { d.Name = "" }},
		{"zero revision", func(d *Definition[testState, testAction]) { d.Revision = 0 }},
		{"empty state set", func(d *Definition[testState, testAction]) { d.States = nil }},
		{"duplicate state", func(d *Definition[testState, testAction]) { d.States = append(d.States, "draft") }},
		{"empty state", func(d *Definition[testState, testAction]) { d.States[0] = "" }},
		{"unknown initial", func(d *Definition[testState, testAction]) { d.Initial = "missing" }},
		{"unknown source", func(d *Definition[testState, testAction]) { d.Transitions[0].From = "missing" }},
		{"unknown target", func(d *Definition[testState, testAction]) { d.Transitions[0].To = "missing" }},
		{"empty action", func(d *Definition[testState, testAction]) { d.Transitions[0].Action = "" }},
		{"conflicting action", func(d *Definition[testState, testAction]) {
			d.Transitions = append(d.Transitions, Edge[testState, testAction]{"draft", "submit", "paid"})
		}},
		{"duplicate edge", func(d *Definition[testState, testAction]) { d.Transitions = append(d.Transitions, d.Transitions[0]) }},
		{"terminal outgoing", func(d *Definition[testState, testAction]) {
			d.Transitions = append(d.Transitions, Edge[testState, testAction]{"paid", "reopen", "draft"})
		}},
		{"unknown terminal", func(d *Definition[testState, testAction]) { d.Terminal = append(d.Terminal, "missing") }},
		{"duplicate terminal", func(d *Definition[testState, testAction]) { d.Terminal = append(d.Terminal, "paid") }},
		{"alias shadows canonical", func(d *Definition[testState, testAction]) { d.Aliases["draft"] = "paid" }},
		{"unknown alias target", func(d *Definition[testState, testAction]) { d.Aliases["old"] = "missing" }},
		{"alias chain", func(d *Definition[testState, testAction]) { d.Aliases["old"] = "legacy_draft" }},
		{"alias initial", func(d *Definition[testState, testAction]) { d.Initial = "legacy_draft" }},
		{"alias edge", func(d *Definition[testState, testAction]) { d.Transitions[0].From = "legacy_draft" }},
		{"control symbol", func(d *Definition[testState, testAction]) { d.States[0] = "draft\nclick" }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := graphFixture()
			tc.change(&d)
			if _, err := Compile(d); !errors.Is(err, ErrInvalidDefinition) {
				t.Fatalf("got %v, want ErrInvalidDefinition", err)
			}
		})
	}
}

func TestGraphCyclesAndReachability(t *testing.T) {
	d := graphFixture()
	if _, err := Compile(d); err != nil {
		t.Fatalf("cycle must be allowed: %v", err)
	}
	d.States = append(d.States, "orphan")
	m, err := Compile(d)
	if err != nil {
		t.Fatal(err)
	}
	diagnostics := m.Diagnostics()
	if len(diagnostics) != 1 || diagnostics[0].Code != "unreachable_state" || diagnostics[0].State != "orphan" {
		t.Fatalf("diagnostics: %#v", diagnostics)
	}
	diagnostics[0].Code = "mutated"
	if m.Diagnostics()[0].Code != "unreachable_state" {
		t.Fatal("diagnostics were not copied")
	}
	d.Strict = true
	if _, err := Compile(d); !errors.Is(err, ErrInvalidDefinition) {
		t.Fatalf("strict unreachable: %v", err)
	}
}

func TestGraphDefensiveCopies(t *testing.T) {
	d := graphFixture()
	m, err := Compile(d)
	if err != nil {
		t.Fatal(err)
	}
	d.States[0] = "broken"
	d.Terminal[0] = "draft"
	d.Transitions[0].To = "broken"
	d.Aliases["legacy_draft"] = "paid"
	states := m.States()
	states[0] = "broken"
	actions := m.Actions()
	actions[0] = "broken"
	edges := m.TransitionsFrom("draft")
	edges[0].To = "broken"
	if m.Name() != "order.state" || m.Revision() != 1 || m.Initial() != "draft" {
		t.Fatal("machine metadata changed")
	}
	edge, err := m.Edge("draft", "submit")
	if err != nil || edge.To != "submitted" {
		t.Fatalf("edge changed: %#v %v", edge, err)
	}
	if s, err := m.ParseState("legacy_draft"); err != nil || s != "draft" {
		t.Fatalf("alias changed: %q %v", s, err)
	}
	if !m.HasAction("submit") || m.HasAction("broken") {
		t.Fatal("action membership changed")
	}
}

func TestGraphLookupAndAmbiguity(t *testing.T) {
	m := mustGraph(t)
	if edge, err := m.Edge("legacy_draft", "submit"); err != nil || edge.From != "draft" {
		t.Fatalf("alias lookup: %#v %v", edge, err)
	}
	if _, err := m.ParseState(""); !errors.Is(err, ErrUnknownState) {
		t.Fatalf("empty: %v", err)
	}
	if _, err := m.Edge("unknown", "submit"); !errors.Is(err, ErrUnknownState) {
		t.Fatalf("source: %v", err)
	}
	if _, err := m.Edge("draft", "unknown"); !errors.Is(err, ErrUnknownAction) {
		t.Fatalf("action: %v", err)
	}
	if _, err := m.Edge("paid", "submit"); !errors.Is(err, ErrTransitionNotAllowed) {
		t.Fatalf("terminal: %v", err)
	}
	if _, err := m.TransitionTo("draft", "paid"); !errors.Is(err, ErrTransitionNotAllowed) {
		t.Fatalf("target: %v", err)
	}
	if edge, err := m.TransitionTo("legacy_draft", "submitted"); err != nil || edge.Action != "submit" {
		t.Fatalf("target lookup: %#v %v", edge, err)
	}
	d := graphFixture()
	d.Transitions = append(d.Transitions, Edge[testState, testAction]{"draft", "submit_auto", "submitted"})
	m, err := Compile(d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.TransitionTo("draft", "submitted"); !errors.Is(err, ErrAmbiguousTransition) {
		t.Fatalf("ambiguity: %v", err)
	}
}

func TestSelfTransitionMustBeExplicit(t *testing.T) {
	d := graphFixture()
	d.Transitions = append(d.Transitions, Edge[testState, testAction]{"draft", "touch", "draft"})
	m, err := Compile(d)
	if err != nil {
		t.Fatal(err)
	}
	if edge, err := m.Edge("draft", "touch"); err != nil || edge.From != edge.To {
		t.Fatalf("self edge: %#v %v", edge, err)
	}
	if _, err := m.TransitionTo("submitted", "submitted"); !errors.Is(err, ErrTransitionNotAllowed) {
		t.Fatalf("implicit self: %v", err)
	}
}

func TestSingleTerminalState(t *testing.T) {
	m, err := Compile(Definition[string, string]{Name: "finished", Revision: 1, Initial: "done", States: []string{"done"}, Terminal: []string{"done"}, Strict: true})
	if err != nil || len(m.Actions()) != 0 {
		t.Fatalf("single terminal: %v", err)
	}
}

func TestMermaidDeterministicAndEscaped(t *testing.T) {
	d := Definition[string, string]{Name: "diagram", Revision: 1, Initial: `a"[<>&|#`, States: []string{`a"[<>&|#`, "終わり"}, Transitions: []Edge[string, string]{{`a"[<>&|#`, `go"|<script>`, "終わり"}}}
	m, err := Compile(d)
	if err != nil {
		t.Fatal(err)
	}
	first := m.ExportMermaid()
	if !strings.HasPrefix(first, "flowchart TD\n") || !strings.Contains(first, "終わり") {
		t.Fatalf("diagram: %s", first)
	}
	if strings.Contains(first, "<script>") || strings.Contains(first, `a"[`) || strings.Contains(first, `go"|`) {
		t.Fatalf("unescaped diagram: %s", first)
	}
	if first != m.ExportMermaid() {
		t.Fatal("nondeterministic diagram")
	}
}

func TestConcurrentImmutableGraphReads(t *testing.T) {
	m := mustGraph(t)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_, _ = m.Edge("draft", "submit")
				_ = m.States()
				_ = m.ExportMermaid()
			}
		}()
	}
	wg.Wait()
}

func TestZeroMachineFailsClosed(t *testing.T) {
	for _, m := range []*Machine[string, string]{nil, {}} {
		if _, err := m.ParseState("draft"); !errors.Is(err, ErrInvalidDefinition) {
			t.Fatalf("zero: %v", err)
		}
		if _, err := m.Edge("draft", "submit"); !errors.Is(err, ErrInvalidDefinition) {
			t.Fatalf("zero edge: %v", err)
		}
	}
}

func FuzzParseState(f *testing.F) {
	m, err := Compile(graphFixture())
	if err != nil {
		f.Fatal(err)
	}
	for _, s := range []string{"draft", "legacy_draft", "", "\x00", "unknown", "paid"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		s, err := m.ParseState(raw)
		if err != nil {
			if !errors.Is(err, ErrUnknownState) {
				t.Fatal(err)
			}
			return
		}
		again, err := m.ParseState(string(s))
		if err != nil || again != s {
			t.Fatalf("parse not canonical/idempotent: %q %v", s, err)
		}
	})
}

func BenchmarkGraphEdge(b *testing.B) {
	m := mustGraph(b)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = m.Edge("draft", "submit")
	}
}
