package states

import (
	"errors"
	"testing"
)

func TestActionsFrom(t *testing.T) {
	m := mustGraph(t)
	actions, err := m.ActionsFrom("legacy_draft")
	if err != nil || len(actions) != 2 {
		t.Fatalf("alias: %v %v", actions, err)
	}
	seen := map[testAction]bool{}
	for _, action := range actions {
		seen[action] = true
	}
	if !seen["submit"] || !seen["cancel"] {
		t.Fatalf("wrong actions: %v", actions)
	}
	actions[0] = "mutated"
	again, err := m.ActionsFrom("draft")
	if err != nil || len(again) != 2 || again[0] == "mutated" {
		t.Fatalf("graph mutated: %v %v", again, err)
	}
	terminal, err := m.ActionsFrom("paid")
	if err != nil || terminal == nil || len(terminal) != 0 {
		t.Fatalf("terminal: %v %v", terminal, err)
	}
	if _, err := m.ActionsFrom("unknown"); !errors.Is(err, ErrUnknownState) {
		t.Fatalf("unknown state: %v", err)
	}
}
