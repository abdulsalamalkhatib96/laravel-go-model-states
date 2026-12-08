package sqlstore

import (
	"errors"
	states "github.com/abdulsalamalkhatib96/laravel-go-model-states"
	"strings"
	"testing"
)

func TestConfigRejectsIdentifiersAndDialect(t *testing.T) {
	for _, cfg := range []Config{{Dialect: "oracle"}, {Dialect: SQLite, HistoryTable: "history; DROP TABLE users"}, {Dialect: SQLite, ReceiptsTable: "public.receipts"}, {Dialect: SQLite, OutboxTable: strings.Repeat("x", 64)}} {
		if _, err := NormalizeConfig(cfg); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
}
func TestSchemaAllDialects(t *testing.T) {
	for _, d := range []Dialect{SQLite, Postgres, MySQL} {
		statements, err := Schema(Config{Dialect: d})
		if err != nil {
			t.Fatal(err)
		}
		wantCount := 4
		if d == MySQL {
			wantCount = 3
		}
		if len(statements) != wantCount {
			t.Fatalf("got %d statements", len(statements))
		}
		joined := strings.Join(statements, "\n")
		for _, want := range []string{"model_state_transitions", "model_state_receipts", "model_state_outbox", "scope_id", "new_version"} {
			if !strings.Contains(joined, want) {
				t.Errorf("missing %s", want)
			}
		}
	}
}
func TestValidateSubjectAndPatch(t *testing.T) {
	b := states.Binding{SubjectType: "order", Table: "orders", IDColumn: "id", TenantColumn: "tenant_id", StateColumn: "state", VersionColumn: "version", DataColumns: []string{"reason"}}
	s := states.Subject{ID: "one", TenantID: "tenant"}
	if err := validateAccess(b, s); err != nil {
		t.Fatal(err)
	}
	if err := validateAccess(b, states.Subject{ID: "one"}); !errors.Is(err, states.ErrInvalidRequest) {
		t.Fatalf("missing scope error: %v", err)
	}
	if err := validateChanges(b, states.Changes{"version": 100}); !errors.Is(err, states.ErrInvalidBinding) {
		t.Fatalf("protected patch: %v", err)
	}
	if err := validateChanges(b, states.Changes{"reason": "approved"}); err != nil {
		t.Fatal(err)
	}
}
